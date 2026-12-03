from pathlib import Path
import importlib.metadata
import json
import platform
import subprocess
from .generate import demo
from .pipeline import Pipeline, atomic_json, start_spark
from .acceptance import run_acceptance


def chart(gold_rows, output):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    dates = sorted({r["local_date"] for r in gold_rows})
    fig, (top, lower) = plt.subplots(2, 1, figsize=(11, 7), sharex=True, gridspec_kw={"height_ratios": [2, 1]})
    colors = {"B1": "#087e8b", "B2": "#f4a261", "B3": "#8b5cf6"}
    for building, color in colors.items():
        rows = sorted((r for r in gold_rows if r["building_id"] == building), key=lambda r:r["local_date"])
        values = [float(r["total_kwh"]) if r["total_kwh"] is not None else float("nan") for r in rows]
        top.plot(dates, values, marker="o", color=color, linewidth=2, label=building)
        lower.plot(dates, [r["coverage_pct"] for r in rows], marker="o", color=color)
    top.set(title="Campus Energy Pulse | synthetic seven-day run", ylabel="Known interval energy (kWh)")
    top.legend(ncol=3); lower.set(ylabel="Coverage (%)", ylim=(-5, 105))
    top.grid(alpha=.2); lower.grid(alpha=.2)
    lower.tick_params(axis="x", rotation=25)
    fig.text(.08, .01, "Missing B3 day: gap, not zero. B2 zero day: 96 real zero readings. Local dates: Asia/Riyadh.", fontsize=9)
    fig.tight_layout(rect=(0, .04, 1, 1)); fig.savefig(output, dpi=160); plt.close(fig)


def run_project(root, output):
    root, output = Path(root).resolve(), Path(output).resolve()
    if root.exists() and any(root.iterdir()):
        raise ValueError("Use an empty run directory for fresh acceptance evidence")
    root.mkdir(parents=True, exist_ok=True)
    spark = start_spark()
    try:
        checks = run_acceptance(spark, root / "acceptance")
        source = demo(root / "demo_source")
        pipeline = Pipeline(spark, source, root / "demo")
        pipeline.run()
        pipeline.export(output)
        gold = pipeline.rows("gold")
        null_day = next(r for r in gold if r["building_id"] == "B3" and r["local_date"] == "2026-01-07")
        zero_day = next(r for r in gold if r["building_id"] == "B2" and r["local_date"] == "2026-01-08")
        assert null_day["total_kwh"] is None and null_day["accepted_intervals"] == 0
        assert zero_day["total_kwh"] == "0.000" and zero_day["coverage_pct"] == 100.0
        assert len(pipeline.rows("silver")) == 3*7*96 - 96
        chart(gold, output / "campus_energy_results.png")
        atomic_json(output / "acceptance_results.json", checks)
        reference = root / "acceptance/reference_evidence"
        for name in ("gold.json", "features.json", "quarantine.json", "quality_reports.json", "lineage.json"):
            atomic_json(output / ("reference_" + name), json.loads((reference / name).read_text()))
        revision = subprocess.run(["git", "rev-parse", "HEAD"], capture_output=True, text=True).stdout.strip()
        summary = {"source_commit": revision or "local-uncommitted", "python": platform.python_version(),
                   "spark": spark.version, "delta_spark": importlib.metadata.version("delta-spark"),
                   "acceptance_checks": len(checks), "all_passed": all(c["passed"] for c in checks),
                   "demo_buildings": 3, "demo_days": 7, "current_unique_readings": len(pipeline.rows("silver")),
                   "gold_rows": len(gold), "features_rows": len(pipeline.rows("features")),
                   "quarantine_records": len(pipeline.rows("quarantine")),
                   "missing_day": null_day, "actual_zero_day": zero_day,
                   "bronze_receipts": len(pipeline.rows("bronze")), "checkpoint_batches": len(pipeline.checkpoint["completed"])}
        atomic_json(output / "run_summary.json", summary)
        print(json.dumps(summary, ensure_ascii=False, indent=2), flush=True)
        return summary
    finally:
        spark.stop()
