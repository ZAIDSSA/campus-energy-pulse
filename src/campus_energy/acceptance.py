"""Acceptance evidence is calculated from real Delta tables, not expected text."""
from pathlib import Path
from decimal import Decimal
from datetime import timedelta
import json
from .generate import fixture, event, write_dataset
from .pipeline import Pipeline, atomic_json
from .rules import utc, canonical


def daily(pipeline, building, day="2026-01-04"):
    return next(r for r in pipeline.rows("gold") if r["building_id"] == building and r["local_date"] == day)


def logical(pipeline):
    return {name: pipeline.rows(name) for name in ("silver", "history", "gold", "quarantine")}


def run_acceptance(spark, root):
    root = Path(root)
    source = fixture(root / "source")
    batches = json.loads((source / "dataset.json").read_text())["batches"]
    p = Pipeline(spark, source, root / "full")
    checks = []

    def check(name, passed, observed):
        result = {"case": name, "passed": bool(passed), "observed": observed}
        checks.append(result)
        print(f"ACCEPTANCE {name}: {'PASS' if passed else 'FAIL'}", flush=True)
        atomic_json(root / "acceptance_results.json", checks)
        if not passed:
            raise AssertionError(name + ": " + str(observed))

    p.process(batches[0])
    first = daily(p, "B1")
    check("reference_initial_window", first["total_kwh"] == "22.000" and first["accepted_intervals"] == 2,
          {"total_kwh": first["total_kwh"], "window_coverage_pct": first["accepted_intervals"]/4*100,
           "daily_expected_intervals": first["expected_intervals"]})
    original = logical(p)
    bronze_count = len(p.rows("bronze"))
    replay = p.process(batches[0])
    check("same_batch_replay", original == logical(p) and len(p.rows("bronze")) == bronze_count,
          {"skipped_completed": replay.get("skipped_completed"), "bronze_receipts": bronze_count})
    cutoff = batches[0]["available_at"]
    feature_before = p.features(cutoff)
    p.process(batches[1])
    q = p.rows("quarantine")
    check("invalid_and_duplicate", daily(p, "B1") == first and len(q) == 1 and q[0]["reasons"] == "NEGATIVE_KWH",
          {"quarantine": q, "quality": json.loads((p.root / "quality/batch_02.json").read_text())})
    unaffected = daily(p, "B2")
    before_version = p.version("silver")
    before_rows = p.rows("silver")
    p.process(batches[2])
    after_version = p.version("silver")
    after_rows = p.rows("silver")
    changed = [r for r in after_rows if r not in before_rows]
    check("correction_isolated", len(changed) == 1 and changed[0]["kwh"] == "16.000"
          and daily(p, "B2") == unaffected and daily(p, "B1")["total_kwh"] == "26.000"
          and p.rows("silver", before_version) == before_rows,
          {"before_delta_version": before_version, "after_delta_version": after_version,
           "before": before_rows, "after": after_rows, "unaffected_building": unaffected})
    p.process(batches[3])
    final = daily(p, "B1")
    check("late_original_day", final["accepted_intervals"] == 3 and final["total_kwh"] == "50.000"
          and daily(p, "B1", "2026-01-05")["accepted_intervals"] == 0,
          {"original_day": final, "arrival_day": daily(p, "B1", "2026-01-05")})
    check("reference_final_window", final["total_kwh"] == "50.000" and final["spike_intervals"] == 1
          and final["accepted_intervals"]/4*100 == 75 and len(p.rows("quarantine")) == 1,
          {"total_kwh": final["total_kwh"], "four_interval_coverage_pct": 75.0,
           "spike_intervals": final["spike_intervals"], "quarantine_records": len(p.rows("quarantine")),
           "daily_coverage_pct": final["coverage_pct"]})
    check("historical_features_no_leakage", p.features(cutoff) == feature_before,
          {"prediction_at": cutoff, "features_before_future_arrivals": feature_before,
           "features_after_future_arrivals": p.features(cutoff)})
    resumed = Pipeline(spark, source, root / "resume")
    resumed.process(batches[0])
    del resumed
    resumed = Pipeline(spark, source, root / "resume")
    for batch in batches:
        resumed.process(batch)
    check("restart_from_checkpoint", logical(resumed) == logical(p),
          {"completed_batches": len(resumed.checkpoint["completed"]), "readings": len(resumed.rows("silver"))})
    interrupted = Pipeline(spark, source, root / "interrupted")
    try:
        interrupted.process(batches[0], fail_after_history=True)
    except RuntimeError as exc:
        if "Injected interruption" not in str(exc):
            raise
    check("incomplete_batch_not_checkpointed", not interrupted.checkpoint["completed"] and (interrupted.root / "pending.json").exists(),
          {"completed_batches": len(interrupted.checkpoint["completed"])})
    recovered = Pipeline(spark, source, root / "interrupted")
    recovered.process(batches[0])
    check("partial_write_recovery", logical(recovered) == original and len(recovered.rows("bronze")) == bronze_count,
          {"recovered_readings": len(recovered.rows("silver")), "recovered_bronze": len(recovered.rows("bronze"))})
    # Extra edge cases use a separate source/run, leaving the reference's one rejection intact.
    base = utc("2026-01-03T21:00:00Z")
    later = utc("2026-01-05T02:00:00Z")
    edge_source = write_dataset(root / "edge_source", ["2026-01-04"], [
        (later, [event("rev2", "M1", base, 16, 2, later)]),
        (later + timedelta(minutes=1), [event("rev1", "M1", base, 12, 1, later),
                 event("rev2-conflict", "M1", base, 99, 2, later),
                 event("invalid-rev3", "M1", base, -5, 3, later),
                 event("rev2", "M1", base, 70, 2, later)])], "edge", 214)
    edge = Pipeline(spark, edge_source, root / "edge")
    for batch in edge.config["batches"]:
        edge.process(batch)
    reasons = [r["reasons"] for r in edge.rows("quarantine")]
    check("older_invalid_conflicting_revisions", edge.rows("silver")[0]["kwh"] == "16.000"
          and sorted(reasons) == ["EVENT_ID_CONFLICT", "NEGATIVE_KWH", "REVISION_CONFLICT"],
          {"current": edge.rows("silver"), "quarantine_reasons": reasons})
    try:
        edge.process({**edge.config["batches"][1], "batch_id": "same-clock-new-batch"})
        clock_rejected = False
    except ValueError as exc:
        clock_rejected = "strictly increasing" in str(exc)
    check("ambiguous_availability_clock_rejected", clock_rejected, {"rejected_equal_clock": clock_rejected})
    raw_bytes = (source / batches[1]["file"]).read_text()
    stored_raw = "".join(r["raw_line"] for r in sorted(p.rows("bronze"), key=lambda r:r["line_number"])
                        if r["batch_id"] == batches[1]["batch_id"])
    check("bronze_exact_raw_lines", stored_raw == raw_bytes, {"exact_match": stored_raw == raw_bytes})
    p.export(root / "reference_evidence")
    atomic_json(root / "acceptance_results.json", checks)
    return checks
