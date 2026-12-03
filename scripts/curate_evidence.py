"""Keep bounded actual output samples in Git; full exports remain artifacts."""
from pathlib import Path
import json
import shutil
root = Path(__file__).resolve().parents[1]
source = root / "artifacts/evidence"
destination = root / "evidence"
destination.mkdir(exist_ok=True)
for name in ("run_summary.json", "acceptance_results.json", "gold.json", "features.json",
             "quality_reports.json", "quarantine.json", "lineage.json", "campus_energy_results.png",
             "reference_gold.json", "reference_features.json", "reference_quarantine.json",
             "reference_quality_reports.json", "reference_lineage.json"):
    shutil.copy2(source / name, destination / name)
for table in ("bronze", "history", "silver"):
    rows = json.loads((source / f"{table}.json").read_text())
    (destination / f"{table}_sample.json").write_text(json.dumps(rows[:5], indent=2), encoding="utf-8")
(destination / "README.md").write_text(
    "# Actual execution evidence\n\nSource commit and runtime: `run_summary.json`. "
    "Acceptance results are read from real Spark/Delta tables. Bronze, history and current "
    "Silver files here contain five-row samples; full exports and the executed notebook are "
    "available in the successful GitHub Actions run artifact.\n", encoding="utf-8")
