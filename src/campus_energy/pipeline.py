"""Incremental PySpark/Delta storage with a recoverable per-batch write plan."""
from __future__ import annotations
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
import csv
import json
import os

from .rules import canonical, digest, utc, iso, LOCAL, STEP, validate, daily_row, feature_row, event_fingerprint

SCHEMAS = {
    "bronze": "receipt_id string, batch_id string, line_number long, source string, raw_line string, received_at string, ingested_at string, pipeline_available_at string",
    "history": "meter_id string, interval_start string, revision long, event_id string, received_at string, kwh decimal(18,3), batch_id string, receipt_id string, first_available_at string",
    "silver": "meter_id string, interval_start string, revision long, event_id string, received_at string, kwh decimal(18,3), batch_id string, receipt_id string, first_available_at string",
    "quarantine": "receipt_id string, batch_id string, raw_line string, reasons string",
    "gold": "building_id string, local_date string, total_kwh decimal(18,3), spike_intervals long, expected_intervals long, accepted_intervals long, coverage_pct double, is_partial boolean",
    "features": "meter_id string, prediction_at string, last_known_kwh decimal(18,3), mean_last_four_kwh double, window_readings long, window_incomplete boolean, is_operating_hours boolean",
}
KEYS = {"bronze": ["receipt_id"], "history": ["meter_id", "interval_start", "revision"],
        "silver": ["meter_id", "interval_start"], "quarantine": ["receipt_id"],
        "gold": ["building_id", "local_date"], "features": ["meter_id", "prediction_at"]}


def atomic_json(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    with temporary.open("w", encoding="utf-8") as stream:
        json.dump(value, stream, ensure_ascii=False, indent=2, default=str)
        stream.flush()
        os.fsync(stream.fileno())
    temporary.replace(path)


def start_spark():
    from pyspark.sql import SparkSession
    from delta import configure_spark_with_delta_pip
    builder = (SparkSession.builder.master("local[2]").appName("CampusEnergyPulse")
               .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
               .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.shuffle.partitions", "2")
               .config("spark.databricks.delta.snapshotPartitions", "2")
               .config("spark.ui.enabled", "false")
               .config("spark.ui.showConsoleProgress", "false"))
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


class Pipeline:
    """One local writer; no multi-writer or distributed transaction claim.

    Classification uses small bounded demo data in Python. Persistence, history,
    conditional current-revision updates, and affected-day updates use Delta MERGE.
    A durable plan makes retries between table writes deterministic.
    """
    def __init__(self, spark, source, root):
        from delta.tables import DeltaTable
        self.spark, self.source, self.root = spark, Path(source), Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self.config = json.loads((self.source / "dataset.json").read_text())
        with (self.source / "meter_registry.csv").open(newline="", encoding="utf-8") as stream:
            self.registry = {r["meter_id"]: r for r in csv.DictReader(stream)}
        with (self.source / "building_schedule.csv").open(newline="", encoding="utf-8") as stream:
            self.schedules = {(r["building_id"], int(r["weekday"])): r for r in csv.DictReader(stream)}
        buildings = {r["building_id"] for r in self.registry.values()}
        if not self.registry or any((b, d) not in self.schedules for b in buildings for d in range(7)):
            raise ValueError("Registry and all seven weekday schedules are required")
        for r in self.registry.values():
            if Decimal(r["high_kwh_threshold"]) < 0:
                raise ValueError("Threshold must be nonnegative")
        self.identity = digest("".join((self.source / n).read_text() for n in
                                      ("dataset.json", "meter_registry.csv", "building_schedule.csv")))
        self.checkpoint_path = self.root / "checkpoint.json"
        self.checkpoint = json.loads(self.checkpoint_path.read_text()) if self.checkpoint_path.exists() else {
            "config_sha256": self.identity, "completed": {}, "seen_events": {}, "last_available_at": None}
        if self.checkpoint["config_sha256"] != self.identity:
            raise ValueError("Reference/configuration changed: use a new run directory")
        for table, schema in SCHEMAS.items():
            path = str(self.root / table)
            if not DeltaTable.isDeltaTable(spark, path):
                spark.createDataFrame([], schema).write.format("delta").mode("error").save(path)
        if not self.rows("gold"):
            self.merge("gold", [daily_row(b, d, [], self.registry) for b in sorted(buildings)
                                for d in self.config["local_dates"]], update=True)

    def rows(self, name, version=None):
        reader = self.spark.read.format("delta")
        if version is not None:
            reader = reader.option("versionAsOf", int(version))
        result = []
        for row in reader.load(str(self.root / name)).collect():
            result.append({k: format(v, ".3f") if isinstance(v, Decimal) else v
                           for k, v in row.asDict().items()})
        return sorted(result, key=lambda r: tuple(str(r[k]) for k in KEYS[name]))

    def merge(self, name, rows, update=False):
        if not rows:
            return
        from delta.tables import DeltaTable
        converted = []
        decimal_fields = {"silver": ["kwh"], "history": ["kwh"], "gold": ["total_kwh"],
                          "features": ["last_known_kwh"]}.get(name, [])
        for row in rows:
            row = dict(row)
            for field in decimal_fields:
                row[field] = Decimal(str(row[field])) if row.get(field) is not None else None
            converted.append(row)
        frame = self.spark.createDataFrame(converted, SCHEMAS[name])
        target = DeltaTable.forPath(self.spark, str(self.root / name))
        condition = " AND ".join(f"t.{key} = s.{key}" for key in KEYS[name])
        merge = target.alias("t").merge(frame.alias("s"), condition)
        if name == "silver":
            merge = merge.whenMatchedUpdateAll(condition="s.revision > t.revision")
        elif update:
            merge = merge.whenMatchedUpdateAll()
        merge.whenNotMatchedInsertAll().execute()

    def version(self, table):
        from delta.tables import DeltaTable
        return DeltaTable.forPath(self.spark, str(self.root / table)).history(1).first()["version"]

    def process(self, batch, fail_after_history=False):
        from datetime import datetime, timezone
        batch_id, available_at = batch["batch_id"], iso(utc(batch["available_at"]))
        raw_bytes = (self.source / batch["file"]).read_bytes()
        file_hash = __import__("hashlib").sha256(raw_bytes).hexdigest()
        identity = {"sha256": file_hash, "available_at": available_at}
        if batch_id in self.checkpoint["completed"]:
            if self.checkpoint["completed"][batch_id] != identity:
                raise ValueError("Completed batch ID was reused with different content or availability")
            pending = self.root / "pending.json"
            if pending.exists() and json.loads(pending.read_text())["batch_id"] == batch_id:
                pending.unlink()
            return {"batch_id": batch_id, "skipped_completed": True}
        pending_path = self.root / "pending.json"
        if pending_path.exists():
            plan = json.loads(pending_path.read_text())
            if plan["batch_id"] != batch_id or plan["identity"] != identity:
                raise ValueError("Resume the pending batch before submitting another one")
        else:
            previous = self.checkpoint["last_available_at"]
            if previous and utc(available_at) <= utc(previous):
                raise ValueError("New batches require a strictly increasing availability clock")
            seen = dict(self.checkpoint["seen_events"])
            history = {(r["meter_id"], r["interval_start"], r["revision"]): r for r in self.rows("history")}
            current = {(r["meter_id"], r["interval_start"]): r for r in self.rows("silver")}
            bronze, rejected, new_history, affected, updates = [], [], [], set(), {}
            counts = dict(received_messages=0, duplicate_messages=0, rejected_messages=0,
                          new_reading_updates=0, corrected_reading_updates=0, stale_messages=0,
                          late_valid_messages=0)
            for index, raw in enumerate(raw_bytes.decode("utf-8").splitlines(keepends=True), 1):
                counts["received_messages"] += 1
                receipt = digest(f"{batch_id}:{file_hash}:{index}")
                try:
                    parsed = json.loads(raw)
                    received = parsed.get("received_at") if isinstance(parsed, dict) else None
                except ValueError:
                    received = None
                bronze.append({"receipt_id": receipt, "batch_id": batch_id, "line_number": index,
                               "source": batch["file"], "raw_line": raw, "received_at": str(received) if received else None,
                               "ingested_at": iso(datetime.now(timezone.utc)), "pipeline_available_at": available_at})
                reading, reasons = validate(raw, self.registry, available_at)
                if reading:
                    event_id = reading["event_id"]
                    payload = event_fingerprint(reading)
                    if event_id in seen:
                        if seen[event_id] == payload:
                            counts["duplicate_messages"] += 1
                            continue
                        reasons = ["EVENT_ID_CONFLICT"]
                    else:
                        seen[event_id] = payload
                        key = reading["meter_id"], reading["interval_start"]
                        revision_key = (*key, reading["revision"])
                        prior = history.get(revision_key)
                        if prior and prior["kwh"] != reading["kwh"]:
                            reasons = ["REVISION_CONFLICT"]
                        else:
                            reading.update(batch_id=batch_id, receipt_id=receipt, first_available_at=available_at)
                            if prior is None:
                                history[revision_key] = reading
                                new_history.append(reading)
                            if utc(available_at) > utc(reading["interval_start"]) + STEP + timedelta(hours=1):
                                counts["late_valid_messages"] += 1
                            if key not in current or reading["revision"] > current[key]["revision"]:
                                counts["corrected_reading_updates" if key in current else "new_reading_updates"] += 1
                                current[key] = reading
                                updates[key] = reading
                                affected.add((self.registry[key[0]]["building_id"],
                                              utc(key[1]).astimezone(LOCAL).date().isoformat()))
                            else:
                                counts["stale_messages"] += 1
                if reasons:
                    counts["rejected_messages"] += 1
                    rejected.append({"receipt_id": receipt, "batch_id": batch_id,
                                     "raw_line": raw, "reasons": ",".join(reasons)})
            allowed = set(self.config["local_dates"])
            if any(day not in allowed for _, day in affected):
                raise ValueError("Valid event outside configured metering calendar; use a matching dataset")
            plan = {"batch_id": batch_id, "identity": identity, "seen_events": seen,
                    "bronze": bronze, "history": new_history, "silver": list(updates.values()),
                    "quarantine": rejected, "affected_days": sorted(affected), "counts": counts}
            atomic_json(pending_path, plan)
        self.merge("bronze", plan["bronze"])
        self.merge("history", plan["history"])
        self.merge("quarantine", plan["quarantine"])
        if fail_after_history:
            raise RuntimeError("Injected interruption after durable history write")
        self.merge("silver", plan["silver"])
        current = self.rows("silver")
        self.merge("gold", [daily_row(b, day, current, self.registry) for b, day in plan["affected_days"]], update=True)
        self.features(available_at)
        report = {"batch_id": batch_id, "available_at": available_at, **plan["counts"],
                  "affected_building_days": plan["affected_days"], "current_unique_readings": len(current),
                  "silver_delta_version": self.version("silver"), "source_sha256": file_hash}
        atomic_json(self.root / "quality" / f"{batch_id}.json", report)
        self.checkpoint["completed"][batch_id] = identity
        self.checkpoint["seen_events"] = plan["seen_events"]
        self.checkpoint["last_available_at"] = available_at
        atomic_json(self.checkpoint_path, self.checkpoint)
        pending_path.unlink()
        return report

    def features(self, prediction_at):
        history = self.rows("history")
        rows = [feature_row(m, prediction_at, history, self.registry, self.schedules) for m in sorted(self.registry)]
        existing = {(r["meter_id"], r["prediction_at"]): r for r in self.rows("features")}
        for row in rows:
            old = existing.get((row["meter_id"], row["prediction_at"]))
            if old is not None and old != row:
                raise AssertionError("Historical feature changed; availability contract violated")
        self.merge("features", rows)
        return rows

    def run(self):
        reports = []
        for batch in self.config["batches"]:
            reports.append(self.process(batch))
            print(f"BATCH {batch['batch_id']}: saved", flush=True)
        return reports

    def export(self, destination):
        destination = Path(destination)
        destination.mkdir(parents=True, exist_ok=True)
        for table in SCHEMAS:
            rows = self.rows(table)
            atomic_json(destination / f"{table}.json", rows)
            if rows:
                with (destination / f"{table}.csv").open("w", newline="", encoding="utf-8") as stream:
                    writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
                    writer.writeheader()
                    writer.writerows(rows)
        atomic_json(destination / "quality_reports.json", [json.loads(p.read_text()) for p in sorted((self.root / "quality").glob("*.json"))])
        silver = self.rows("silver")
        if silver:
            reading = next((r for r in silver if Decimal(r["kwh"]) > Decimal(self.registry[r["meter_id"]]["high_kwh_threshold"])), silver[0])
            building = self.registry[reading["meter_id"]]["building_id"]
            day = utc(reading["interval_start"]).astimezone(LOCAL).date().isoformat()
            bronze = next(r for r in self.rows("bronze") if r["receipt_id"] == reading["receipt_id"])
            indicator = next(r for r in self.rows("gold") if r["building_id"] == building and r["local_date"] == day)
            atomic_json(destination / "lineage.json", {"indicator": indicator, "contributing_reading": reading, "bronze": bronze})
