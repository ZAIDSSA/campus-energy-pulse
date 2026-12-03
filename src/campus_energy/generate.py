"""Reproducible synthetic sources, including a separate known-answer fixture."""
from datetime import datetime, timedelta
from pathlib import Path
import csv
import json
import random
from .rules import UTC, LOCAL, STEP, iso
from .pipeline import atomic_json


def event(event_id, meter, start, value, revision=1, received=None):
    return dict(event_id=event_id, meter_id=meter, interval_start=iso(start),
                received_at=iso(received or start + STEP + timedelta(minutes=1)), kwh=value, revision=revision)


def write_dataset(root, dates, batches, kind, seed):
    root = Path(root)
    root.mkdir(parents=True, exist_ok=True)
    registry = [dict(meter_id=f"M{i}", building_id=f"B{i}", building_type=kind,
                     high_kwh_threshold=20) for i, kind in enumerate(("Library", "Laboratory", "Teaching"), 1)]
    with (root / "meter_registry.csv").open("w", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(registry[0]))
        writer.writeheader(); writer.writerows(registry)
    with (root / "building_schedule.csv").open("w", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=["building_id", "weekday", "open_local", "close_local"])
        writer.writeheader()
        for building in ("B1", "B2", "B3"):
            for weekday in range(7):
                writer.writerow(dict(building_id=building, weekday=weekday,
                                     open_local="09:00" if weekday not in (4, 5) else "",
                                     close_local="17:00" if weekday not in (4, 5) else ""))
    manifest = []
    all_raw = []
    for index, (available, messages) in enumerate(batches, 1):
        filename = f"batches/batch_{index:02d}.jsonl"
        path = root / filename
        path.parent.mkdir(exist_ok=True)
        raw = "".join((json.dumps(m, sort_keys=True) if isinstance(m, dict) else m) + "\n" for m in messages)
        path.write_text(raw, encoding="utf-8")
        all_raw.append(raw)
        manifest.append(dict(batch_id=f"batch_{index:02d}", available_at=iso(available), file=filename))
    (root / "meter_events.jsonl").write_text("".join(all_raw), encoding="utf-8")
    atomic_json(root / "dataset.json", dict(kind=kind, seed=seed, time_zone="Asia/Riyadh",
                interval_minutes=15, metering="24 hours every day, independent of occupancy",
                local_dates=dates, batches=manifest))
    return root


def fixture(root):
    start = datetime(2026, 1, 4, 0, 0, tzinfo=LOCAL).astimezone(UTC)
    arrival = start + timedelta(hours=1, minutes=10)
    first = event("a10", "M1", start, 10)
    second = event("a12", "M1", start + STEP, 12)
    unchanged = event("b7", "M2", start, 7)
    return write_dataset(root, ["2026-01-04", "2026-01-05"], [
        (arrival, [first, second, unchanged]),
        (arrival + timedelta(minutes=5), [{**first, "received_at": iso(arrival + timedelta(minutes=4))},
                                         event("bad", "M1", start + 2*STEP, -4)]),
        (arrival + timedelta(minutes=10), [event("correct16", "M1", start+STEP, 16, 2, arrival+timedelta(minutes=9))]),
        (start + timedelta(days=1, hours=2), [event("late24", "M1", start+3*STEP, 24, received=start+timedelta(days=1, hours=1))]),
    ], "fixture", 214)


def demo(root, seed=214):
    rng = random.Random(seed)
    start = datetime(2026, 1, 4, 0, 0, tzinfo=LOCAL).astimezone(UTC)
    batches = []
    late = None
    for halfday in range(14):
        messages = []
        for slot in range(48):
            position = halfday * 48 + slot
            interval = start + position*STEP
            day = position // 96
            hour = interval.astimezone(LOCAL).hour
            for meter in range(1, 4):
                if meter == 3 and day == 3:
                    continue  # No readings: NULL total, not zero.
                value = round(5 + meter*2 + (7 if 9 <= hour < 17 else 0) + rng.uniform(-1, 1), 3)
                if meter == 2 and day == 4:
                    value = 0  # A distinct, complete, actual zero day.
                if meter == 1 and position == 180:
                    value = 28
                message = event(f"e-{meter}-{position}", f"M{meter}", interval, value)
                if meter == 1 and position == 10:
                    late = message
                    continue
                messages.append(message)
        available = start + timedelta(hours=12*(halfday+1), minutes=10)
        if halfday == 0:
            messages.append(dict(messages[0]))
            messages.append(event("invalid-negative", "M1", start+2*STEP, -4))
        if halfday == 2:
            late["received_at"] = iso(available - timedelta(minutes=1))
            messages.append(late)
            messages.append(event("correction", "M1", start+STEP, 18.5, 2, available-timedelta(minutes=2)))
        if halfday == 3:
            messages.append(event("stale", "M1", start+STEP, 9.0, 1, available-timedelta(minutes=1)))
        batches.append((available, messages))
    dates = [(start.astimezone(LOCAL) + timedelta(days=d)).date().isoformat() for d in range(7)]
    return write_dataset(root, dates, batches, "demo", seed)
