"""Small, deterministic transformations; no Spark dependency for rule tests."""
from __future__ import annotations
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from zoneinfo import ZoneInfo
import hashlib
import json
import math

UTC = timezone.utc
LOCAL = ZoneInfo("Asia/Riyadh")
STEP = timedelta(minutes=15)


def utc(value):
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        raise ValueError("Timestamp must include its UTC offset")
    return dt.astimezone(UTC)


def iso(value):
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def digest(value):
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def event_fingerprint(reading):
    # A transport redelivery may have a new receive time; its reading is the same.
    return digest(canonical({k: reading[k] for k in ("event_id", "meter_id", "interval_start", "kwh", "revision")}))


def validate(raw, registry, available_at):
    """Return normalized reading or explicit quarantine reasons, never impute."""
    try:
        event = json.loads(raw)
    except (ValueError, TypeError):
        return None, ["INVALID_JSON"]
    if not isinstance(event, dict):
        return None, ["NOT_AN_OBJECT"]
    required = ("event_id", "meter_id", "interval_start", "received_at", "kwh", "revision")
    if any(k not in event or event[k] is None for k in required):
        return None, ["MISSING_REQUIRED_FIELD"]
    reasons = []
    if not isinstance(event["event_id"], str) or not event["event_id"].strip():
        reasons.append("INVALID_EVENT_ID")
    if not isinstance(event["meter_id"], str) or event["meter_id"] not in registry:
        reasons.append("UNKNOWN_METER")
    try:
        start, received = utc(event["interval_start"]), utc(event["received_at"])
        if start.minute % 15 or start.second or start.microsecond:
            reasons.append("MISALIGNED_INTERVAL")
        if received > utc(available_at):
            reasons.append("RECEIVED_AFTER_BATCH_AVAILABILITY")
        if received < start + STEP:
            reasons.append("INTERVAL_NOT_COMPLETED_AT_RECEIPT")
    except (ValueError, TypeError, AttributeError):
        reasons.append("INVALID_TIMESTAMP")
        start = received = None
    try:
        if isinstance(event["kwh"], bool):
            raise ValueError()
        energy = Decimal(str(event["kwh"]))
        if not energy.is_finite():
            raise ValueError()
        if energy < 0:
            reasons.append("NEGATIVE_KWH")
        if energy != energy.quantize(Decimal("0.001")) or abs(energy) >= 10**12:
            reasons.append("KWH_PRECISION_OR_RANGE")
    except (InvalidOperation, ValueError, TypeError):
        reasons.append("INVALID_KWH")
        energy = None
    revision = event["revision"]
    if type(revision) is not int or revision < 1:
        reasons.append("INVALID_REVISION")
    if reasons:
        return None, reasons
    return {"event_id": event["event_id"], "meter_id": event["meter_id"],
            "interval_start": iso(start), "received_at": iso(received),
            "kwh": format(energy, ".3f"), "revision": revision}, []


def daily_row(building, day, current, registry):
    """24/7 metering is independent of occupancy; count actual local-day slots."""
    begin = datetime.fromisoformat(day).replace(tzinfo=LOCAL)
    end = begin + timedelta(days=1)
    meters = {m for m, r in registry.items() if r["building_id"] == building}
    expected = int((end.astimezone(UTC) - begin.astimezone(UTC)) / STEP) * len(meters)
    readings = [r for r in current if r["meter_id"] in meters
                and utc(r["interval_start"]).astimezone(LOCAL).date().isoformat() == day]
    total = sum((Decimal(r["kwh"]) for r in readings), Decimal(0)) if readings else None
    spikes = sum(Decimal(r["kwh"]) > Decimal(str(registry[r["meter_id"]]["high_kwh_threshold"]))
                 for r in readings)
    return {"building_id": building, "local_date": day,
            "total_kwh": format(total, ".3f") if total is not None else None,
            "spike_intervals": spikes, "expected_intervals": expected,
            "accepted_intervals": len(readings),
            "coverage_pct": round(100 * len(readings) / expected, 6) if expected else None,
            "is_partial": len(readings) < expected}


def feature_row(meter, prediction_at, history, registry, schedules):
    """Select revisions by first pipeline availability, not event timestamps."""
    cutoff = utc(prediction_at)
    known = {}
    for r in history:
        if (r["meter_id"] == meter and utc(r["first_available_at"]) <= cutoff
                and utc(r["interval_start"]) + STEP <= cutoff):
            key = r["interval_start"]
            if key not in known or r["revision"] > known[key]["revision"]:
                known[key] = r
    boundary = cutoff.replace(minute=(cutoff.minute // 15) * 15, second=0, microsecond=0)
    values = [Decimal(r["kwh"]) for r in known.values()
              if boundary - 4 * STEP <= utc(r["interval_start"]) < boundary]
    last = max(known.values(), key=lambda r: utc(r["interval_start"]), default=None)
    local = cutoff.astimezone(LOCAL)
    schedule = schedules[(registry[meter]["building_id"], local.weekday())]
    operating = bool(schedule["open_local"] and schedule["close_local"]
                     and schedule["open_local"] <= local.strftime("%H:%M") < schedule["close_local"])
    return {"meter_id": meter, "prediction_at": iso(cutoff),
            "last_known_kwh": last["kwh"] if last else None,
            "mean_last_four_kwh": float(sum(values) / len(values)) if values else None,
            "window_readings": len(values), "window_incomplete": len(values) < 4,
            "is_operating_hours": operating}
