import json
import unittest
from campus_energy.rules import validate, daily_row, feature_row, event_fingerprint

REG = {"M1": {"building_id": "B1", "high_kwh_threshold": "20"}}
SCHEDULES = {("B1", d): {"open_local": "09:00", "close_local": "17:00"} for d in range(7)}
BASE = dict(event_id="x", meter_id="M1", interval_start="2026-01-03T21:00:00Z",
            received_at="2026-01-03T21:16:00Z", kwh=10, revision=1)


class RuleTests(unittest.TestCase):
    def reject(self, changes, expected):
        row, reasons = validate(json.dumps({**BASE, **changes}), REG, "2026-01-04T10:00:00Z")
        self.assertIsNone(row); self.assertIn(expected, reasons)

    def test_negative(self): self.reject({"kwh": -4}, "NEGATIVE_KWH")
    def test_unknown(self): self.reject({"meter_id": "UNKNOWN"}, "UNKNOWN_METER")
    def test_alignment(self): self.reject({"interval_start": "2026-01-03T21:01:00Z"}, "MISALIGNED_INTERVAL")
    def test_naive_time(self): self.reject({"interval_start": "2026-01-03T21:00:00"}, "INVALID_TIMESTAMP")
    def test_nonfinite(self): self.reject({"kwh": "NaN"}, "INVALID_KWH")
    def test_revision_boolean(self): self.reject({"revision": True}, "INVALID_REVISION")
    def test_not_completed(self): self.reject({"received_at": "2026-01-03T21:01:00Z"}, "INTERVAL_NOT_COMPLETED_AT_RECEIPT")
    def test_future_receipt(self): self.reject({"received_at": "2026-01-05T10:00:00Z"}, "RECEIVED_AFTER_BATCH_AVAILABILITY")
    def test_bad_json(self): self.assertEqual(validate("{", REG, "2026-01-04T10:00:00Z")[1], ["INVALID_JSON"])
    def test_missing(self): self.assertEqual(validate("{}", REG, "2026-01-04T10:00:00Z")[1], ["MISSING_REQUIRED_FIELD"])

    def test_redelivery_receive_time_is_not_a_reading_change(self):
        self.assertEqual(event_fingerprint(BASE), event_fingerprint({**BASE, "received_at": "2026-01-04T00:00:00Z"}))
        self.assertNotEqual(event_fingerprint(BASE), event_fingerprint({**BASE, "kwh": 90}))

    def test_daily_null_zero_and_strict_spike(self):
        empty = daily_row("B1", "2026-01-04", [], REG)
        self.assertIsNone(empty["total_kwh"]); self.assertEqual(empty["expected_intervals"], 96)
        readings = [dict(BASE, kwh="0.000")]
        self.assertEqual(daily_row("B1", "2026-01-04", readings, REG)["total_kwh"], "0.000")
        readings[0]["kwh"] = "20.000"
        self.assertEqual(daily_row("B1", "2026-01-04", readings, REG)["spike_intervals"], 0)

    def test_cutoff_revisions_and_missing_window(self):
        first = dict(BASE, kwh="10.000", first_available_at="2026-01-03T21:20:00Z")
        future = dict(first, kwh="40.000", revision=2, first_available_at="2026-01-04T00:00:00Z")
        before = feature_row("M1", "2026-01-03T22:00:00Z", [first], REG, SCHEDULES)
        after = feature_row("M1", "2026-01-03T22:00:00Z", [first, future], REG, SCHEDULES)
        self.assertEqual(before, after); self.assertEqual(after["window_readings"], 1)
        self.assertTrue(after["window_incomplete"]); self.assertEqual(after["mean_last_four_kwh"], 10)

if __name__ == "__main__": unittest.main()
