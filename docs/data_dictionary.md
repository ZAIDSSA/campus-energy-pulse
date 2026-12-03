# Field dictionary

| Table/source | Key | Important fields and units |
|---|---|---|
| Meter events | event_id | meter_id, interval_start UTC, received_at UTC, kwh = energy in one 15-minute interval, revision integer >= 1 |
| Registry | meter_id | building_id, building_type, high_kwh_threshold in interval kWh; valid for the configured simulation |
| Schedule | building_id + weekday | Monday=0; open_local/close_local HH:MM in Asia/Riyadh; two blanks mean closed |
| Batch manifest | batch_id | relative source file, available_at simulated UTC release; local_dates defines the metering calendar |
| Bronze | receipt_id | batch_id, line_number, source, raw_line (including newline), provider received_at (raw string or NULL), actual ingested_at UTC, pipeline_available_at simulation UTC |
| History | meter_id + interval_start + revision | kwh decimal(18,3), event_id, batch_id, receipt_id, received_at, first_available_at simulation UTC; first accepted value and availability are immutable |
| Silver current | meter_id + interval_start | Highest valid revision and its original source lineage |
| Quarantine | receipt_id | batch_id, raw_line, comma-separated reason codes |
| Gold | building_id + local_date | total_kwh decimal or NULL; spike_intervals; expected_intervals; accepted_intervals; coverage_pct; is_partial |
| Features | meter_id + prediction_at UTC | last_known_kwh decimal or NULL; mean_last_four_kwh or NULL; window_readings 0..4; window_incomplete; is_operating_hours |
| Batch quality | batch_id | received_messages, duplicate_messages, rejected_messages, new_reading_updates, corrected_reading_updates, stale_messages, late_valid_messages; affected_building_days, current_unique_readings, source_sha256, silver_delta_version |

Validation reasons include INVALID_JSON, NOT_AN_OBJECT, MISSING_REQUIRED_FIELD, INVALID_EVENT_ID, UNKNOWN_METER, INVALID_TIMESTAMP, MISALIGNED_INTERVAL, RECEIVED_AFTER_BATCH_AVAILABILITY, INTERVAL_NOT_COMPLETED_AT_RECEIPT, NEGATIVE_KWH, INVALID_KWH, KWH_PRECISION_OR_RANGE, INVALID_REVISION, EVENT_ID_CONFLICT and REVISION_CONFLICT. Validation excludes boolean kWh/revisions, non-finite values and unsupported precision/range. No rejected record contributes to current Silver, totals or coverage.

Coverage counts unique business keys against scheduled metering slots, not transport messages. All local dates, including empty dates, have Gold rows. A NULL total indicates zero accepted readings, while decimal 0.000 can represent genuine recorded zero consumption. Operating schedules are used only as features, not to shrink the 24-hour metering denominator.
