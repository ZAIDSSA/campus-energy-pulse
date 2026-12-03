# نبض الحرم | Campus Energy Pulse

**زايد عبد الرحمن الدوسري**

أكاديمية سدايا: [@SDAIAAcademy](https://github.com/SDAIAAcademy) · **#SDAIAAcademy**

مستودع مستقل لتحدي نبض الحرم، منفصل عن مشروع مسار. نبني مؤشرات طاقة موثوقة لثلاثة مبانٍ افتراضية، مع معالجة التكرار والتصحيحات والبيانات المتأخرة، وتجهيز ميزات تاريخية دون تسرب بيانات المستقبل.

[Open the main notebook in Colab](https://colab.research.google.com/github/ZAIDSSA/campus-energy-pulse/blob/main/Campus_Energy_Pulse.ipynb)

## Verified execution

The final verified code revision is [`73380ea7e36e0bc5e9d53b3a578c17210c56abaa`](https://github.com/ZAIDSSA/campus-energy-pulse/commit/73380ea7e36e0bc5e9d53b3a578c17210c56abaa). [Actual successful run](https://github.com/ZAIDSSA/campus-energy-pulse/actions/runs/47162955073): **13 rule tests and 13 native Delta acceptance checks passed**, using Python 3.12.16, Spark 3.5.8 and Delta 3.3.3. The demo produced **1,920 unique valid readings, 21 building-day rows and 42 feature rows**. [Executed notebook](evidence/Campus_Energy_Pulse_Executed.ipynb) · [Independent reconciliation](evidence/independent_verification.json).

The guide's daily product `building_energy_daily` is stored in the internal Delta `gold` dataset and exported as `evidence/gold.json`; `energy_features` is stored in Delta `features` and exported as `evidence/features.json`. Their keys, units and missing-data behavior are documented in the dictionary.

## Run from a fresh environment

Use Linux or Colab CPU, Python **3.12**, Java **17**. In Colab select the documented **2026.07 / Python 3.12** runtime, then run all notebook cells. The notebook creates an independent checkout and run directory and installs the pinned dependencies. It does not mount Drive or upload archives there.

For a local Linux environment:

```sh
git clone https://github.com/ZAIDSSA/campus-energy-pulse.git
cd campus-energy-pulse
python3.12 -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements.txt
PYTHONPATH=src python -m unittest discover -s tests -v
python scripts/run_project.py --run-dir runs/first --output artifacts/first
```

Set `JAVA_HOME` to a Java 17 installation. The first Spark start downloads the matching Delta Maven artifacts; internet access is needed for initial installation. Native Windows Hadoop is outside the supported runtime; use Colab or Linux. Use a **new empty run directory** for the complete acceptance suite. `Pipeline.run()` on an existing demo directory resumes from completed batch IDs.

Execution order: rule tests → real Delta acceptance tests → seven-day generated demo → daily indicators and historical features → chart and traceability exports. GitHub Actions runs the notebook with the same order, preserves the executed notebook as an artifact, and publishes evidence only after a successful run. See `evidence/run_summary.json` for the exact source commit that produced evidence; a dependency check alone is not execution evidence.

## Data and decisions

- Three buildings, one meter each, seven days, 15-minute **interval energy in kWh**, fixed seed 214. Sources: raw `meter_events.jsonl`, `meter_registry.csv`, `building_schedule.csv`, and batch manifests.
- UTC timestamps for storage and comparisons; **Asia/Riyadh** for local dates and operating schedules. Weekday is Monday=0. Friday/Saturday have blank open/close fields and mean closed. Other days operate 09:00–17:00. Occupancy does not stop metering: each meter expects 96 intervals per day.
- JSONL micro-batches simulate a stream, as allowed by the guide. Real Kafka remains in the separate Masar course project. Kafka is an optional extension here; the core uses actual **PySpark and Delta Lake**, not a replacement database.
- The generator supplies a strictly increasing **simulation availability clock**, representing when a replayed batch is released to the pipeline. New batch IDs cannot reuse an earlier cutoff. `first_available_at` comes from that release, never the provider's `received_at`. `ingested_at` separately records real wall-clock ingestion. This is a historical simulation, not a claim that 2026 events were processed at those historical wall-clock dates.
- Bronze preserves the original line including its newline, duplicates, invalid JSON, and source receipt metadata. A completed batch replay is skipped by its checksum and checkpoint; a redelivered message in a new batch remains in Bronze and is deduplicated downstream.
- Current Silver key: `(meter_id, interval_start)`. Revision history adds `revision`. Only a strictly higher valid revision updates current Silver. Same revision with a different kWh value is quarantined; an event ID with changed reading fields is also quarantined. A redelivery may have a new receive time without becoming a new reading. Old valid revisions can be retained in history but cannot undo the current revision.
- Gold updates only affected **original building dates**, including late arrivals. Missing totals are NULL; actual zero readings sum to 0. Partial totals and coverage are explicit. Spikes are strictly **greater than** the threshold.
- Features select completed intervals and revisions available at the prediction cutoff. The four-slot window is the four completed quarter-hours immediately before the cutoff; the mean uses available readings and carries their count and an incomplete flag. No targets or future labels enter features.
- Each batch writes a durable deterministic plan before Delta writes. Replays of partial writes use insert-only receipt/history/quarantine merges, conditional Silver merges and deterministic Gold/feature results. Reports and features are saved **before** checkpoint completion. This is a single-writer teaching implementation, not a cross-table distributed transaction or a concurrent-writer service.
- Reference files are fixed for a run and their combined hash is checked at restart. Registry or schedule changes require a fresh run. Out-of-calendar valid events fail explicitly instead of silently dropping a date.

## Verification and outputs

The fixture in `data/fixture/` is separate from the large generated demo. The acceptance suite checks same-batch replay, duplicate message delivery, invalid quarantine, correction isolation and Delta time travel, late attribution to the original day, historical feature stability, restart from checkpoint, recovery after an injected mid-write interruption, and old/conflicting/invalid revisions.

The guide's reference is a **four-interval window**: 22 → 50 kWh, coverage 50% → 75%, one spike and one invalid record. Daily coverage keeps the full 96-interval denominator; it is not replaced by the four-slot fixture window. The demo also includes one completely missing day and one complete zero day to show the difference.

`artifacts/first/` or the successful CI evidence contains the batch reports, Gold, feature/history/current tables, quarantine, source lineage, acceptance results, runtime and source commit, and the chart. `lineage.json` traces a real indicator contribution through Silver to the exact raw Bronze receipt. Evidence is produced by assertions against actual Delta tables. Generated large/demo sources and full Delta working tables stay outside Git.

![Seven-day indicators](evidence/campus_energy_results.png)

See [architecture](docs/architecture.md) and [field dictionary](docs/data_dictionary.md). No paid service, personal university data, credentials, deployment, or forecasting model is required. The bounded Python transformations collect the small educational dataset; a large production stream would require distributed transformations and stronger orchestration.

Course reference: **Modern Data Engineering for AI Systems, SDA-DSC-214**, Campus Energy Pulse optional enrichment guide by **Meaad Al-Marri**. This challenge applies the course's Bronze ingestion, Delta revisions, quality, monitoring and feature-cutoff concepts. Apache Spark, Delta Lake, Python and Matplotlib provide the underlying libraries. Optional sharing is a separate user action.
