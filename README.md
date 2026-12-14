DGP1.eyJ2IjoxLCJyIjoiMjMyMTUxIiwibiI6IlBhdmFuIFByYXZpbiBTYXdhbnQiLCJzIjoxNzk3MjI3MzE1Nzg5LCJhIjp7ImExIjoiMjcyNjk4IiwiYTIiOiI3MDM2My43OSIsImEzIjoiMTQiLCJhNCI6IjQyLjEzIiwiYTUiOiJNSDM5OTItMiwgTUg2ODAwLTIsIE1IODk4NS0yLCBNSDk2MjQtMSIsImE2IjoiNzAzNjMuNzkiLCJhNyI6IjE0In0sInQiOnsiYTEiOls5NzA4NzkyLDk3MDg3OTJdLCJhMiI6Wzk3MjI2MzEsOTcyMjYzMV0sImEzIjpbOTczMzY4NSw5NzM0MDQ5XSwiYTQiOls5NzQyMzI5LDk3NDQzNzNdLCJhNSI6Wzk3NTk3NzEsOTc1OTc3MV0sImE2IjpbOTc3MjQxNyw5NzcyNDE3XSwiYTciOls5Nzc3NzQ4LDk3Nzg0OTddfSwiY3IiOjg0NTQ0NTEsImciOjk3OTgzNDh9.hao5db

# Night Shift Handover — NOC Pipeline

**DigiPlus IT Campus Assessment | Roll 232151**

This repository contains my Python solution for the DigiPlus IT Night Shift Handover assessment. It processes telecom KPI records, deduplicates readings, calculates traffic and utilization metrics, detects incidents, identifies potential sleeping cells, and presents the results through a lightweight web dashboard.

## Overview

### What it builds

- **Pipeline (`pipeline.py`):** Reads KPI data in chunks, parses records using worker processes, and deduplicates by `(cell_id, interval_slot)`, retaining the record with the highest `ingest_seq`.
- **Detection (`detect.py`):** Identifies outage incidents, applies maintenance classification, and detects potential sleeping cells.
- **Metrics (`metrics.py`):** Calculates traffic volume and mean PRB utilization.
- **Console (`serve.py` + `static/index.html`):** Displays incidents, a 480-cell × 48-hour status heatmap, and sleeping-cell suspects with supporting evidence.
- **Entry point (`run.py`):** Provides command-line execution, benchmarking, report generation, and dashboard serving.

## Requirements

- Python 3.10+
- No third-party Python packages required

Place the provided input files in the project directory:

- `kpi_5min.csv`
- `cells.csv`
- `maintenance.csv`

These input files are excluded from version control.

## How to Run

### 1. Base pipeline (A1–A5)

```bash
python run.py --kpi kpi_5min.csv --cells cells.csv --maint maintenance.csv --workers 4 --out report.json
```

This executes the pipeline, prints the assessment metrics, and writes the generated report.

### 2. Web console

```bash
python run.py --kpi kpi_5min.csv --cells cells.csv --maint maintenance.csv --workers 4 --serve --port 8000
```

Open the dashboard in your browser:

http://localhost:8000

### 3. Benchmark

```bash
python run.py --benchmark --kpi kpi_5min.csv
```

This benchmarks the pipeline with one and four workers, reports throughput, and writes the results to `benchmark.json`.

## Assessment Results (A1–A5)

| Answer | Description | Result |
|---|---|---:|
| A1 | Clean readings after deduplication | 272,620 |
| A2 | Total traffic (GB) | 70,356.85 |
| A3 | Unplanned incidents | 17 |
| A4 | Mean PRB utilization | 42.14% |
| A5 | Potential sleeping cells | MH3992-2, MH6800-2, MH8985-2, MH9624-1 |

### Sleeping-cell evidence

The following cells were identified as potential sleeping cells based on sustained zero traffic while available, compared with active traffic during the same time-of-day window on day one.

| Cell | Day 2 zero-traffic window | Duration | Day 1 traffic in matching window |
|---|---|---:|---:|
| MH6800-2 | 11:20–15:35 IST | 255 min | 26,457.39 MB |
| MH8985-2 | 11:30–14:10 IST | 160 min | 7,462.30 MB |
| MH3992-2 | 11:35–15:20 IST | 225 min | 9,628.69 MB |
| MH9624-1 | 12:25–16:05 IST | 220 min | 7,027.10 MB |

These are potential sleeping-cell suspects based on the implemented heuristic, rather than definitive proof of a network fault.

## Change Request Results (A6–A7)

The change request was evaluated using the original KPI dataset together with the official late-arriving KPI feed.

### Changes applied

- Integrated late-arriving KPI records from `kpi_late.csv`.
- Applied the existing R1 deduplication rule, retaining the record with the highest `ingest_seq` for each deduplication key.
- Updated the incident detection threshold from two to three consecutive down intervals.

### Execution

```bash
python run.py --kpi kpi_5min.csv kpi_late.csv --min-run 3 --workers 4 --out report_cr.json
```

### Results

| Metric | Result |
|---|---:|
| Total rows read | 278,289 |
| Clean readings | 272,698 |
| Total traffic | 70,363.79 GB |
| Mean PRB utilization | 42.13% |
| Unplanned incidents | 14 |
| **A6 — Total traffic after change request** | **70,363.79 GB** |
| **A7 — Unplanned incidents after change request** | **14** |

The change-request report was generated locally as `report_cr.json`.

The run processes the supplied KPI files together, applying the deduplication logic across their combined records to ensure late-arriving updates are considered.

Input CSV files and generated reports are excluded from version control.

## Data Dictionary Discrepancy

The supplied data dictionary describes `prb_util` as follows:

- ALPHA and CHARLIE provide percentages.
- BRAVO provides ratios between 0 and 1.

The observed data ranges indicate that the BRAVO and CHARLIE descriptions are reversed.

| Cluster | Observed representation | Treatment |
|---|---|---|
| ALPHA | 0–100 | Used as percentage |
| BRAVO | 0–100 | Used as percentage |
| CHARLIE | 0–1 | Multiplied by 100 |

I followed the observed data rather than the inconsistent dictionary description.

Scaling BRAVO as a ratio would produce an implausible mean PRB utilization of approximately 1786.16%, supporting the conclusion that the dictionary is incorrect.

## Implementation Details

### R1 — Deduplication

- Deduplication key: `(cell_id_normalized, slot_index)`
- Highest `ingest_seq` wins.
- Cell IDs are normalized using `strip().upper()`.

### R2 — Late-arriving records

Records are processed based on their interval and sequence information rather than assuming arrival order represents chronological order.

Additional KPI files can be passed through the same ingestion and deduplication pipeline.

### R3 — Traffic calculation

For each cell:

1. Sort readings chronologically.
2. Treat the first reading as the baseline, contributing zero traffic.
3. If the counter increases, calculate the difference.
4. If the counter decreases, treat it as a counter restart and use the current counter value.
5. Sum traffic deltas across cells and convert bytes to GB using the implemented decimal conversion.

### R4 — Outage detection

A slot is considered down when a reading exists and `avail_sec == 0`.

Missing readings are not automatically classified as outages.

### R5 — Incident detection

- Default minimum incident duration: two consecutive five-minute down slots.
- Missing slots break consecutive outage runs.
- Overlapping incidents from cells belonging to the same site are merged according to the implemented site-level incident logic.
- The change-request execution uses a three-consecutive-interval threshold.

### R6 — Maintenance classification

An incident is classified as planned only when it falls fully within an approved maintenance window for the same site.

Maintenance timestamps are interpreted as IST (UTC+05:30) and converted to UTC for comparison.

### R7 — PRB utilization

PRB values are normalized to percentages before averaging.

Empty values are excluded from the mean.

CHARLIE values are converted from ratios to percentages based on the observed dataset.

## Sleeping-Cell Detection Method

A cell is flagged as a potential sleeping cell when it remains available but carries no traffic for a sustained period on day two, despite evidence of normal activity during the corresponding time-of-day window on day one.

### Detection steps

1. Calculate per-slot traffic volume using counter deltas.
2. Scan day-two slots for contiguous intervals where a reading exists, `avail_sec > 0`, and traffic volume equals zero.
3. Retain candidate runs of at least 24 consecutive five-minute slots (two hours).
4. Compare the corresponding day-one time window.
5. Require at least six active slots and at least 1 MB of traffic during the day-one comparison window.
6. Exclude decommissioned cells.

This conservative heuristic helps distinguish sustained anomalous inactivity from cells that are routinely quiet during the same time period.

## Benchmark Results

Measured locally on Windows using the provided `kpi_5min.csv` dataset containing 278,183 data rows.

Each worker configuration was benchmarked three times. The best elapsed time is reported.

| Workers | Rows read | Best time (s) | Rows/sec |
|---:|---:|---:|---:|
| 1 | 278,183 | 3.453 | 80,571 |
| 4 | 278,183 | 3.263 | 85,243 |

Four workers were approximately 5.8% faster in this particular benchmark.

Results may vary with system load, Python process startup, serialization, and input size. The measurement includes parsing and deduplication, so multiprocessing overhead is part of the benchmark.

## Design Decisions and Scope

- **No geographic map:** The dataset does not contain geographic coordinates. The dashboard instead provides a time-versus-cell heatmap across the 48-hour observation period.
- **No database:** The pipeline uses an in-memory deduplicated store and generates a JSON report for the dashboard.
- **No external dependencies:** The implementation uses Python's standard library to simplify execution and setup.
- **Conservative sleeping-cell detection:** The heuristic uses sustained inactivity and historical comparison rather than attempting generalized machine-learning anomaly detection.
- **No authentication:** Authentication was outside the assessment scope.

## Project Structure

| File | Purpose |
|---|---|
| `run.py` | CLI entry point |
| `pipeline.py` | Streaming ingestion, worker-pool parsing, and deduplication |
| `detect.py` | Incident and sleeping-cell detection |
| `metrics.py` | Traffic and PRB calculations |
| `serve.py` | Lightweight web server |
| `static/index.html` | Dashboard UI |
| `benchmark.json` | Benchmark results |

Input CSV files and generated reports are excluded from version control.
