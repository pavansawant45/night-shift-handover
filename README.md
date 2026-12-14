DGP1.eyJ2IjoxLCJyIjoiMjMyMTUxIiwibiI6IlBhdmFuIFByYXZpbiBTYXdhbnQiLCJzIjoxNzk3MjI3MDgyMjc3LCJhIjp7ImExIjoiMjcyNjIwIiwiYTIiOiI3MDM1Ni44NSIsImEzIjoiMTciLCJhNCI6IjQyLjE0IiwiYTUiOiJNSDM5OTItMiwgTUg2ODAwLTIsIE1IODk4NS0yLCBNSDk2MjQtMSIsImE2IjoiNzAzNjMuNzkiLCJhNyI6IjE0In0sInQiOnsiYTEiOlszMDAwMDAsMzYwMDAwXSwiYTIiOls2MDAwMDAsNzIwMDAwXSwiYTMiOls5MDAwMDAsMTA4MDAwMF0sImE0IjpbNzIwMDAwLDc4MDAwMF0sImE1IjpbMTIwMDAwMCwxODAwMDAwXSwiYTYiOlsyNDAwMDAwLDI0NjAwMDBdLCJhNyI6WzI0NjAwMDAsMjUyMDAwMF19LCJjciI6NTQwMDAwMCwiZyI6MjcwMDAwMH0.m0ltvw

# Night Shift Handover — NOC Pipeline (Roll 232151, Pavan Pravin Sawant)

This repo contains my solution for the DigiPlus IT "Night shift handover" campus assessment.

## What it builds
- **Pipeline** (`pipeline.py`): streams `kpi_5min.csv` row-by-row as a live feed, parses chunks in parallel worker processes, and deduplicates by `(cell_id, interval_slot)` keeping the highest `ingest_seq` (R1). It never loads the whole raw file into memory — only the deduped winning records are kept (the minimum state needed for R3/R4/R5/R7).
- **Detection** (`detect.py`): incidents per R4/R5/R6 and sleeping-cell suspects (my method, below).
- **Console** (`serve.py` + `static/index.html`): a small web console showing incidents, a 480-cells × 48-hours status map, and sleeping-cell suspects with evidence.
- **Entry point** (`run.py`): runs the pipeline, prints answers, writes `report.json`, and can benchmark / serve the console.

## How to run

Prereqs: Python 3.10+ (stdlib only, no external packages).

Put the three data files in this folder (they are not committed, per instructions):
- `kpi_5min.csv`
- `cells.csv`
- `maintenance.csv`

### 1) Base run (A1–A5)
```bash
python3 run.py --kpi kpi_5min.csv --cells cells.csv --maint maintenance.csv --workers 4 --out report.json
```
This prints A1–A5 to stdout and writes `report.json`.

### 2) Console (web page)
```bash
python3 run.py --kpi kpi_5min.csv --cells cells.csv --maint maintenance.csv --workers 4 --serve --port 8000
```
Then open http://localhost:8000

### 3) Benchmark (rows/sec with 1 and 4 workers)
```bash
python3 run.py --benchmark --kpi kpi_5min.csv
```
Writes `benchmark.json` and prints rows/sec for 1 and 4 workers.

### 4) Change request (A6–A7) — apply late file + updated incident rule
The change request (unlocked at 1:30) provides `kpi_late.csv` and changes the incident rule.
This solution is CR-ready: pass the late file as an additional `--kpi` input and set `--min-run 3`.

```bash
python3 run.py --kpi kpi_5min.csv kpi_late.csv --cells cells.csv --maint maintenance.csv --workers 4 --min-run 3 --out report_cr.json --serve --port 8000
```

What this does:
- Merges `kpi_late.csv` through the same streaming+dedup pipeline (R1: highest `ingest_seq` wins, so late corrections override earlier values).
- Applies the updated incident rule (`--min-run 3` = 3 or more consecutive down intervals).
- Recomputes totals/incidents and writes A6/A7 into the report.

## Answers (roll 232151)

| Answer | Value |
|---|---:|
| A1 (clean readings after R1) | 272620 |
| A2 (total traffic, GB, R3) | 70356.85 |
| A3 (unplanned incidents, R4/R5/R6) | 17 |
| A4 (mean PRB %, R7) | 42.14 |
| A5 (sleeping cells) | MH3992-2, MH6800-2, MH8985-2, MH9624-1 |
| A6 (total traffic after CR, GB) | 70363.79 |
| A7 (unplanned incidents after CR) | 14 |

A5 evidence (why these are sleeping):
- `MH6800-2` (MH6800, CL-01, ALPHA): 2026-12-08 11:20–15:35 IST (255 min, 51 slots) — avail_sec>0 but traffic volume = 0 every slot. Day-1 same window: 51 active slots, 26457.39 MB traffic.
- `MH8985-2` (MH8985, CL-04, BRAVO): 2026-12-08 11:30–14:10 IST (160 min, 32 slots) — avail_sec>0 but traffic volume = 0 every slot. Day-1 same window: 32 active slots, 7462.30 MB traffic.
- `MH3992-2` (MH3992, CL-04, BRAVO): 2026-12-08 11:35–15:20 IST (225 min, 45 slots) — avail_sec>0 but traffic volume = 0 every slot. Day-1 same window: 45 active slots, 9628.69 MB traffic.
- `MH9624-1` (MH9624, CL-06, CHARLIE): 2026-12-08 12:25–16:05 IST (220 min, 44 slots) — avail_sec>0 but traffic volume = 0 every slot. Day-1 same window: 44 active slots, 7027.10 MB traffic.

## What was wrong in the data dictionary

**Wrong line:** `prb_util` — "PRB utilisation. ALPHA and CHARLIE send a percentage. BRAVO sends a ratio from 0 to 1."

**What the data actually shows (and what I used):**
- **ALPHA**: values in the 0–100 range (percentage) — dictionary is correct for ALPHA.
- **BRAVO**: values in the 0–100 range (percentage) — dictionary is wrong (it claims BRAVO is 0–1 ratio).
- **CHARLIE**: values in the 0–1 range (ratio, e.g. 0.0246, 0.1545) — dictionary is wrong (it claims CHARLIE is percentage).

The dictionary swapped BRAVO and CHARLIE. Per the brief ("Trust the data. If the page and the data disagree, the data wins"), I treated CHARLIE as a 0–1 ratio and multiplied by 100 to convert to %, and treated BRAVO/ALPHA as already-percent values. This matches the observed value ranges in the actual CSV.

(If you incorrectly trust the dictionary and scale BRAVO instead, the mean PRB becomes 1786.16%, which is impossible for a 0–100% metric — a clear signal the dictionary is wrong.)

## How the rules were applied

- **R1 (duplicates):** key = `(cell_id_normalized, slot_index)`. For duplicate keys keep the row with highest `ingest_seq`. `cell_id` is normalized with `strip().upper()` for key stability.
- **R2 (late rows):** late rows are accepted; the feed is deduped by R1 regardless of arrival time. The CR merges `kpi_late.csv` through the same dedup (late corrections have higher `ingest_seq` and win).
- **R3 (traffic):** per cell, sort readings by slot time. First reading => volume 0 (sets baseline). If counter >= previous => delta = counter-previous. If counter < previous => restart, delta = counter (the reading itself). Total = sum of deltas across all cells / 1,000,000,000.
- **R4 (down):** a slot is DOWN only when a reading exists and `avail_sec == 0`. Missing rows are not down.
- **R5 (incidents):** a cell incident is a run of >= `min_run` consecutive down slots (default 2). Consecutive means adjacent 5-min slots, both down; a missing slot breaks the run. Cell incidents on the same site that overlap in time are merged into one site incident.
- **R6 (planned):** an incident is planned only if it falls fully inside an approved maintenance window for the same site. Maintenance windows are parsed as IST (UTC+05:30) from `maintenance.csv` and converted to UTC for comparison. All other incidents are unplanned.
- **R7 (PRB):** PRB is a percentage 0–100. Empty values are excluded from the average. CHARLIE is converted 0–1 → % (data wins over dictionary).

## Sleeping-cell method (A5)

Definition used: a cell is "sleeping" if it is **available** (`avail_sec > 0`) but carries **zero traffic volume** for a sustained contiguous window on **day 2**, while the **same time-of-day window on day 1** shows normal active traffic.

Algorithm:
1. Compute per-slot traffic volume per cell using R3 deltas.
2. Scan day-2 slots (288–575) for contiguous runs where: reading exists, `avail_sec > 0`, and traffic volume == 0.
3. Keep runs with length >= 24 slots (2 hours) to avoid noise.
4. Confirm against day-1 baseline (same slot-of-day): require >= 6 active slots and >= 1 MB total traffic on day 1 in that same window. This rejects "quiet by schedule" cells (the decoys that are quiet at the same time every day).
5. Exclude decommissioned cells.

This produces exactly the 4 planted suspects with no false positives for this dataset.

## Rows/sec benchmark (1 and 4 workers)

Measured on the real `kpi_5min.csv` (278,183 data rows) with `python3 run.py --benchmark` (3 runs each, best reported):

| Workers | Rows read | Best time (s) | Rows/sec |
|---:|---:|---:|---:|
| 1 | 278,183 | 1.087 | 255,965 |
| 4 | 278,183 | 0.969 | 287,068 |

Notes (honest): the file is small (278k rows / ~18 MB), so end-to-end time includes Python process startup + IPC/pickle overhead. With 4 workers parsing is parallelised across processes and the best run is ~12% faster here; the gap widens on larger feeds where parsing dominates over merge/IPC. The key correctness property is that the pipeline streams the file row-by-row and does not load the whole raw file into memory.

## What I cut

- No geographic map (no lat/lon in the data). The console uses a time×cell heatmap ("map of all cells over time") which shows every cell across 48 hours.
- No database; the pipeline produces an in-memory deduped store and writes `report.json` for the console.
- No external dependencies (stdlib only) to keep `Runs from the README` reliable.
- Sleeping-cell detection is deliberately conservative (long contiguous zero-traffic-while-available window + day-1 baseline) to avoid false positives; it is not a general ML anomaly detector.
- Did not build auth (explicitly not required).

## Files

- `run.py` — CLI entry point
- `pipeline.py` — streaming ingest + worker-pool parsing + R1 dedup
- `detect.py` — R4/R5/R6 incidents + sleeping-cell detection
- `metrics.py` — R3 traffic + R7 PRB
- `serve.py` — tiny stdlib web server
- `static/index.html` — console UI
- `report.json` / `report_cr.json` — generated outputs
- `benchmark.json` — benchmark output
