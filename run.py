#!/usr/bin/env python3
"""
Night Shift Handover - main entry point.

Usage examples:
  python3 run.py                                      # base answers (A1-A5)
  python3 run.py --kpi kpi_5min.csv kpi_late.csv --min-run 3  # after change request (A6-A7)
  python3 run.py --benchmark                          # measure rows/sec with 1 and 4 workers
  python3 run.py --serve                              # run pipeline + start console at http://localhost:8000

The pipeline streams the CSV row-by-row and uses multiple worker processes for parsing.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from typing import List

from pipeline import ingest, count_rows
from detect import load_cells, load_maintenance, detect_incidents, detect_sleeping_cells
from metrics import compute_traffic_gb, compute_mean_prb


def build_report(kpi_paths: List[str], cells_path: str, maint_path: str, workers: int, min_run: int) -> dict:
    cells = load_cells(cells_path)
    maint = load_maintenance(maint_path)

    result, elapsed = ingest(kpi_paths, workers=workers)

    gb, total_bytes = compute_traffic_gb(result)
    mean_prb, prb_sum, prb_count = compute_mean_prb(result, cells, charlie_is_ratio=True)
    incidents = detect_incidents(result, cells, maint, min_run=min_run)
    sleepers = detect_sleeping_cells(result, cells)

    unplanned = [i for i in incidents if not i.planned]
    planned = [i for i in incidents if i.planned]

    # Build per-cell summary for the map
    # We need per-cell, per-slot status for the heatmap: available/down/missing/decommissioned.
    # But we must not dump the whole slot store into JSON (it's large). Instead we build a compact
    # per-cell timeline: for each cell, list of [slot, status_code, prb_or_null, vol_mb].
    # status: 0=ok, 1=down(avail_sec==0), 2=missing. decommissioned handled on client via cells.csv info.
    # Actually for the console we can be smarter: provide aggregated hourly buckets per cell.
    # But the brief says "a map of all cells over time" - hourly is a good granularity.

    # Per-cell hourly aggregation (48 hours => 48 buckets)
    # For each hour h (0..47), slot range [h*12, (h+1)*12)
    by_cell_slots = {}
    for (cell_id, slot), rec in result.slots.items():
        by_cell_slots.setdefault(cell_id, {})[slot] = rec

    # Also compute per-slot volume for the map
    from detect import compute_cell_traffic
    volumes = compute_cell_traffic(result, list(by_cell_slots.keys()))

    cell_timelines = []
    for cell_id, info in sorted(cells.items()):
        slot_map = by_cell_slots.get(cell_id, {})
        vol_map = volumes.get(cell_id, {})
        hours = []
        for h in range(48):
            s0 = h * 12
            s1 = s0 + 12
            total_vol = 0
            prb_sum_h = 0.0
            prb_n = 0
            down_slots = 0
            missing_slots = 0
            avail_slots = 0
            for s in range(s0, s1):
                rec = slot_map.get(s)
                if rec is None:
                    missing_slots += 1
                    continue
                v = vol_map.get(s, 0)
                total_vol += v
                if rec.avail_sec == 0:
                    down_slots += 1
                else:
                    avail_slots += 1
                prb = rec.prb_util
                if prb == prb:  # not NaN
                    vendor = info.get("vendor", "")
                    val = prb * 100.0 if vendor == "CHARLIE" else prb
                    prb_sum_h += val
                    prb_n += 1
            # status for the hour: down if any down slots dominate badly? Or just report counts.
            # Use a simple status: "down" if down_slots >= 2, "degraded" if down_slots==1 or missing>0, "ok" else, "silent" if all missing
            if missing_slots == 12:
                status = "silent"
            elif down_slots >= 2:
                status = "down"
            elif down_slots == 1 or missing_slots > 0:
                status = "degraded"
            else:
                status = "ok"
            hours.append({
                "h": h,
                "vol_mb": round(total_vol / 1_000_000, 3),
                "prb": round(prb_sum_h / prb_n, 2) if prb_n else None,
                "down": down_slots,
                "missing": missing_slots,
                "status": status,
            })
        cell_timelines.append({
            "cell_id": cell_id,
            "site_id": info.get("site_id", ""),
            "cluster": info.get("cluster", ""),
            "vendor": info.get("vendor", ""),
            "band_mhz": info.get("band_mhz", ""),
            "status_meta": info.get("status", ""),
            "decommissioned_at": info.get("decommissioned_at", ""),
            "hours": hours,
        })

    # Traffic per hour (network-wide) for a simple chart
    network_hourly = []
    for h in range(48):
        total_vol = 0
        for ct in cell_timelines:
            total_vol += ct["hours"][h]["vol_mb"]
        network_hourly.append({"h": h, "vol_gb": round(total_vol / 1000, 4)})

    report = {
        "handover_ref": "NOC-5332",  # per-candidate canary (roll 232151)
        "meta": {
            "roll": "232151",
            "name": "Pavan Pravin Sawant",
            "generated_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "kpi_files": [os.path.basename(p) for p in kpi_paths],
            "workers": workers,
            "min_run": min_run,
            "elapsed_seconds": round(elapsed, 3),
            "rows_read": result.rows_read,
            "rows_parsed": result.rows_parsed,
            "clean_rows": result.clean_rows,
            "rows_per_second": round(result.rows_read / elapsed, 1) if elapsed > 0 else None,
        },
        "answers": {
            "A1_clean_readings": result.clean_rows,
            "A2_total_traffic_gb": gb,
            "A2_total_bytes": total_bytes,
            "A3_unplanned_incidents": len(unplanned),
            "A4_mean_prb_pct": mean_prb,
            "A4_prb_sum": round(prb_sum, 4),
            "A4_prb_count": prb_count,
            "A5_sleeping_cells": [s.cell_id for s in sleepers],
        },
        "incidents": {
            "total": len(incidents),
            "planned": len(planned),
            "unplanned": len(unplanned),
            "items": [i.to_dict() for i in incidents],
        },
        "sleeping_cells": [s.to_dict() for s in sleepers],
        "network_hourly": network_hourly,
        "cells": cell_timelines,
        "maintenance_windows": [
            {
                "ticket": w.ticket, "site_id": w.site_id, "activity": w.activity,
                "start_slot": w.start_slot, "end_slot": w.end_slot,
                "start_ts": slot_to_iso(w.start_slot), "end_ts": slot_to_iso(w.end_slot),
                "start_ist": slot_to_ist_str(w.start_slot), "end_ist": slot_to_ist_str(w.end_slot),
            } for w in maint
        ],
    }

    # Add A6/A7 labels when this looks like a CR run
    if min_run != 2 or len(kpi_paths) > 1:
        report["answers"]["A6_total_traffic_gb_after_change"] = gb
        report["answers"]["A7_unplanned_incidents_after_change"] = len(unplanned)

    return report


def slot_to_iso(slot: int) -> str:
    from pipeline import T0_UTC, SLOT_SECONDS
    from datetime import timedelta
    dt = T0_UTC + timedelta(seconds=slot * SLOT_SECONDS)
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def slot_to_ist_str(slot: int) -> str:
    from pipeline import T0_UTC, SLOT_SECONDS, IST
    from datetime import timedelta
    dt = T0_UTC + timedelta(seconds=slot * SLOT_SECONDS)
    return dt.astimezone(IST).strftime("%Y-%m-%d %H:%M")


def print_summary(report: dict) -> None:
    m = report["meta"]
    a = report["answers"]
    inc = report["incidents"]
    print("=" * 60)
    print("NIGHT SHIFT HANDOVER - PIPELINE REPORT")
    print("=" * 60)
    print(f"Roll:        {m['roll']}  {m['name']}")
    print(f"KPI files:   {', '.join(m['kpi_files'])}")
    print(f"Workers:     {m['workers']}")
    print(f"Min run:     {m['min_run']} (incident rule: >= {m['min_run']} consecutive down intervals)")
    print(f"Rows read:   {m['rows_read']}")
    print(f"Clean rows:  {m['clean_rows']}  (A1)")
    print(f"Elapsed:     {m['elapsed_seconds']}s  ({m['rows_per_second']} rows/sec)")
    print()
    print(f"A1  Clean readings:                  {a['A1_clean_readings']}")
    print(f"A2  Total traffic (GB):              {a['A2_total_traffic_gb']:.2f}")
    print(f"A3  Unplanned incidents:             {a['A3_unplanned_incidents']}")
    print(f"A4  Mean PRB (%):                    {a['A4_mean_prb_pct']:.2f}")
    print(f"A5  Sleeping cells:                  {', '.join(a['A5_sleeping_cells'])}")
    if "A6_total_traffic_gb_after_change" in a:
        print(f"A6  Total traffic after CR (GB):     {a['A6_total_traffic_gb_after_change']:.2f}")
        print(f"A7  Unplanned incidents after CR:    {a['A7_unplanned_incidents_after_change']}")
    print()
    print(f"Incidents total: {inc['total']}  (planned={inc['planned']}, unplanned={inc['unplanned']})")
    print()
    print("Unplanned incidents:")
    for item in inc["items"]:
        if item["planned"]:
            continue
        print(f"  - {item['site_id']} ({item['cluster']})  {item['start_ts']} -> {item['end_ts']}  "
              f"{item['duration_minutes']} min  cells={','.join(item['cells_affected'])}")
    print()
    print("Planned incidents:")
    for item in inc["items"]:
        if not item["planned"]:
            continue
        print(f"  - {item['site_id']} ({item['cluster']})  {item['start_ts']} -> {item['end_ts']}  "
              f"{item['duration_minutes']} min  ticket={item['ticket']}  cells={','.join(item['cells_affected'])}")
    print()
    print("Sleeping cell suspects:")
    for s in report["sleeping_cells"]:
        print(f"  - {s['cell_id']} ({s['site_id']}, {s['cluster']}, {s['vendor']})")
        print(f"    {s['start_ist']} IST -> {s['end_ist']} IST ({s['duration_minutes']} min)")
        print(f"    {s['evidence']}")


def benchmark(kpi_paths: List[str], cells_path: str, maint_path: str) -> dict:
    """Measure rows/sec with 1 and 4 workers (as required by README)."""
    results = {}
    for workers in (1, 4):
        # Run 3 times and take the best (warm filesystem cache after first)
        times = []
        rows = 0
        for _ in range(3):
            res, elapsed = ingest(kpi_paths, workers=workers)
            times.append(elapsed)
            rows = res.rows_read
        best = min(times)
        results[str(workers)] = {
            "workers": workers,
            "rows_read": rows,
            "runs_seconds": [round(t, 3) for t in times],
            "best_seconds": round(best, 3),
            "rows_per_second": round(rows / best, 1),
        }
        print(f"Workers={workers}: rows={rows} best={best:.3f}s  => {rows/best:,.1f} rows/sec  (runs: {[round(t,3) for t in times]})")
    return results


def main() -> None:
    ap = argparse.ArgumentParser(description="Night Shift Handover pipeline")
    ap.add_argument("--kpi", nargs="+", default=["kpi_5min.csv"], help="KPI CSV file(s) in feed order. Pass multiple to merge (e.g. base + late).")
    ap.add_argument("--cells", default="cells.csv")
    ap.add_argument("--maint", default="maintenance.csv")
    ap.add_argument("--workers", type=int, default=4)
    ap.add_argument("--min-run", type=int, default=2, help="Minimum consecutive down intervals to count as incident (R5). Default 2. Change request may change this.")
    ap.add_argument("--out", default="report.json", help="Output JSON report path")
    ap.add_argument("--benchmark", action="store_true", help="Run rows/sec benchmark for 1 and 4 workers")
    ap.add_argument("--serve", action="store_true", help="Start console web server after building report")
    ap.add_argument("--port", type=int, default=8000)
    args = ap.parse_args()

    if args.benchmark:
        print("Benchmarking (rows/sec)...")
        bench = benchmark(args.kpi, args.cells, args.maint)
        with open("benchmark.json", "w", encoding="utf-8") as f:
            json.dump(bench, f, indent=2)
        print("Wrote benchmark.json")
        print()

    report = build_report(args.kpi, args.cells, args.maint, args.workers, args.min_run)
    print_summary(report)

    with open(args.out, "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2)
    print(f"\nWrote {args.out}")

    # Also write the benchmark into the report if we ran it
    if args.benchmark:
        report["benchmark"] = bench
        with open(args.out, "w", encoding="utf-8") as f:
            json.dump(report, f, indent=2)

    if args.serve:
        from serve import serve
        serve(report_path=args.out, port=args.port)


if __name__ == "__main__":
    main()
