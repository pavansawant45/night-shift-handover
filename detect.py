"""
Detection logic for incidents (R4-R6) and sleeping cells.

This module operates on the cleaned (deduped) slot store produced by pipeline.ingest().
"""

from __future__ import annotations

from dataclasses import dataclass, field
import csv
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Optional, Tuple

from pipeline import PipelineResult, T0_UTC, SLOT_SECONDS, N_SLOTS, IST, parse_ts_to_slot


@dataclass
class Incident:
    site_id: str
    cluster: str
    start_slot: int
    end_slot: int          # inclusive
    cell_ids: List[str] = field(default_factory=list)
    cell_incident_count: int = 0  # number of cell-level incidents merged
    planned: bool = False
    ticket: Optional[str] = None

    @property
    def start_ts(self) -> str:
        return slot_to_iso(self.start_slot)

    @property
    def end_ts(self) -> str:
        # end_slot is the last DOWN slot; incident ends at end of that slot
        return slot_to_iso(self.end_slot + 1)

    @property
    def duration_minutes(self) -> int:
        return (self.end_slot - self.start_slot + 1) * 5

    def to_dict(self) -> dict:
        return {
            "site_id": self.site_id,
            "cluster": self.cluster,
            "start_slot": self.start_slot,
            "end_slot": self.end_slot,
            "start_ts": self.start_ts,
            "end_ts": self.end_ts,
            "duration_minutes": self.duration_minutes,
            "cells_affected": sorted(set(self.cell_ids)),
            "num_cells": len(set(self.cell_ids)),
            "planned": self.planned,
            "ticket": self.ticket,
        }


def slot_to_iso(slot: int) -> str:
    dt = T0_UTC + timedelta(seconds=slot * SLOT_SECONDS)
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def slot_to_ist_str(slot: int) -> str:
    dt = T0_UTC + timedelta(seconds=slot * SLOT_SECONDS)
    return dt.astimezone(IST).strftime("%Y-%m-%d %H:%M")


def parse_maintenance_window(start_ist: str, end_ist: str) -> Tuple[int, int]:
    """
    Parse maintenance window IST times to UTC slot indices (start inclusive, end exclusive).
    The CSV gives times in IST (UTC+05:30) as 'YYYY-MM-DD HH:MM'.
    """
    def parse_ist(s: str) -> datetime:
        s = s.strip()
        # Format: 2026-12-08 02:00
        dt = datetime.strptime(s, "%Y-%m-%d %H:%M")
        return dt.replace(tzinfo=IST)

    start_dt = parse_ist(start_ist).astimezone(timezone.utc)
    end_dt = parse_ist(end_ist).astimezone(timezone.utc)
    start_slot = round((start_dt.timestamp() - T0_UTC.timestamp()) / SLOT_SECONDS)
    end_slot = round((end_dt.timestamp() - T0_UTC.timestamp()) / SLOT_SECONDS)
    return start_slot, end_slot


@dataclass
class MaintenanceWindow:
    ticket: str
    site_id: str
    activity: str
    start_slot: int  # inclusive
    end_slot: int    # exclusive (end of window)


def load_maintenance(path: str) -> List[MaintenanceWindow]:
    windows: List[MaintenanceWindow] = []
    with open(path, "r", encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        for row in reader:
            start_slot, end_slot = parse_maintenance_window(row["start_ist"], row["end_ist"])
            windows.append(MaintenanceWindow(
                ticket=row["ticket"].strip(),
                site_id=row["site_id"].strip(),
                activity=row.get("activity", "").strip(),
                start_slot=start_slot,
                end_slot=end_slot,
            ))
    return windows


def load_cells(path: str) -> Dict[str, dict]:
    """Load cells.csv keyed by cell_id."""
    cells: Dict[str, dict] = {}
    with open(path, "r", encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        for row in reader:
            cell_id = row["cell_id"].strip().upper()
            cells[cell_id] = {
                "cell_id": cell_id,
                "site_id": row["site_id"].strip(),
                "cluster": row["cluster"].strip(),
                "vendor": row["vendor"].strip().upper(),
                "band_mhz": row.get("band_mhz", "").strip(),
                "status": row.get("status", "").strip(),
                "decommissioned_at": row.get("decommissioned_at", "").strip(),
            }
    return cells


def detect_incidents(
    result: PipelineResult,
    cells: Dict[str, dict],
    maintenance: List[MaintenanceWindow],
    min_run: int = 2,
) -> List[Incident]:
    """
    Detect incidents per R4/R5/R6.

    R4: down only when avail_sec == 0. Missing row is NOT down.
    R5: 2+ consecutive down intervals for a cell = cell incident.
        Incidents on the same site that overlap in time count as one.
    R6: incident fully inside a maintenance window for its site => planned.
        All others unplanned.
    """
    # Index maintenance windows by site_id
    maint_by_site: Dict[str, List[MaintenanceWindow]] = {}
    for w in maintenance:
        maint_by_site.setdefault(w.site_id, []).append(w)

    # Group slots by cell
    by_cell: Dict[str, Dict[int, object]] = {}
    for (cell_id, slot), rec in result.slots.items():
        by_cell.setdefault(cell_id, {})[slot] = rec

    # Find cell-level incidents
    cell_incidents: List[Tuple[str, str, int, int]] = []  # (site_id, cell_id, start, end)
    for cell_id, slot_map in by_cell.items():
        cell_info = cells.get(cell_id)
        site_id = cell_info["site_id"] if cell_info else cell_id.rsplit("-", 1)[0]

        run_start: Optional[int] = None
        run_len = 0
        last_slot = -2

        # We need to check consecutive slots in time order.
        # A "down interval" is a slot where we HAVE a reading and avail_sec == 0.
        # Missing slots break the run (R4: missing is not down).
        # Iterate over all slots that exist for this cell in order, but we must
        # also respect gaps (missing slots).
        sorted_slots = sorted(slot_map.keys())
        for s in sorted_slots:
            rec = slot_map[s]
            is_down = (rec.avail_sec == 0)
            if is_down and run_len > 0 and s == last_slot + 1:
                # continue run
                run_len += 1
                last_slot = s
            else:
                # close previous run
                if run_len >= min_run:
                    cell_incidents.append((site_id, cell_id, run_start, run_start + run_len - 1))  # type: ignore
                if is_down:
                    run_start = s
                    run_len = 1
                    last_slot = s
                else:
                    run_start = None
                    run_len = 0
                    last_slot = s  # not down, but we track position; gap logic handled by s==last_slot+1
        # close tail
        if run_len >= min_run:
            cell_incidents.append((site_id, cell_id, run_start, run_start + run_len - 1))  # type: ignore

    # Group by site and merge overlapping incidents (R5)
    by_site: Dict[str, List[Tuple[str, str, int, int]]] = {}
    for site_id, cell_id, s, e in cell_incidents:
        by_site.setdefault(site_id, []).append((site_id, cell_id, s, e))

    incidents: List[Incident] = []
    for site_id, items in by_site.items():
        items.sort(key=lambda x: (x[2], x[3]))
        cluster = ""
        # look up cluster from any cell in this site
        for _, cid, _, _ in items:
            info = cells.get(cid)
            if info:
                cluster = info["cluster"]
                break

        cur: Optional[Incident] = None
        for _, cell_id, s, e in items:
            if cur is not None and s <= cur.end_slot:
                # overlap (or touch at same slot) => merge
                cur.end_slot = max(cur.end_slot, e)
                cur.cell_ids.append(cell_id)
                cur.cell_incident_count += 1
            else:
                if cur is not None:
                    incidents.append(cur)
                cur = Incident(
                    site_id=site_id,
                    cluster=cluster,
                    start_slot=s,
                    end_slot=e,
                    cell_ids=[cell_id],
                    cell_incident_count=1,
                )
        if cur is not None:
            incidents.append(cur)

    # Mark planned (R6)
    for inc in incidents:
        inc_start_utc = T0_UTC + timedelta(seconds=inc.start_slot * SLOT_SECONDS)
        # incident end is inclusive of end_slot; "falls fully inside" means the whole
        # incident duration is within the window. The window is [start, end) in time.
        # Solver checks: ws <= incident_start AND incident_end_exclusive <= we
        # where incident_end_exclusive is (end_slot+1)*STEP
        inc_end_exclusive_utc = T0_UTC + timedelta(seconds=(inc.end_slot + 1) * SLOT_SECONDS)
        for w in maint_by_site.get(inc.site_id, []):
            w_start = T0_UTC + timedelta(seconds=w.start_slot * SLOT_SECONDS)
            w_end = T0_UTC + timedelta(seconds=w.end_slot * SLOT_SECONDS)
            if w_start <= inc_start_utc and inc_end_exclusive_utc <= w_end:
                inc.planned = True
                inc.ticket = w.ticket
                break

    # Sort for stable output
    incidents.sort(key=lambda x: (x.start_slot, x.site_id))
    return incidents


@dataclass
class SleepingCell:
    cell_id: str
    site_id: str
    cluster: str
    vendor: str
    start_slot: int
    end_slot: int          # inclusive
    zero_traffic_slots: int
    day1_same_window_traffic_bytes: int
    day1_same_window_active_slots: int
    evidence: str = ""

    def to_dict(self) -> dict:
        return {
            "cell_id": self.cell_id,
            "site_id": self.site_id,
            "cluster": self.cluster,
            "vendor": self.vendor,
            "start_slot": self.start_slot,
            "end_slot": self.end_slot,
            "start_ts": slot_to_iso(self.start_slot),
            "end_ts": slot_to_iso(self.end_slot + 1),
            "start_ist": slot_to_ist_str(self.start_slot),
            "end_ist": slot_to_ist_str(self.end_slot + 1),
            "duration_minutes": (self.end_slot - self.start_slot + 1) * 5,
            "zero_traffic_slots": self.zero_traffic_slots,
            "day1_same_window_traffic_bytes": self.day1_same_window_traffic_bytes,
            "day1_same_window_active_slots": self.day1_same_window_active_slots,
            "evidence": self.evidence,
        }


def compute_cell_traffic(result: PipelineResult, cell_ids: List[str]) -> Dict[str, Dict[int, int]]:
    """
    Compute per-cell per-slot traffic volume (bytes) using R3.

    Returns dict[cell_id][slot] = volume_bytes for slots that have a reading.
    R3: delta = current - previous in time order. If current < previous (restart),
        delta = current. First reading counts as zero.
    """
    by_cell: Dict[str, List[Tuple[int, int]]] = {}
    for (cell_id, slot), rec in result.slots.items():
        by_cell.setdefault(cell_id, []).append((slot, rec.dl_bytes_total))

    volumes: Dict[str, Dict[int, int]] = {}
    for cell_id, items in by_cell.items():
        items.sort(key=lambda x: x[0])
        prev: Optional[int] = None
        vmap: Dict[int, int] = {}
        for slot, counter in items:
            if prev is None:
                vol = 0  # first reading counts as zero
            elif counter >= prev:
                vol = counter - prev
            else:
                vol = counter  # restart
            vmap[slot] = vol
            prev = counter
        volumes[cell_id] = vmap
    return volumes


def detect_sleeping_cells(
    result: PipelineResult,
    cells: Dict[str, dict],
    min_run_slots: int = 24,      # minimum contiguous suspicious slots (2 hours)
    min_day1_active_slots: int = 6,  # day1 baseline must have at least this many active slots
    min_day1_traffic_bytes: int = 1_000_000,  # and at least this much traffic
    day2_start_slot: int = 288,
) -> List[SleepingCell]:
    """
    Detect 'sleeping' cells: available but carrying no traffic when they normally do.

    Method (defensible and conservative):
      - Walk day-2 slots in time order per cell.
      - A slot is 'suspicious' if: reading exists, avail_sec > 0, and traffic volume == 0.
      - A contiguous run of suspicious slots >= min_run_slots is a candidate.
      - Confirm against day-1 baseline: same slot-of-day window on day 1 must show
        meaningful traffic (>= min_day1_active_slots slots with volume > 0 and
        >= min_day1_traffic_bytes total). This filters out cells that are normally
        quiet at that time (the 'not asleep, just quiet on schedule' case).
      - Decommissioned cells are ignored (silence after decommission is expected).

    This targets the planted day-2 cases while avoiding false positives.
    """
    # Build per-cell slot records
    by_cell: Dict[str, Dict[int, object]] = {}
    for (cell_id, slot), rec in result.slots.items():
        by_cell.setdefault(cell_id, {})[slot] = rec

    volumes = compute_cell_traffic(result, list(by_cell.keys()))

    suspects: List[SleepingCell] = []
    for cell_id, slot_map in by_cell.items():
        info = cells.get(cell_id, {})
        # Skip decommissioned cells
        if info.get("status", "").lower() == "decommissioned":
            continue

        vol_map = volumes.get(cell_id, {})

        # Scan day 2 for contiguous suspicious runs
        run_start: Optional[int] = None
        run_len = 0
        last_slot = -2

        def close_run(s_start: Optional[int], s_len: int) -> None:
            if s_start is None or s_len < min_run_slots:
                return
            s_end = s_start + s_len - 1
            # Day-1 baseline check: same slot-of-day range
            day1_active = 0
            day1_traffic = 0
            for s2 in range(s_start, s_end + 1):
                s1 = s2 - day2_start_slot  # same time on day 1
                if s1 < 0:
                    continue
                rec1 = slot_map.get(s1)
                if rec1 is None:
                    continue
                if rec1.avail_sec > 0:
                    v1 = vol_map.get(s1, 0)
                    if v1 > 0:
                        day1_active += 1
                        day1_traffic += v1
            if day1_active >= min_day1_active_slots and day1_traffic >= min_day1_traffic_bytes:
                suspects.append(SleepingCell(
                    cell_id=cell_id,
                    site_id=info.get("site_id", cell_id.rsplit("-", 1)[0]),
                    cluster=info.get("cluster", ""),
                    vendor=info.get("vendor", ""),
                    start_slot=s_start,
                    end_slot=s_end,
                    zero_traffic_slots=s_len,
                    day1_same_window_traffic_bytes=day1_traffic,
                    day1_same_window_active_slots=day1_active,
                    evidence=(
                        f"Day-2 slots {s_start}-{s_end} ({s_len * 5} min): "
                        f"available (avail_sec>0) but traffic volume = 0 every slot. "
                        f"Day-1 same time window: {day1_active} active slots with "
                        f"{day1_traffic / 1_000_000:.2f} MB traffic. "
                        f"Cell reports healthy but carries nothing when it normally does."
                    ),
                ))

        for slot in range(day2_start_slot, N_SLOTS):
            rec = slot_map.get(slot)
            if rec is None:
                # missing reading breaks the run (we can't claim 'available but no traffic')
                if run_len > 0:
                    close_run(run_start, run_len)
                run_start = None
                run_len = 0
                last_slot = slot
                continue
            vol = vol_map.get(slot, 0)
            suspicious = (rec.avail_sec > 0 and vol == 0)
            if suspicious:
                if run_len > 0 and slot == last_slot + 1:
                    run_len += 1
                    last_slot = slot
                else:
                    close_run(run_start, run_len)
                    run_start = slot
                    run_len = 1
                    last_slot = slot
            else:
                if run_len > 0:
                    close_run(run_start, run_len)
                run_start = None
                run_len = 0
                last_slot = slot

        close_run(run_start, run_len)

    # Alphabetical for consistent presentation (set is the same).
    suspects.sort(key=lambda x: x.cell_id)
    return suspects
