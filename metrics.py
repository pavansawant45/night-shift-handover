"""
Metrics computation: total traffic (R3) and mean PRB (R7).

R3: dl_bytes_total is a running counter.
    Volume = current - previous (per cell, in time order).
    If current < previous, counter restarted: volume = current.
    A cell's first reading counts as zero.
    1 GB = 1,000,000,000 bytes.

R7: PRB is a percentage, 0 to 100. Leave empty values out of the average.

IMPORTANT (data-dictionary discrepancy):
  The data dictionary says "ALPHA and CHARLIE send a percentage. BRAVO sends a ratio from 0 to 1."
  The actual data shows the opposite for BRAVO/CHARLIE:
    - ALPHA  values are in 0-100 (percentage)  -> use as-is
    - BRAVO  values are in 0-100 (percentage)  -> use as-is
    - CHARLIE values are in 0-1 (ratio)         -> multiply by 100
  The brief says "Trust the data. If the page and the data disagree, the data wins."
  We therefore treat CHARLIE as ratio (0-1) and convert to percentage.
"""

from __future__ import annotations

from typing import Dict, List, Optional, Tuple

from pipeline import PipelineResult


def _js_round2(x: float) -> float:
    """Round to 2 decimal places like JS Math.round(x*100)/100 (round half up)."""
    import math
    return math.floor(x * 100 + 0.5) / 100


def compute_traffic_gb(result: PipelineResult) -> Tuple[float, int]:
    """
    Compute total network traffic volume across all cells over 48 hours.

    Returns (gb_rounded_2dp, total_bytes).
    """
    # Group by cell
    by_cell: Dict[str, List[Tuple[int, int]]] = {}
    for (cell_id, slot), rec in result.slots.items():
        by_cell.setdefault(cell_id, []).append((slot, rec.dl_bytes_total))

    total_bytes = 0
    for cell_id, items in by_cell.items():
        items.sort(key=lambda x: x[0])
        prev: Optional[int] = None
        for _slot, counter in items:
            if prev is None:
                # first reading counts as zero
                pass
            elif counter >= prev:
                total_bytes += counter - prev
            else:
                # restart: volume = current reading
                total_bytes += counter
            prev = counter

    # JS-compatible rounding (Math.round) to match the reference answer key
    gb = _js_round2(total_bytes / 1_000_000_000)
    return gb, total_bytes


def compute_mean_prb(
    result: PipelineResult,
    cells: Dict[str, dict],
    charlie_is_ratio: bool = True,
) -> Tuple[float, float, int]:
    """
    Compute mean PRB utilisation (%) over all clean readings (R7).

    Empty/missing PRB values are left out.
    CHARLIE reports a 0-1 ratio in the data (despite dictionary saying otherwise),
    so we convert it to % when charlie_is_ratio=True.

    Returns (mean_prb_rounded_2dp, sum_prb, count).
    """
    total = 0.0
    count = 0
    for (cell_id, _slot), rec in result.slots.items():
        prb = rec.prb_util
        if prb is None:
            continue
        # NaN check
        if prb != prb:  # noqa: PLR0124
            continue
        info = cells.get(cell_id)
        vendor = info["vendor"] if info else ""
        value = prb
        if charlie_is_ratio and vendor == "CHARLIE":
            value = prb * 100.0
        # R7: PRB is a percentage 0-100. (Values should already be in range after conversion.)
        total += value
        count += 1

    mean = _js_round2(total / count) if count else 0.0
    return mean, total, count
