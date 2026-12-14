"""
Streaming pipeline for the Night Shift Handover assignment.

- Reads kpi_5min.csv row by row (never loads the whole file into memory).
- Parses/normalizes rows in parallel worker processes.
- Deduplicates by (cell_id, interval_slot) keeping the highest ingest_seq (R1).
- Computes total traffic (R3) and PRB average (R7) from the cleaned stream state.

The file is treated as a live feed: rows arrive in file order (ingest_seq order),
may be late (R2) or duplicated (R1). We handle both by keeping the winner per key.
"""

from __future__ import annotations

import csv
import os
import time
from dataclasses import dataclass
from datetime import datetime, timezone, timedelta
from multiprocessing import Pool
from typing import Dict, Iterable, Iterator, List, Optional, Tuple

# Feed window (from the brief)
T0_UTC = datetime(2026, 12, 7, 0, 0, 0, tzinfo=timezone.utc)
SLOT_SECONDS = 300  # 5 minutes
N_SLOTS = 576      # 48 hours
IST = timezone(timedelta(hours=5, minutes=30))

HEADER = [
    "ingest_seq", "ts", "cell_id", "dl_bytes_total",
    "prb_util", "rrc_conn", "drop_calls", "call_attempts", "avail_sec",
]


@dataclass(slots=True)
class Row:
    ingest_seq: int
    slot: int
    cell_id: str
    dl_bytes_total: int
    prb_util: Optional[float]   # None when missing/empty
    rrc_conn: int
    drop_calls: int
    call_attempts: int
    avail_sec: int


def parse_ts_to_slot(ts: str) -> int:
    """Parse a timestamp string to a 0-based 5-minute slot index from T0."""
    ts = ts.strip()
    if not ts:
        raise ValueError("empty timestamp")
    # Support ISO-8601 with Z suffix (as in the feed) and plain epoch seconds.
    if ts.endswith("Z"):
        ts = ts[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(ts)
    except ValueError:
        # Fallback: epoch seconds
        return round((float(ts) - T0_UTC.timestamp()) / SLOT_SECONDS)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return round((dt.timestamp() - T0_UTC.timestamp()) / SLOT_SECONDS)


def _parse_chunk(lines: List[str]) -> List[Tuple]:
    """
    Worker function: parse a chunk of raw CSV lines (no header).
    Returns compact tuples to minimize pickling overhead.

    Tuple layout:
      (ingest_seq, slot, cell_id, dl_bytes_total, prb_util_or_nan, rrc_conn,
       drop_calls, call_attempts, avail_sec)
    prb_util_or_nan uses float('nan') for empty/missing.
    """
    out: List[Tuple] = []
    for line in lines:
        if not line:
            continue
        # Fast split; the feed is simple CSV with no quoting.
        parts = line.rstrip("\n\r").split(",")
        if len(parts) != 9:
            # Be tolerant: try csv reader semantics for odd lines.
            try:
                parts = next(csv.reader([line]))
            except Exception:
                continue
            if len(parts) != 9:
                continue
        try:
            ingest_seq = int(parts[0])
            slot = parse_ts_to_slot(parts[1])
            cell_id = parts[2].strip().upper()  # normalize (R1 key stability)
            dl_bytes_total = int(float(parts[3]))
            prb_raw = parts[4].strip()
            prb_util = float("nan") if prb_raw == "" else float(prb_raw)
            rrc_conn = int(float(parts[5]))
            drop_calls = int(float(parts[6]))
            call_attempts = int(float(parts[7]))
            avail_sec = int(float(parts[8]))
        except Exception:
            # Skip malformed rows rather than crashing the whole pipeline.
            continue
        out.append((ingest_seq, slot, cell_id, dl_bytes_total, prb_util,
                    rrc_conn, drop_calls, call_attempts, avail_sec))
    return out


def iter_file_chunks(path: str, chunk_size: int = 20000) -> Iterator[List[str]]:
    """Yield chunks of raw CSV data lines (excluding header). Never loads whole file."""
    with open(path, "r", newline="", encoding="utf-8") as f:
        # Read header line first
        header = f.readline()
        if not header:
            return
        buf: List[str] = []
        for line in f:
            if not line.strip():
                continue
            buf.append(line)
            if len(buf) >= chunk_size:
                yield buf
                buf = []
        if buf:
            yield buf


def count_rows(path: str) -> int:
    """Count data rows (excluding header) by streaming the file."""
    n = 0
    with open(path, "r", encoding="utf-8") as f:
        f.readline()  # header
        for line in f:
            if line.strip():
                n += 1
    return n


@dataclass
class CellSlot:
    """Winning reading for one (cell_id, slot)."""
    ingest_seq: int
    dl_bytes_total: int
    prb_util: float  # NaN if missing
    rrc_conn: int
    drop_calls: int
    call_attempts: int
    avail_sec: int


class PipelineResult:
    def __init__(self) -> None:
        # (cell_id, slot) -> CellSlot  (deduped, R1)
        self.slots: Dict[Tuple[str, int], CellSlot] = {}
        self.rows_read: int = 0
        self.rows_parsed: int = 0
        self.rows_bad: int = 0

    @property
    def clean_rows(self) -> int:
        return len(self.slots)

    def merge_parsed(self, parsed: List[Tuple]) -> None:
        """Merge a batch of parsed rows into the deduped store (R1: highest ingest_seq wins)."""
        self.rows_parsed += len(parsed)
        for (ingest_seq, slot, cell_id, dl_bytes_total, prb_util,
             rrc_conn, drop_calls, call_attempts, avail_sec) in parsed:
            key = (cell_id, slot)
            existing = self.slots.get(key)
            if existing is None or ingest_seq > existing.ingest_seq:
                self.slots[key] = CellSlot(
                    ingest_seq=ingest_seq,
                    dl_bytes_total=dl_bytes_total,
                    prb_util=prb_util,
                    rrc_conn=rrc_conn,
                    drop_calls=drop_calls,
                    call_attempts=call_attempts,
                    avail_sec=avail_sec,
                )


def ingest(paths: List[str], workers: int = 4, chunk_size: int = 20000) -> Tuple[PipelineResult, float]:
    """
    Stream one or more KPI CSV files and build the deduped clean store.

    Returns (result, elapsed_seconds).
    Multiple paths are supported so the change-request late file can be merged
    by simply adding it to the list (it goes through the same R1 dedup).
    """
    t0 = time.perf_counter()
    result = PipelineResult()

    # Total rows for reporting (streamed count - cheap, but we can also count on the fly)
    # We count on the fly to avoid a second pass.

    def chunk_source() -> Iterator[List[str]]:
        for path in paths:
            for chunk in iter_file_chunks(path, chunk_size=chunk_size):
                result.rows_read += len(chunk)
                yield chunk

    if workers <= 1:
        # Single-process path (also used for the benchmark).
        for chunk in chunk_source():
            parsed = _parse_chunk(chunk)
            result.merge_parsed(parsed)
    else:
        with Pool(processes=workers) as pool:
            for parsed in pool.imap(_parse_chunk, chunk_source(), chunksize=1):
                result.merge_parsed(parsed)

    elapsed = time.perf_counter() - t0
    return result, elapsed
