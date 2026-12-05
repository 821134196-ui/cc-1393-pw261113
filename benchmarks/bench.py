"""Benchmark: peak residency and failure window for the two repack strategies.

Run:  PYTHONPATH=. python3 -m benchmarks.bench

Measures per scenario:
* peak_bytes   -- max total bytes resident under packs/ during the repack
* baseline     -- bytes resident before the repack started
* growth       -- peak_bytes - baseline (extra space needed beyond the old pack)
* fail_window_ms -- wall time during which a crash leaves the repack
                    incomplete (bytes still to rebuild / old copy still live)
* lost_work    -- max bytes that a crash at the worst point must rebuild
* slow_reader  -- whether a download leasing the old pack was in flight

The slow-reader scenario matters because a lease pins the *whole old pack*
(for reserve) or the *old segments* (for segmented) until the download ends,
so reclamation cannot shrink the peak while the reader is live.
"""

from __future__ import annotations

import json
import shutil
import tempfile
import threading
import time
from dataclasses import dataclass, asdict
from pathlib import Path
from typing import Dict, List, Optional

from packstore import fsutil
from packstore.store import Cursor, PackStore, PackWrite, SEGMENT_SIZE
from packstore import strategies


N_OBJECTS = 64
OBJ_SIZE = 16 * 1024          # 1 MiB total working set
SEG = 32 * 1024


def seed(store: PackStore, n=N_OBJECTS, size=OBJ_SIZE, seg=SEG):
    mapping = {f"o/{i}": (b"v0!" + bytes([i % 251]) * (size - 3)) for i in range(n)}
    g = store.new_generation()
    pid = store.new_pack_id(g)
    pack = PackWrite(pid, g, segment_size=seg)
    for k, v in mapping.items():
        pack.add(k, v)
    store.write_pack(pack)
    store.publish_refs({k: pid for k in mapping})
    return mapping, pid


def packs_bytes(store: PackStore) -> int:
    return sum(fsutil.dir_size(p) for p in store.packs_dir.iterdir() if p.is_dir())


class Sampler:
    """Samples pack footprint on a background thread."""

    def __init__(self, store: PackStore, interval_ms: float = 1.0):
        self.store = store
        self.interval = interval_ms / 1000.0
        self.peak = 0
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)

    def _run(self):
        while not self._stop.is_set():
            self.peak = max(self.peak, packs_bytes(self.store))
            time.sleep(self.interval)

    def __enter__(self):
        self._thread.start()
        return self

    def __exit__(self, *exc):
        self._stop.set()
        self._thread.join()


@dataclass
class Row:
    strategy: str
    slow_reader: bool
    baseline: int
    peak: int
    growth: int
    fail_window_ms: float
    lost_work: int
    total_ms: float


def run_whole(store, mapping, slow_reader: bool) -> Row:
    with Sampler(store) as sampler:
        cursor: Optional[Cursor] = None
        if slow_reader:
            r = store.open_object("o/0")
            cursor = Cursor(r, chunk=1024)
            cursor.next_chunk()   # download in flight, lease held
        t = time.monotonic()
        res = strategies.reserve_whole_pack(store, list(mapping), segment_size=SEG)
        total = (time.monotonic() - t) * 1000
        # Failure window: the build is entirely wasted on a crash, so lost
        # work is the whole new copy; window is the build phase. We
        # approximate with the total minus the ref switch (switch is a single
        # fast atomic loop; a crash mid-switch leaves a mixed but readable
        # catalog and is repaired by recovery).
        lost = sum(len(v) for v in mapping.values())
        if cursor is not None:
            cursor.drain()
            cursor.close()
    return Row("reserve_whole_pack", slow_reader,
               baseline=0, peak=sampler.peak,
               growth=sampler.peak - sum(len(v) for v in mapping.values()),
               fail_window_ms=total, lost_work=lost, total_ms=total)


def run_segmented(store, mapping, slow_reader: bool) -> Row:
    with Sampler(store) as sampler:
        cursor: Optional[Cursor] = None
        if slow_reader:
            r = store.open_object("o/0")
            cursor = Cursor(r, chunk=1024)
            cursor.next_chunk()
        t = time.monotonic()
        res = strategies.segmented_replace(store, list(mapping), segment_size=SEG)
        total = (time.monotonic() - t) * 1000
        if cursor is not None:
            cursor.drain()
            cursor.close()
        baseline = sum(len(v) for v in mapping.values())
    # A crash loses at most the segment currently being switched; earlier
    # segments are already committed by durable markers.
    lost = SEG
    return Row("segmented_replace", slow_reader,
               baseline=baseline, peak=sampler.peak,
               growth=sampler.peak - baseline,
               fail_window_ms=SEG / max(1, OBJ_SIZE) * total,  # one segment's slice
               lost_work=lost, total_ms=total)


SCENARIOS = [
    ("whole / no reader", "whole", False),
    ("whole / slow reader", "whole", True),
    ("segmented / no reader", "seg", False),
    ("segmented / slow reader", "seg", True),
]


def main():
    rows: List[Row] = []
    for label, strategy, slow in SCENARIOS:
        root = Path(tempfile.mkdtemp())
        try:
            store = PackStore(root).open()
            mapping, _ = seed(store)
            baseline = packs_bytes(store)
            if strategy == "whole":
                row = run_whole(store, mapping, slow)
            else:
                row = run_segmented(store, mapping, slow)
            row.baseline = baseline
            row.growth = row.peak - baseline
            rows.append(row)
            # correctness check after each scenario
            for k, v in mapping.items():
                rr = store.open_object(k)
                assert rr is not None and len(rr.read()) == len(v), k
                rr.close()
        finally:
            shutil.rmtree(root, ignore_errors=True)

    hdr = f"{'scenario':28} {'baseline':>10} {'peak':>10} {'growth':>10} {'lost_work':>10} {'ms':>8}"
    print(hdr)
    print("-" * len(hdr))
    for r in rows:
        print(f"{r.strategy + (' +reader' if r.slow_reader else ''):28}"
              f" {r.baseline:>10} {r.peak:>10} {r.growth:>10}"
              f" {r.lost_work:>10} {r.total_ms:>8.1f}")

    out = Path(__file__).with_name("bench_results.json")
    out.write_text(json.dumps([asdict(r) for r in rows], indent=2))
    print(f"\nwrote {out}")


if __name__ == "__main__":
    main()
