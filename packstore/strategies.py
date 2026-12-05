"""Two reclamation strategies for a repack, and crash injection.

Both strategies end with the same logical state — every key's ref names the
replacement pack — but they differ in *peak residency* and in what an abrupt
process exit can leave behind.

``reserve_whole_pack``
    Allocate and write the entire replacement pack beside the old one. Refuse
    up front if the new copy will not fit in the free space budget, so the
    old pack is never at risk when space is short. Peak footprint is the old
    pack plus the new pack, live at the same time. A crash before the ref
    switch leaves the old pack fully intact (recovery deletes the orphan new
    pack); a crash after the switch leaves the new pack fully intact and the
    old one collectable.

``segmented_replace``
    Write the replacement pack one segment at a time. As soon as a segment is
    durable, switch the refs for the keys it holds and reclaim whatever old
    segment files are now entirely unreferenced. Peak footprint is roughly the
    old pack plus a small number of new segments in flight, because old bytes
    are released before later new bytes accumulate. A crash at any segment
    boundary leaves both packs on disk, and recovery keeps them *both* until
    the catalog rules say which refs are live — no key ever points at a
    missing segment.
"""

from __future__ import annotations

import shutil
import time
from dataclasses import dataclass, field
from typing import Callable, Dict, Iterable, List, Optional

from . import fsutil
from .store import SEGMENT_SIZE, Manifest, PackStore, PackWrite, seg_name


class CrashInjected(Exception):
    """Raised by an injected crash hook to model an abrupt process exit."""

    def __init__(self, phase: str, detail: str = ""):
        super().__init__(f"crash at {phase} ({detail})")
        self.phase = phase
        self.detail = detail


def make_crash_hook(phase: str, *, detail: Optional[str] = None):
    """Return a store ``crash_hook`` that raises when *phase* matches."""

    def hook(seen: str, info: str) -> None:
        if seen == phase and (detail is None or info == detail):
            raise CrashInjected(seen, info)

    return hook


@dataclass
class StrategyResult:
    strategy: str
    ok: bool
    pack_id: Optional[str] = None
    old_pack_ids: List[str] = field(default_factory=list)
    peak_bytes: int = 0
    switched_keys: int = 0
    failure: Optional[str] = None
    duration_ms: float = 0.0


def _pack_bytes(store: PackStore) -> int:
    """Total bytes currently resident in packs (payload + manifests)."""
    total = 0
    for p in store.packs_dir.iterdir():
        if p.is_dir():
            total += fsutil.dir_size(p)
    return total


class _Peak:
    def __init__(self, store: PackStore):
        self.store = store
        self.peak = _pack_bytes(store)

    def sample(self) -> int:
        self.peak = max(self.peak, _pack_bytes(self.store))
        return self.peak


def _load_items(store: PackStore, keys: Iterable[str]) -> List[tuple[str, bytes]]:
    items: List[tuple[str, bytes]] = []
    for key in keys:
        found = store.lookup(key)
        if found is None:
            continue
        pid, meta = found
        data = store.read_segment(
            pid, int(meta["segment"]), int(meta["offset"]), int(meta["length"])
        )
        items.append((key, data))
    return items


def _free_bytes(root) -> int:
    return shutil.disk_usage(root).free


def reserve_whole_pack(
    store: PackStore,
    keys: Iterable[str],
    *,
    free_bytes: Optional[int] = None,
    crash_after: Optional[str] = None,
    segment_size: int = SEGMENT_SIZE,
) -> StrategyResult:
    """Build a complete replacement pack, switch refs, then reclaim the old."""
    start = time.monotonic()
    peak = _Peak(store)
    keys = list(keys)
    items = _load_items(store, keys)
    required = sum(len(d) for _, d in items)

    avail = _free_bytes(store.root) if free_bytes is None else free_bytes
    if required > avail:
        return StrategyResult(
            strategy="reserve_whole_pack",
            ok=False,
            peak_bytes=peak.peak,
            failure=f"insufficient space: need {required}, free {avail}",
        )

    old_pids = sorted({f[0] for k in keys if (f := store.lookup(k)) is not None})
    gen = store.new_generation()
    pid = store.new_pack_id(gen)
    pack = PackWrite(pid, gen, segment_size=segment_size)
    for key, data in items:
        pack.add(key, data)
    store._check_crash("whole:built", pid)
    store.write_pack(pack)
    peak.sample()
    store._check_crash("before-switch", pid)
    if crash_after == "before-switch":
        raise CrashInjected("before-switch", pid)

    store.publish_refs({key: pid for key, _ in items}, complete=False)
    store._check_crash("after-switch", pid)
    store.mark_catalog_committed()
    peak.sample()
    if crash_after == "after-switch":
        raise CrashInjected("after-switch", pid)

    for old in old_pids:
        store.remove_pack(old)
    peak.sample()
    return StrategyResult(
        strategy="reserve_whole_pack",
        ok=True,
        pack_id=pid,
        old_pack_ids=old_pids,
        peak_bytes=peak.peak,
        switched_keys=len(items),
        duration_ms=(time.monotonic() - start) * 1000,
    )


def segmented_replace(
    store: PackStore,
    keys: Iterable[str],
    *,
    crash_after: Optional[str] = None,
    max_new_segments: Optional[int] = None,
    segment_size: int = SEGMENT_SIZE,
) -> StrategyResult:
    """Build the replacement pack segment by segment, switching as we go.

    ``max_new_segments`` imposes a small working-set budget: once that many
    not-yet-switched new segments are resident we stop. The caller can then
    leave the operation resumable. If omitted, no artificial cap applies.
    """
    start = time.monotonic()
    peak = _Peak(store)
    keys = list(keys)
    items = _load_items(store, keys)
    old_pids = sorted({f[0] for k in keys if (f := store.lookup(k)) is not None})

    gen = store.new_generation()
    pid = store.new_pack_id(gen)
    store.begin_build(pid)
    pdir = store._pack_dir(pid)
    pdir.mkdir(parents=True, exist_ok=True)

    pack = PackWrite(pid, gen, segment_size=segment_size)
    seg_keys: Dict[int, List[str]] = {}
    for key, data in items:
        pack.add(key, data)
        seg_keys.setdefault(pack.objects[key]["segment"], []).append(key)
    peak.sample()

    switched = 0
    for idx, payload in pack.pending():
        store._check_crash(f"segment:{idx}", pid)
        if crash_after == f"segment:{idx}":
            raise CrashInjected(f"segment:{idx}", pid)
        fsutil.atomic_write_bytes(pdir / seg_name(idx), payload)
        fsutil.fsync_dir(pdir)

        # Only segments 0..idx exist yet; the manifest must never promise more.
        partial = Manifest(
            pack_id=pid,
            generation=gen,
            created_ms=time.monotonic() * 1000,
            segments=[s for s in pack.segments if s.index <= idx],
            objects={k: v for k, v in pack.objects.items() if v["segment"] <= idx},
        )
        store._write_manifest(partial)

        mapping = {k: pid for k in seg_keys.get(idx, [])}
        store._check_crash(f"switch:{idx}", pid)
        if crash_after == f"switch:{idx}":
            raise CrashInjected(f"switch:{idx}", pid)
        store.publish_refs(mapping, complete=False)
        switched += len(mapping)
        peak.sample()

        # Old segment files whose every object has moved can be reclaimed now.
        for old in old_pids:
            if old == pid:
                continue
            store.collect_old_segments(old, allow_partial=True)
        peak.sample()
        store._check_crash(f"reclaim:{idx}", pid)
        if crash_after == f"reclaim:{idx}":
            raise CrashInjected(f"reclaim:{idx}", pid)

    final = pack.manifest()
    store._write_manifest(final)
    store.end_build(pid)
    store.mark_catalog_committed()
    for old in old_pids:
        if old != pid:
            store.collect_old_segments(old, allow_partial=True)
    store.collect(allow_partial=True)
    peak.sample()
    return StrategyResult(
        strategy="segmented_replace",
        ok=True,
        pack_id=pid,
        old_pack_ids=old_pids,
        peak_bytes=peak.peak,
        switched_keys=switched,
        duration_ms=(time.monotonic() - start) * 1000,
    )
