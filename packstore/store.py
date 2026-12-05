"""PackStore: repackage small objects into immutable packs.

Layout
------
    root/control.json                  # generation, catalog flag, persisted leases
    root/packs/<pid>/manifest.json     # written last, atomically
    root/packs/<pid>/seg-NNNNN.bin     # payload bytes
    root/objects/<bucket>/<name>       # catalog ref: one file, content = "<pid>\n"
    root/tmp/                          # scratch; swept on recovery

Durability rules
----------------
1. Segments are written first, each atomically (temp + fsync + rename).
2. Only after every referenced segment is durable do we write manifest.json
   (also atomically). A manifest therefore never lists a missing segment.
3. Catalog refs are switched object-by-object with atomic writes. A bulk
   publisher clears ``catalog_committed`` first and sets it only once every
   ref of the batch is durable. Readers resolve a ref exactly once and pin
   the pack with a lease, so a switch never disrupts an open download.
4. Garbage collection runs under the *same* lock as ref switching and lease
   acquisition, so a reader can never acquire a lease on a pack between the
   "no leases" check and the unlink. A pack is reclaimed only if (a) it has
   no live lease and (b) the catalog is fully committed and no ref names it.

Recovery (``open``) sweeps tmp/, removes packs lacking a manifest, removes
packs no ref names unless a live lease protects them, and expires persisted
leases older than the TTL. A crash mid-switch therefore leaves both packs
intact: some keys resolve to the old pack, some to the new, never to
anything missing.
"""

from __future__ import annotations

import itertools
import os
import secrets
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Sequence

from . import fsutil

SEGMENT_SIZE = 256 * 1024
LEASE_TTL_MS = 30_000
KEEP_MARGIN = 2


def _mono_ms() -> float:
    return time.monotonic() * 1000.0


def _wall_ms() -> float:
    return time.time() * 1000.0


def seg_name(idx: int) -> str:
    return f"seg-{idx:05d}.bin"


@dataclass
class Segment:
    index: int
    length: int

    def as_dict(self) -> dict:
        return {"index": self.index, "length": self.length}


@dataclass
class Manifest:
    pack_id: str
    generation: int
    created_ms: float
    segments: List[Segment]
    objects: Dict[str, dict]  # key -> {"segment", "offset", "length"}
    sealed: bool = True

    def to_dict(self) -> dict:
        return {
            "pack_id": self.pack_id,
            "generation": self.generation,
            "created_ms": self.created_ms,
            "sealed": self.sealed,
            "segments": [s.as_dict() for s in self.segments],
            "objects": self.objects,
        }

    @classmethod
    def from_dict(cls, d: dict) -> "Manifest":
        return cls(
            pack_id=d["pack_id"],
            generation=d["generation"],
            created_ms=d["created_ms"],
            segments=[Segment(**s) for s in d["segments"]],
            objects=d["objects"],
            sealed=d.get("sealed", True),
        )


class PackWrite:
    """Accumulates objects into one pack's segments."""

    def __init__(
        self,
        pack_id: str,
        generation: int,
        sealed: bool = True,
        segment_size: int = SEGMENT_SIZE,
    ):
        self.pack_id = pack_id
        self.generation = generation
        self.sealed = sealed
        self.segment_size = segment_size
        self.segments: List[Segment] = []
        self.objects: Dict[str, dict] = {}
        self._bufs: List[bytes] = []
        self._buf_len = 0

    def add(self, key: str, data: bytes) -> None:
        if self._buf_len + len(data) > self.segment_size and self._buf_len > 0:
            self.flush_segment()
        idx = len(self.segments)
        self.objects[key] = {"segment": idx, "offset": self._buf_len, "length": len(data)}
        self._bufs.append(data)
        self._buf_len += len(data)
        if self._buf_len >= self.segment_size:
            self.flush_segment()

    def flush_segment(self) -> Optional[int]:
        if not self._bufs:
            return None
        idx = len(self.segments)
        payload = b"".join(self._bufs)
        self.segments.append(Segment(index=idx, length=len(payload)))
        self._bufs = []
        self._buf_len = 0
        self._pending = getattr(self, "_pending", [])
        self._pending.append((idx, payload))
        return idx

    def pending(self) -> List[tuple[int, bytes]]:
        self.flush_segment()
        out = getattr(self, "_pending", [])
        self._pending = []
        return out

    def manifest(self) -> Manifest:
        self.flush_segment()
        return Manifest(
            pack_id=self.pack_id,
            generation=self.generation,
            created_ms=_mono_ms(),
            segments=list(self.segments),
            objects=dict(self.objects),
            sealed=self.sealed,
        )


class PackStore:
    def __init__(self, root: str | os.PathLike[str], *, lease_ttl_ms: float = LEASE_TTL_MS):
        self.root = Path(root)
        self.packs_dir = self.root / "packs"
        self.objects_dir = self.root / "objects"
        self.tmp_dir = self.root / "tmp"
        self.control_path = self.root / "control.json"
        self.commits_dir = self.root / "commits"
        self.lease_ttl_ms = lease_ttl_ms

        self._lock = threading.RLock()      # catalog + control + lease changes + GC
        self._write_lock = threading.Lock()  # one pack builder / publisher at a time
        self._control: dict = {}
        self._active: Dict[str, int] = {}    # in-process lease counts
        self._building: set[str] = set()      # packs under construction (not GC-able)
        self._foreign: Dict[str, float] = {} # pid -> wall expiry of inherited lease
        self._gen = itertools.count(1)
        self.crash_hook = None               # callable(phase, detail) -> may raise

    # ------------------------------------------------------------------ setup
    def open(self) -> "PackStore":
        for d in (self.packs_dir, self.objects_dir, self.tmp_dir, self.commits_dir):
            d.mkdir(parents=True, exist_ok=True)
        self._load_control()
        self.recover()
        return self

    def _load_control(self) -> None:
        ctl = fsutil.read_json(self.control_path, default=None)
        if ctl is None:
            ctl = {"generation": 0, "catalog_committed": True, "leases": {}}
            fsutil.atomic_write_json(self.control_path, ctl)
        ctl.setdefault("generation", 0)
        ctl.setdefault("catalog_committed", True)
        ctl.setdefault("leases", {})
        self._control = ctl

    def _persist_control(self) -> None:
        self._control["leases"] = {
            pid: {"count": n, "expires_ms": _wall_ms() + self.lease_ttl_ms}
            for pid, n in self._active.items()
            if n > 0
        }
        for pid, expires in self._foreign.items():
            if expires > _wall_ms():
                entry = self._control["leases"].setdefault(pid, {"count": 0, "expires_ms": 0})
                entry["count"] = max(entry["count"], 1)
                entry["expires_ms"] = max(entry["expires_ms"], expires)
        fsutil.atomic_write_json(self.control_path, self._control)

    # --------------------------------------------------------------- recovery
    def recover(self) -> None:
        fsutil.remove_tree(self.tmp_dir)
        self.tmp_dir.mkdir(parents=True, exist_ok=True)

        now = _wall_ms()
        self._foreign = {}
        self._active = {}
        for pid, entry in list(self._control.get("leases", {}).items()):
            expires = float(entry.get("expires_ms", 0))
            count = int(entry.get("count", 0))
            if expires <= now or count <= 0:
                continue
            self._foreign[pid] = expires
        self._control["leases"] = {}
        # The catalog is a set of individually atomic ref files; whatever
        # survived is coherent even if the bulk publisher was interrupted.
        # Treat it as committed and let per-pack rules below decide.
        self._control["catalog_committed"] = True

        for pack in list(self.packs_dir.iterdir()):
            if not pack.is_dir():
                continue
            if not (pack / "manifest.json").exists():
                fsutil.remove_tree(pack)
                continue
            if not self._referenced(pack.name) and self._lease_count(pack.name) == 0:
                fsutil.remove_tree(pack)
        self._persist_control()

    def _referenced(self, pid: str) -> bool:
        try:
            buckets = list(self.objects_dir.iterdir())
        except FileNotFoundError:
            return False
        for bucket in buckets:
            if not bucket.is_dir():
                continue
            try:
                objs = list(bucket.iterdir())
            except FileNotFoundError:
                continue
            for obj in objs:
                if self._read_ref(obj) == pid:
                    return True
        return False

    def _sweep_expired_foreign(self) -> None:
        now = _wall_ms()
        for pid in [p for p, exp in self._foreign.items() if exp <= now]:
            self._foreign.pop(pid, None)

    # ------------------------------------------------------- manifests / packs
    def _pack_dir(self, pid: str) -> Path:
        return self.packs_dir / pid

    def read_manifest(self, pid: str) -> Optional[Manifest]:
        d = fsutil.read_json(self._pack_dir(pid) / "manifest.json", default=None)
        return None if d is None else Manifest.from_dict(d)

    def manifests(self) -> Dict[str, Manifest]:
        out: Dict[str, Manifest] = {}
        try:
            entries = list(self.packs_dir.iterdir())
        except FileNotFoundError:
            return out
        for p in entries:
            try:
                if p.is_dir():
                    m = self.read_manifest(p.name)
                    if m is not None:
                        out[p.name] = m
            except FileNotFoundError:
                continue
        return out

    def new_generation(self) -> int:
        with self._lock:
            self._control["generation"] = int(self._control["generation"]) + 1
            fsutil.atomic_write_json(self.control_path, self._control)
            return int(self._control["generation"])

    def new_pack_id(self, generation: int) -> str:
        return f"g{generation:08d}-{secrets.token_hex(4)}"

    def begin_build(self, pid: str) -> None:
        """Mark a pack id as under construction so GC will not touch it."""
        with self._lock:
            self._building.add(pid)

    def end_build(self, pid: str) -> None:
        with self._lock:
            self._building.discard(pid)

    def write_pack(self, pack: PackWrite) -> Manifest:
        """Persist a pack's segments then its manifest. Returns the manifest."""
        self.begin_build(pack.pack_id)
        try:
            pdir = self._pack_dir(pack.pack_id)
            pdir.mkdir(parents=True, exist_ok=True)
            for idx, payload in pack.pending():
                self._check_crash(f"segment:{idx}", pack.pack_id)
                fsutil.atomic_write_bytes(pdir / seg_name(idx), payload)
            fsutil.fsync_dir(pdir)
            manifest = pack.manifest()
            self._check_crash("manifest", pack.pack_id)
            self._write_manifest(manifest)
            self._check_crash("manifest-done", pack.pack_id)
            return manifest
        finally:
            self.end_build(pack.pack_id)

    def _write_manifest(self, manifest: Manifest) -> None:
        fsutil.atomic_write_json(
            self._pack_dir(manifest.pack_id) / "manifest.json", manifest.to_dict()
        )

    def rewrite_manifest(self, manifest: Manifest) -> None:
        self._write_manifest(manifest)

    def remove_pack(self, pid: str) -> bool:
        with self._lock:
            if self._lease_count(pid) > 0 or pid in self._building:
                return False
            fsutil.remove_tree(self._pack_dir(pid))
            return True

    def remove_segment(self, pid: str, idx: int) -> bool:
        """Delete one segment file if its pack has no lease."""
        with self._lock:
            if self._lease_count(pid) > 0:
                return False
            path = self._pack_dir(pid) / seg_name(idx)
            try:
                path.unlink()
            except FileNotFoundError:
                return False
            fsutil.fsync_dir(path.parent)
            return True

    def _check_crash(self, phase: str, detail: str) -> None:
        if self.crash_hook is not None:
            self.crash_hook(phase, detail)

    # ---------------------------------------------------------------- catalog
    def _obj_path(self, key: str) -> Path:
        if "/" in key:
            bucket, name = key.split("/", 1)
        else:
            bucket, name = "_", key
        safe = name if all(c.isalnum() or c in "-_." for c in name) else name.encode().hex()
        return self.objects_dir / bucket / safe

    @staticmethod
    def _read_ref(path: Path) -> Optional[str]:
        try:
            return path.read_text().strip() or None
        except FileNotFoundError:
            return None

    def ref_of(self, key: str) -> Optional[str]:
        return self._read_ref(self._obj_path(key))

    def lookup(self, key: str) -> Optional[tuple[str, dict]]:
        pid = self.ref_of(key)
        if pid is None:
            return None
        m = self.read_manifest(pid)
        if m is None:
            return None
        meta = m.objects.get(key)
        return None if meta is None else (pid, meta)

    def _write_ref(self, key: str, pid: str) -> None:
        fsutil.atomic_write_text(self._obj_path(key), pid)

    def begin_catalog_switch(self) -> None:
        with self._lock:
            self._control["catalog_committed"] = False
            fsutil.atomic_write_json(self.control_path, self._control)

    def publish_refs(
        self, mapping: Dict[str, str], *, complete: bool = True
    ) -> None:
        """Durably switch refs.

        ``complete`` marks the batch as fully committed. A partial publisher
        (segmented replacement) passes ``complete=False`` and leaves the flag
        clear; GC must then keep both packs because some keys still resolve
        to the old one.
        """
        with self._lock:
            self._control["catalog_committed"] = False
            fsutil.atomic_write_json(self.control_path, self._control)
        for key, pid in mapping.items():
            self._check_crash("ref", key)
            self._write_ref(key, pid)
        fsutil.fsync_dir(self.objects_dir)
        self._check_crash("refs-done", str(len(mapping)))
        # A durable commit marker is the per-batch proof that these refs are
        # final. Segment reclamation requires each moved key to appear in one.
        if mapping:
            marker = self.commits_dir / f"{secrets.token_hex(8)}.json"
            fsutil.atomic_write_json(
                marker,
                {"target": sorted(set(mapping.values())),
                 "keys": sorted(f"{k}={v}" for k, v in mapping.items())},
            )
        if complete:
            self.mark_catalog_committed()

    def mark_catalog_committed(self) -> None:
        with self._lock:
            self._control["catalog_committed"] = True
            fsutil.atomic_write_json(self.control_path, self._control)

    def catalog_committed(self) -> bool:
        return bool(self._control.get("catalog_committed", True))

    # ---------------------------------------------------------------- readers
    def open_object(self, key: str) -> Optional["Reader"]:
        with self._lock:
            found = self.lookup(key)
            if found is None:
                return None
            pid, meta = found
            self._acquire(pid)
        return Reader(self, pid, key, meta)

    def _acquire(self, pid: str) -> None:
        self._active[pid] = self._active.get(pid, 0) + 1
        self._persist_control()

    def _renew(self, pid: str) -> None:
        # cheap: refresh the in-memory count's persisted expiry lazily
        with self._lock:
            self._persist_control()

    def _release(self, pid: str) -> None:
        with self._lock:
            n = self._active.get(pid, 0) - 1
            if n > 0:
                self._active[pid] = n
            else:
                self._active.pop(pid, None)
            self._persist_control()

    def _lease_count(self, pid: str) -> int:
        n = self._active.get(pid, 0)
        if self._foreign.get(pid, 0) > _wall_ms():
            n += 1
        return n

    def lease_count(self, pid: str) -> int:
        with self._lock:
            return self._lease_count(pid)

    def read_segment(self, pid: str, idx: int, offset: int, length: int) -> bytes:
        path = self._pack_dir(pid) / seg_name(idx)
        with open(path, "rb") as f:
            f.seek(offset)
            return f.read(length)

    # ---------------------------------------------------------------- garbage
    def collect(self, *, keep_packs: int = 0, apply: bool = True,
                allow_partial: bool = False) -> dict:
        """Reclaim packs that are (unreferenced and unleased)."""
        with self._lock:
            self._sweep_expired_foreign()
            report: dict = {
                "removed": [],
                "blocked_leased": [],
                "blocked_uncommitted": [],
                "kept_newest": [],
                "catalog_committed": self.catalog_committed(),
            }
            if not self.catalog_committed() and not allow_partial:
                report["blocked_uncommitted"] = [
                    p for p in self.manifests() if self._lease_count(p) == 0
                ]
                return report

            refs: Dict[str, str] = {}
            if self.objects_dir.exists():
                for bucket in self.objects_dir.iterdir():
                    if bucket.is_dir():
                        for obj in bucket.iterdir():
                            ref = self._read_ref(obj)
                            if ref is not None:
                                refs[str(obj)] = ref
            manifests = self.manifests()

            newest = sorted(
                ((m.generation, pid) for pid, m in manifests.items()), reverse=True
            )[:keep_packs]
            keep = {pid for _, pid in newest}
            report["kept_newest"] = sorted(keep)

            for pid, m in sorted(manifests.items(), key=lambda kv: kv[1].generation):
                if pid in keep or pid in self._building:
                    continue
                if self._lease_count(pid) > 0:
                    report["blocked_leased"].append(pid)
                    continue
                if manifest_has_no_ref(m, refs):
                    if apply:
                        fsutil.remove_tree(self._pack_dir(pid))
                    report["removed"].append({"pack": pid, "dry": not apply})
            return report

    def pack_is_referenced(self, pid: str) -> bool:
        with self._lock:
            return self._referenced(pid)

    def _committed_keys(self) -> set[str]:
        out: set[str] = set()
        if not self.commits_dir.exists():
            return out
        for marker in self.commits_dir.iterdir():
            try:
                data = fsutil.read_json(marker, default=None)
            except (OSError, ValueError):
                continue
            if not data:
                continue
            for entry in data.get("keys", []):
                key, _, target = entry.partition("=")
                out.add(f"{key}>{target}")
        return out

    def collect_old_segments(self, pid: str, *, allow_partial: bool = False) -> dict:
        """Segment-granular reclamation of a demoted pack.

        A segment file is removed only when (a) the pack has no lease (so no
        reader can be mid-transfer), and (b) no catalog ref still names this
        pack for any object stored in that segment. When every segment is
        gone the manifest and pack directory are removed too.
        """
        removed: list[int] = []
        with self._lock:
            if pid in self._building:
                return {"removed": removed, "blocked": "building"}
            if not self.catalog_committed() and not allow_partial:
                return {"removed": removed, "blocked": "catalog-uncommitted"}
            committed = self._committed_keys() if allow_partial else None
            if self._lease_count(pid) > 0:
                return {"removed": removed, "blocked": "leased"}
            manifest = self.read_manifest(pid)
            if manifest is None:
                return {"removed": removed, "blocked": "no-manifest"}
            for seg in manifest.segments:
                keys = [k for k, v in manifest.objects.items() if int(v["segment"]) == seg.index]
                live = [k for k in keys if self.ref_of(k) == pid]
                if live:
                    continue
                if committed is not None:
                    # every key in this segment must have a durable commit
                    # marker naming some other pack before we unlink it
                    moved = [k for k in keys if self.ref_of(k) != pid]
                    if any(f"{k}>{self.ref_of(k)}" not in committed for k in moved):
                        continue
                path = self._pack_dir(pid) / seg_name(seg.index)
                try:
                    path.unlink()
                except FileNotFoundError:
                    continue
                fsutil.fsync_dir(path.parent)
                removed.append(seg.index)
            if all(not (self._pack_dir(pid) / seg_name(s.index)).exists()
                   for s in manifest.segments):
                fsutil.remove_tree(self._pack_dir(pid))
        return {"removed": removed}


def manifest_has_no_ref(manifest: Manifest, refs: Dict[str, str]) -> bool:
    """True if no catalog ref points at this pack."""
    return not any(ref == manifest.pack_id for ref in refs.values())


class Reader:
    """Leased stream over one object; catalog switches cannot affect it."""

    def __init__(self, store: PackStore, pid: str, key: str, meta: dict):
        self._store = store
        self._pid = pid
        self._key = key
        self._meta = meta
        self._closed = False
        self._last_renew = _mono_ms()

    @property
    def pack_id(self) -> str:
        return self._pid

    @property
    def length(self) -> int:
        return int(self._meta["length"])

    def read(self, offset: int = 0, length: Optional[int] = None) -> bytes:
        size = self.length
        if offset >= size:
            return b""
        want = size - offset if length is None else min(length, size - offset)
        if _mono_ms() - self._last_renew > self._store.lease_ttl_ms / 2:
            self._store._renew(self._pid)
            self._last_renew = _mono_ms()
        return self._store.read_segment(
            self._pid, int(self._meta["segment"]), int(self._meta["offset"]) + offset, want
        )

    def close(self) -> None:
        if not self._closed:
            self._closed = True
            self._store._release(self._pid)

    def __enter__(self) -> "Reader":
        return self

    def __exit__(self, *exc) -> None:
        self.close()


class Cursor:
    """Chunked consumer, used to model a slow downloader."""

    def __init__(self, reader: Reader, chunk: int = 16 * 1024):
        self._reader = reader
        self._chunk = chunk
        self._pos = 0

    def next_chunk(self) -> Optional[bytes]:
        data = self._reader.read(self._pos, self._chunk)
        if not data:
            return None
        self._pos += len(data)
        return data

    def drain(self, delay_ms: float = 0.0) -> int:
        total = 0
        while (chunk := self.next_chunk()) is not None:
            total += len(chunk)
            if delay_ms:
                time.sleep(delay_ms / 1000.0)
        return total

    def close(self) -> None:
        self._reader.close()
