# PackStore

Repackages small objects into immutable pack files, with online repacking that
is safe against **slow readers** and **abrupt process death**, and with
reclamation gated on both **live leases** and **catalog commitment**.

Stdlib only (Python 3.11+). No SQLite, no external deps.

## Model

```
root/
  control.json                  # generation counter, catalog flag, persisted leases
  packs/<pid>/manifest.json     # atomic; written only after all segments exist
  packs/<pid>/seg-00000.bin ... # payload, immutable once sealed
  objects/<bucket>/<name>       # catalog ref -> "<pack-id>\n" (one file per object)
  commits/<hex>.json            # durable per-batch proof that refs were switched
  tmp/                          # scratch, swept on recovery
```

* **Objects → packs.** One manifest maps `key -> {segment, offset, length}`.
  Segment size is per-build (`PackWrite(..., segment_size=...)`).
* **Catalog.** A ref file per object names exactly one pack. Refs are
  switched with atomic per-file writes; a reader resolves a ref **once** and
  pins the pack with a **lease** for the whole transfer, so a switch never
  disturbs an open download.
* **Generation.** Monotonic and persisted, so pack ids never collide across
  a crash.

## Durability invariants

1. **Prefix ordering.** Segments are fsynced before `manifest.json`; the
   manifest is written atomically last. A manifest never names a missing
   segment.
2. **Per-batch commitment.** `publish_refs` clears `catalog_committed`,
   writes refs, fsyncs, then writes a durable `commits/*.json` marker naming
   the switched `key=target` pairs, then (for a completed batch) sets the
   flag back. A partial publisher (segmented replacement) leaves the flag
   clear.
3. **Lease-protected reclaim.** `remove_pack`, `remove_segment`,
   `collect_old_segments` and `collect` all run under the same lock that
   guards ref switching and lease acquisition. A pack/segment is unlinked
   only if no lease is held against it **and** the catalog proves it is dead
   (no ref names it, or every moved key appears in a commit marker). No
   reader can acquire a lease between the check and the unlink.
4. **Leases survive a crash.** Persisted leases are honoured as
   "possibly live" until their TTL expires; an expired lease is swept on
   reopen. In-process lease counts are mirrored to `control.json` on
   acquire/release/renew.

## Recovery (`PackStore.open`)

1. Sweep `tmp/` (temp files are never referenced; atomic writes make it safe).
2. Expire persisted leases past their TTL.
3. Delete pack dirs with no `manifest.json` (partial builds / orphan
   segment writes).
4. Delete manifest-bearing packs that no ref names and no lease protects
   (the orphan *new* pack left by a crash before the ref switch).
5. Treat the surviving per-file catalog as coherent: a crash mid-switch
   leaves a *mixed* catalog (some keys old, some new) but **every key still
   resolves**.

The key result: a crash at any point leaves **no key pointing at missing
bytes**. Some keys point at the old copy, some at the new; recovery never has
to choose.

## The two repack strategies

Both end with every key's ref naming the replacement pack.

### `reserve_whole_pack`

Build the entire new pack beside the old one, switch all refs, then reclaim
the old pack. If free space is below the new copy's size it **refuses before
writing anything**, so the old pack is never at risk when space is short.
Peak = old + new. Crash window = the whole build (all new bytes are wasted on
a crash before the switch).

### `segmented_replace`

Write the new pack one segment at a time, rewrite the *partial* manifest to
match what exists, switch that segment's refs, drop a commit marker, and
reclaim old segment files that are now provably unreferenced. Peak ≈ old +
a few segments in flight, because old bytes are released before later new
bytes accumulate. A crash loses at most the segment being switched.

## Measured tradeoff

`PYTHONPATH=. python3 -m benchmarks.bench`. Working set ≈ 1 MiB (64 × 16 KiB),
32 KiB segments:

| scenario                  | baseline  | peak      | growth   | max lost work |
|---------------------------|-----------|-----------|----------|---------------|
| reserve / no reader       | 1,052,750 | 2,105,500 | 1,052,750 | 1,048,576 |
| reserve / slow reader     | 1,052,750 | 2,105,499 | 1,052,749 | 1,048,576 |
| segmented / no reader     | 1,052,749 | 1,093,735 | **40,986** | **32,768** |
| segmented / slow reader   | 1,052,749 | 2,109,672 | 1,056,923 | 32,768 |

Reading the table:

* **Reserve** always peaks at ~2× the working set and, on a crash before the
  switch, wastes the entire new copy.
* **Segmented** peaks at ~1.04× with no reader, and full-copy waste on a crash
  is bounded by one segment.
* **A slow reader pins the old bytes** regardless of strategy. Under
  `segmented_replace`, per-segment reclamation is blocked while the lease is
  live, so the peak climbs back toward 2×. It drops again as soon as the
  download finishes — that is the *cost of correctness*: the old bytes are
  simply not free while someone is reading them. The strategy still wins on
  lost work, which stays bounded by one segment.

## Tests

```
PYTHONPATH=. python3 -m unittest discover -s tests -v
```

* `test_store.py` — store primitives, leases, GC gating, recovery.
* `test_crash.py` — in-process crash at every segment/switch/reclaim point,
  reopened and verified (old-or-new bytes, no missing keys, no leaked packs).
* `test_slow_client.py` — slow download across a switch; a real subprocess
  `os._exit(77)` mid-segment and mid-switch, then recovery.

## Demo

```
PYTHONPATH=. python3 -m packstore.demo
```
