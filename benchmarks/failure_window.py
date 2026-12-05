"""Failure-window enumeration for both strategies.

For each strategy we crash at every injected durability point, reopen from
disk, and record:

* ``keys_served`` -- how many keys still resolve to readable bytes
* ``packs_on_disk`` -- packs left after recovery (leak check)
* ``outcome`` -- 3-state summary

The aggregate tells you how wide the failure window is: ``mid_segment``
crash points in segmented replace always leave every key served (window =
"incomplete repack, no loss"); reserve-whole-pack before the switch leaves
every key on the old copy (window = "all new work lost"), after the switch
leaves them on the new copy.

Run:  PYTHONPATH=. python3 -m benchmarks.failure_window
"""

from __future__ import annotations

import json
import shutil
import tempfile
from pathlib import Path

from packstore import strategies
from packstore.store import PackStore, PackWrite


SEG = 2048
SIZE = 4096
N = 8


def seed(store):
    mapping = {f"o/{i}": (b"OLD!" + bytes([i]) * (SIZE - 4)) for i in range(N)}
    g = store.new_generation()
    pid = store.new_pack_id(g)
    pack = PackWrite(pid, g, segment_size=SEG)
    for k, v in mapping.items():
        pack.add(k, v)
    store.write_pack(pack)
    store.publish_refs({k: pid for k in mapping})
    return mapping, pid


def audit(root, mapping, old_pid):
    store = PackStore(root).open()
    served = 0
    routed = {"old": 0, "new": 0}
    for key, val in mapping.items():
        r = store.open_object(key)
        if r is None:
            continue
        pid = r.pack_id
        try:
            data = r.read()
        finally:
            r.close()
        if len(data) == len(val):
            served += 1
            routed["old" if pid == old_pid else "new"] += 1
    packs = sorted(store.manifests())
    return served, packs, routed


def crash_points(strategy, n_segments):
    if strategy == "reserve_whole_pack":
        return ["before-switch", "after-switch"]
    points = []
    for i in range(n_segments):
        points += [f"segment:{i}", f"switch:{i}", f"reclaim:{i}"]
    return points


def run(strategy, crash_at):
    root = Path(tempfile.mkdtemp())
    try:
        store = PackStore(root).open()
        mapping, old = seed(store)
        nseg = len(store.read_manifest(old).segments)
        fn = strategies.reserve_whole_pack if strategy == "reserve_whole_pack" else strategies.segmented_replace
        try:
            fn(store, list(mapping), segment_size=SEG, crash_after=crash_at)
            crashed = False
        except strategies.CrashInjected:
            crashed = True
        # reopen == recovery after an abrupt process death
        served, packs, routed = audit(root, mapping, old)
        return {
            "strategy": strategy,
            "crash_at": crash_at,
            "crashed": crashed,
            "keys_served": served,
            "keys_total": len(mapping),
            "old_pack_id": old,
            "packs_on_disk": packs,
            "routed": routed,
        }
    finally:
        shutil.rmtree(root, ignore_errors=True)


def main():
    rows = []
    for strategy in ("reserve_whole_pack", "segmented_replace"):
        # discover segment counts once
        root = Path(tempfile.mkdtemp())
        store = PackStore(root).open()
        mapping, old = seed(store)
        nseg = len(store.read_manifest(old).segments)
        shutil.rmtree(root, ignore_errors=True)
        for cp in crash_points(strategy, nseg):
            rows.append(run(strategy, cp))

    print(f"{'strategy':22} {'crash_at':14} {'served':>9} {'packs':>6}  routed(old/new)")
    print("-" * 78)
    for r in rows:
        print(f"{r['strategy']:22} {r['crash_at']:14} "
              f"{r['keys_served']:>4}/{r['keys_total']:<4} "
              f"{len(r['packs_on_disk']):>6}  "
              f"{r['routed']['old']}/{r['routed']['new']}")

    assert all(r["keys_served"] == r["keys_total"] for r in rows), "a key was lost!"
    print("\nOK: every crash point left every key readable (old or new bytes)")
    out = Path(__file__).with_name("failure_window_results.json")
    out.write_text(json.dumps(rows, indent=2))
    print(f"wrote {out}")


if __name__ == "__main__":
    main()
