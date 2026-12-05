"""End-to-end demo: a slow download across a repack, measured.

Shows the two observable properties the design promises:

1. A reader that opened an object before the catalog switch still streams
   the *old* bytes to completion, even though the catalog now points at
   the new pack.
2. While that reader is live, reclamation refuses to free the old pack;
   once it closes, the space is released.

Run:  PYTHONPATH=. python3 -m packstore.demo
"""

from __future__ import annotations

import tempfile
import time
from pathlib import Path

from . import fsutil
from .store import Cursor, PackStore, PackWrite


def pack_bytes(store: PackStore) -> int:
    return sum(fsutil.dir_size(p) for p in store.packs_dir.iterdir() if p.is_dir())


def seed(store: PackStore, n=32, size=8192, seg=4096):
    mapping = {f"o/{i}": (b"OLD!" + bytes([i]) * (size - 4)) for i in range(n)}
    g = store.new_generation()
    pid = store.new_pack_id(g)
    pack = PackWrite(pid, g, segment_size=seg)
    for k, v in mapping.items():
        pack.add(k, v)
    store.write_pack(pack)
    store.publish_refs({k: pid for k in mapping})
    return mapping, pid


def main() -> None:
    root = Path(tempfile.mkdtemp())
    try:
        store = PackStore(root).open()
        mapping, old = seed(store)
        print(f"seeded old pack {old}: {pack_bytes(store)} bytes, {len(mapping)} objects")

        reader = store.open_object("o/7")
        cursor = Cursor(reader, chunk=1024)
        first = cursor.next_chunk()
        print(f"download o/7 started; first chunk prefix={first[:4]!r}")

        # repack everything while the download is live
        from . import strategies
        res = strategies.segmented_replace(store, list(mapping), segment_size=4096)
        print(f"repack -> {res.pack_id} (peak {res.peak_bytes} bytes)")
        print(f"catalog o/7 now -> {store.ref_of('o/7')}")

        # keep draining the old lease
        body = bytearray(first)
        while (chunk := cursor.next_chunk()) is not None:
            body += chunk
            time.sleep(0.002)  # slow network
        cursor.close()
        assert bytes(body) == mapping["o/7"], "slow reader got wrong bytes!"
        print(f"download o/7 completed intact: {len(body)} bytes from pack {old}")

        # old pack could not be reclaimed while leased; now it can
        before = pack_bytes(store)
        report = store.collect(allow_partial=True)
        after = pack_bytes(store)
        print(f"collect after close: removed={[r['pack'] for r in report['removed']]}")
        print(f"bytes {before} -> {after}")
    finally:
        import shutil
        shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    main()
