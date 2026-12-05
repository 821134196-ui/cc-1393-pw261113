"""Concurrency: readers racing repack + GC must never see missing bytes."""

import tempfile
import threading
import unittest
from pathlib import Path

from packstore import strategies
from packstore.store import Cursor, PackStore, PackWrite


def build(store, mapping, seg=4096):
    g = store.new_generation()
    pid = store.new_pack_id(g)
    pack = PackWrite(pid, g, segment_size=seg)
    for k, v in mapping.items():
        pack.add(k, v)
    store.write_pack(pack)
    store.publish_refs({k: pid for k in mapping})
    return pid


class TestConcurrency(unittest.TestCase):
    def test_readers_race_repack_and_gc(self):
        root = Path(tempfile.mkdtemp())
        try:
            store = PackStore(root).open()
            payload = b"OLD!" + bytes(range(256)) * 64     # ~16 KiB
            build(store, {"k": payload}, seg=2048)

            stop = threading.Event()
            errors = []
            reads = [0]

            def reader():
                while not stop.is_set():
                    r = store.open_object("k")
                    if r is None:
                        errors.append("missing object")
                        return
                    try:
                        data = r.read()
                        if data[:4] != b"OLD!" or len(data) != len(payload):
                            errors.append(f"bad read: {len(data)}")
                            return
                        reads[0] += 1
                    finally:
                        r.close()

            def repacker():
                for _ in range(20):
                    if stop.is_set():
                        return
                    try:
                        strategies.segmented_replace(store, ["k"], segment_size=2048)
                    except Exception as e:      # noqa: BLE001 - report, don't mask
                        errors.append(f"repack: {e!r}")
                        return
                stop.set()

            def collector():
                while not stop.is_set():
                    store.collect(allow_partial=True)

            threads = [threading.Thread(target=reader) for _ in range(4)]
            threads += [threading.Thread(target=repacker), threading.Thread(target=collector)]
            for t in threads:
                t.start()
            for t in threads:
                t.join(timeout=30)

            self.assertFalse(errors, errors[:5])
            self.assertGreater(reads[0], 10)
        finally:
            import shutil
            shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    unittest.main()
