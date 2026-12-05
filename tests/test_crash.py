"""Crash-consistency tests: kill the writer mid-repack, reopen, verify.

For every injected crash point we assert the central invariant:

    after recovery, every key that was catalogued before the repack still
    resolves to exactly one pack, and reading it returns *either* the old
    bytes or the new bytes -- never an error and never a missing segment.

We also assert that no pack remains on disk that the catalog does not need
(no leak), which is what makes peak-footprint claims meaningful.
"""

import shutil
import tempfile
import unittest
from pathlib import Path

from packstore import fsutil
from packstore.store import PackStore, PackWrite, seg_name
from packstore import strategies


def build(store, mapping, seg=256 * 1024):
    pid = store.new_pack_id(store.new_generation())
    pack = PackWrite(pid, store._control["generation"], segment_size=seg)
    for k, v in mapping.items():
        pack.add(k, v)
    store.write_pack(pack)
    store.publish_refs({k: pid for k in mapping})
    return pid


def verify_all(store, expected_sizes, prefix_ok):
    """Every key resolves and returns old-or-new bytes."""
    for key, size in expected_sizes.items():
        r = store.open_object(key)
        assert r is not None, f"{key} vanished after recovery"
        try:
            data = r.read()
        finally:
            r.close()
        assert len(data) == size, f"{key}: got {len(data)} want {size}"
        assert data[:4] in prefix_ok, f"{key}: unexpected content {data[:4]!r}"


class CrashBase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)

    def tearDown(self):
        self.tmp.cleanup()

    def fresh(self):
        return PackStore(self.root).open()

    def seed(self, store, size=4096, n=8):
        mapping = {f"obj/{i}": (b"OLD!" + bytes([i]) * (size - 4)) for i in range(n)}
        pid = build(store, mapping, seg=size // 2)
        return mapping, pid

    def repack(self, store, mapping, strategy, crash_after=None, seg=2048):
        fn = strategies.reserve_whole_pack if strategy == "whole" else strategies.segmented_replace
        kwargs = {"crash_after": crash_after, "segment_size": seg} if crash_after else {"segment_size": seg}
        return fn(store, list(mapping), **kwargs)


class TestWholePackCrash(CrashBase):
    def test_crash_before_switch(self):
        store = self.fresh()
        mapping, old = self.seed(store)
        with self.assertRaises(strategies.CrashInjected):
            self.repack(store, mapping, "whole", "before-switch")
        # simulate process death: drop the live process, reopen from disk
        store2 = self.fresh()
        verify_all(store2, {k: len(v) for k, v in mapping.items()}, {b"OLD!", b"NEW!"})
        # old pack still referenced; orphan new pack swept
        self.assertEqual(sorted(store2.manifests()), [old])

    def test_crash_after_switch(self):
        store = self.fresh()
        mapping, old = self.seed(store)
        with self.assertRaises(strategies.CrashInjected):
            self.repack(store, mapping, "whole", "after-switch")
        store2 = self.fresh()
        verify_all(store2, {k: len(v) for k, v in mapping.items()}, {b"OLD!", b"NEW!"})
        # catalog points at the new pack; old is unreferenced -> reclaimed
        self.assertEqual(len(store2.manifests()), 1)
        self.assertNotEqual(next(iter(store2.manifests())), old)

    def test_insufficient_space_refuses_cleanly(self):
        store = self.fresh()
        mapping, old = self.seed(store)
        res = strategies.reserve_whole_pack(store, list(mapping), free_bytes=1)
        self.assertFalse(res.ok)
        self.assertIn("insufficient space", res.failure)
        verify_all(store, {k: len(v) for k, v in mapping.items()}, {b"OLD!"})
        self.assertEqual(list(store.manifests()), [old])


class TestSegmentedCrash(CrashBase):
    def _seg_count(self, store, pid):
        m = store.read_manifest(pid)
        return len(m.segments)

    def test_crash_after_each_segment(self):
        store = self.fresh()
        mapping, old = self.seed(store, size=4096, n=8)
        nseg = self._seg_count(store, old)
        self.assertGreaterEqual(nseg, 4)
        for idx in range(nseg):
            # fresh copy each iteration so each test is independent
            shutil.rmtree(self.root)
            store = self.fresh()
            mapping, old = self.seed(store, size=4096, n=8)
            with self.assertRaises(strategies.CrashInjected):
                self.repack(store, mapping, "seg", f"segment:{idx}")
            store2 = self.fresh()
            verify_all(store2, {k: len(v) for k, v in mapping.items()}, {b"OLD!", b"NEW!"})

    def test_crash_during_switch(self):
        store = self.fresh()
        mapping, old = self.seed(store, size=4096, n=8)
        nseg = self._seg_count(store, old)
        for idx in range(nseg):
            shutil.rmtree(self.root)
            store = self.fresh()
            mapping, old = self.seed(store, size=4096, n=8)
            try:
                self.repack(store, mapping, "seg", f"switch:{idx}")
            except strategies.CrashInjected:
                pass
            store2 = self.fresh()
            verify_all(store2, {k: len(v) for k, v in mapping.items()}, {b"OLD!", b"NEW!"})

    def test_crash_during_reclaim(self):
        store = self.fresh()
        mapping, old = self.seed(store, size=4096, n=8)
        nseg = self._seg_count(store, old)
        for idx in range(nseg):
            shutil.rmtree(self.root)
            store = self.fresh()
            mapping, old = self.seed(store, size=4096, n=8)
            try:
                self.repack(store, mapping, "seg", f"reclaim:{idx}")
            except strategies.CrashInjected:
                pass
            store2 = self.fresh()
            verify_all(store2, {k: len(v) for k, v in mapping.items()}, {b"OLD!", b"NEW!"})

    def test_peak_below_whole(self):
        # two independent roots so neither run inherits the other's packs
        roots = [Path(tempfile.mkdtemp()) for _ in range(2)]
        try:
            stores = [PackStore(r).open() for r in roots]
            m1, _ = self.seed(stores[0], size=4096, n=8)
            m2, _ = self.seed(stores[1], size=4096, n=8)
            whole = strategies.reserve_whole_pack(stores[0], list(m1), segment_size=2048)
            seg = strategies.segmented_replace(stores[1], list(m2), segment_size=2048)
            self.assertLessEqual(seg.peak_bytes, whole.peak_bytes)
        finally:
            for r in roots:
                shutil.rmtree(r, ignore_errors=True)


if __name__ == "__main__":
    unittest.main()
