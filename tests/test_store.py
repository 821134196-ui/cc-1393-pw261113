import json
import os
import tempfile
import unittest
from pathlib import Path

from packstore.store import KEEP_MARGIN, PackStore, PackWrite, seg_name


class StoreCase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.store = PackStore(self.root).open()

    def tearDown(self):
        self.tmp.cleanup()

    def put(self, mapping, gen=None, seg=None):
        keys = list(mapping)
        g = gen or self.store.new_generation()
        pid = self.store.new_pack_id(g)
        pack = PackWrite(pid, g, segment_size=seg) if seg else PackWrite(pid, g)
        for k in keys:
            pack.add(k, mapping[k])
        self.store.write_pack(pack)
        self.store.publish_refs({k: pid for k in keys})
        return pid


class TestBasics(StoreCase):
    def test_roundtrip_and_catalog(self):
        pid = self.put({"a": b"hello", "b": b"world"})
        self.assertEqual(self.store.ref_of("a"), pid)
        with self.store.open_object("a") as r:
            self.assertEqual(r.read(), b"hello")
        self.assertIsNone(self.store.open_object("missing"))

    def test_lookup_after_ref_switch(self):
        p1 = self.put({"k": b"old"})
        p2 = self.put({"k": b"new"})
        self.assertEqual(self.store.ref_of("k"), p2)
        with self.store.open_object("k") as r:
            self.assertEqual(r.read(), b"new")
        self.assertEqual(self.store.remove_pack(p1), True)

    def test_remove_pack_refuses_when_leased(self):
        pid = self.put({"k": b"x" * 10})
        r = self.store.open_object("k")
        self.assertFalse(self.store.remove_pack(pid))
        r.close()
        self.assertTrue(self.store.remove_pack(pid))

    def test_catalog_commit_flag(self):
        self.assertTrue(self.store.catalog_committed())
        self.store.begin_catalog_switch()
        self.assertFalse(self.store.catalog_committed())
        self.store.mark_catalog_committed()
        self.assertTrue(self.store.catalog_committed())


class TestLeases(StoreCase):
    def test_gc_blocks_on_lease(self):
        pid = self.put({"k": b"123456"})
        r = self.store.open_object("k")
        report = self.store.collect()
        self.assertIn(pid, report["blocked_leased"])
        r.close()
        # still referenced, so not collected even with no lease
        report = self.store.collect()
        self.assertEqual(report["removed"], [])

    def test_gc_removes_unreferenced(self):
        p1 = self.put({"k": b"old"})
        self.put({"k": b"new"})
        report = self.store.collect()
        self.assertEqual([x["pack"] for x in report["removed"]], [p1])
        self.assertFalse(self.store.pack_is_referenced(p1))

    def test_gc_skips_when_catalog_uncommitted(self):
        self.put({"k": b"x"})
        self.store.begin_catalog_switch()
        report = self.store.collect()
        self.assertTrue(report["blocked_uncommitted"])
        self.assertEqual(report["removed"], [])

    def test_keep_newest(self):
        pids = [self.put({"k": b"v"}) for _ in range(3)]
        report = self.store.collect(keep_packs=2)
        # oldest has no refs -> removed; two newest kept
        self.assertEqual(len(report["removed"]), 1)
        self.assertEqual(report["kept_newest"], sorted(pids[-2:]))

    def test_segment_granular_collect(self):
        # deliberately small segments so each object occupies its own segment
        pid = self.put({"a": b"aaa", "b": b"bbb", "c": b"ccc"}, seg=4)
        new = self.put({"a": b"AAA", "b": b"BBB", "c": b"CCC"}, seg=4)
        # after switching all, old segments should all be reclaimable
        out = self.store.collect_old_segments(pid)
        self.assertEqual(sorted(out["removed"]), [0, 1, 2])
        self.assertFalse(self.store._pack_dir(pid).exists())


class TestRecovery(StoreCase):
    def test_orphan_pack_without_manifest_removed(self):
        d = self.store.packs_dir / "orphan"
        d.mkdir()
        (d / seg_name(0)).write_bytes(b"junk")
        store2 = PackStore(self.root).open()
        self.assertFalse(d.exists())

    def test_segments_without_ref_removed(self):
        pid = self.put({"k": b"x"})
        # wipe catalog then reopen: pack unreferenced, should be collected
        for p in (self.root / "objects").rglob("*"):
            if p.is_file():
                p.unlink()
        PackStore(self.root).open()
        self.assertFalse(self.store._pack_dir(pid).exists())

    def test_tmp_swept(self):
        junk = self.store.tmp_dir / "junk.tmp"
        junk.write_bytes(b"x")
        PackStore(self.root).open()
        self.assertEqual(list(self.store.tmp_dir.iterdir()), [])

    def test_reader_survives_catalog_switch(self):
        p1 = self.put({"k": b"P" * 64})
        r = self.store.open_object("k")
        self.put({"k": b"Q" * 64})
        self.assertEqual(r.read(), b"P" * 64)
        # the reader still leases p1, so reclamation must refuse
        self.assertFalse(self.store.remove_pack(p1))
        r.close()
        self.assertTrue(self.store.remove_pack(p1))


if __name__ == "__main__":
    unittest.main()
