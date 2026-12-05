"""Slow-reader + repack interactions, and a real subprocess kill recovery test.

These model the two hazards the prompt calls out:

* an online download that started before the repack must keep reading the
  old pack to completion even after the catalog switches to the new pack;
* a process that dies mid-repack must leave a store where every key still
  resolves after reopen.

The subprocess test really ``os._exit``s in the middle of a segmented
replace, so it exercises on-disk state rather than an in-process exception.
"""

import json
import os
import subprocess
import sys
import tempfile
import textwrap
import threading
import time
import unittest
from pathlib import Path

from packstore import strategies
from packstore.store import PackStore, PackWrite, seg_name, SEGMENT_SIZE


def build(store, mapping, seg=SEGMENT_SIZE, gen=None):
    g = gen or store.new_generation()
    pid = store.new_pack_id(g)
    pack = PackWrite(pid, g, segment_size=seg)
    for k, v in mapping.items():
        pack.add(k, v)
    store.write_pack(pack)
    store.publish_refs({k: pid for k in mapping})
    return pid


class TestSlowClient(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)

    def tearDown(self):
        self.tmp.cleanup()

    def test_slow_download_chunked(self):
        store = PackStore(self.root).open()
        payload = b"OLD!" + bytes(range(256)) * 300
        old = build(store, {"movie": payload}, seg=16 * 1024)

        reader = store.open_object("movie")
        from packstore.store import Cursor
        cursor = Cursor(reader, chunk=8 * 1024)
        got = [cursor.next_chunk()]
        # repack in the middle of the download (no crash)
        res = strategies.segmented_replace(store, ["movie"], segment_size=16 * 1024)
        self.assertTrue(res.ok)
        self.assertEqual(store.ref_of("movie"), res.pack_id)

        # the open download keeps streaming old bytes to completion
        total = sum(len(c) for c in got)
        while (chunk := cursor.next_chunk()) is not None:
            got.append(chunk)
            total += len(chunk)
        cursor.close()
        body = b"".join(got)
        self.assertEqual(body, payload)

        # old pack was protected by the lease throughout; after close it can go
        self.assertTrue(store.pack_is_referenced(res.pack_id))
        self.assertEqual(store.remove_pack(old), True)

    def test_release_then_collect_reclaims_old(self):
        store = PackStore(self.root).open()
        old = build(store, {"k": b"old" * 100}, seg=64)
        reader = store.open_object("k")
        build(store, {"k": b"new" * 100}, seg=64)
        report = store.collect()
        self.assertIn(old, report["blocked_leased"])
        reader.close()
        report = store.collect()
        self.assertEqual([r["pack"] for r in report["removed"]], [old])

    def test_concurrent_readers_one_lease_many(self):
        store = PackStore(self.root).open()
        pid = build(store, {"k": b"z" * 1000}, seg=500)
        rs = [store.open_object("k") for _ in range(5)]
        self.assertEqual(store.lease_count(pid), 5)
        self.assertFalse(store.remove_pack(pid))
        for r in rs[:-1]:
            r.close()
        self.assertEqual(store.lease_count(pid), 1)
        self.assertFalse(store.remove_pack(pid))
        rs[-1].close()
        self.assertEqual(store.lease_count(pid), 0)
        self.assertTrue(store.remove_pack(pid))


class TestSubprocessKill(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.script_dir = Path(tempfile.mkdtemp())   # scripts live outside data
        self.store = PackStore(self.root).open()
        self.mapping = {f"obj/{i}": (b"OLD!" + bytes([i]) * (4096 - 4)) for i in range(8)}
        build(self.store, self.mapping, seg=2048)

    def tearDown(self):
        import shutil
        self.tmp.cleanup()
        shutil.rmtree(self.script_dir, ignore_errors=True)

    def _run_child(self, phase):
        script = self.script_dir / "child.py"
        keys = list(self.mapping)
        code = textwrap.dedent(
            f"""
            import os, sys
            sys.path.insert(0, {str(Path(__file__).parent.parent.resolve())!r})
            from packstore.store import PackStore
            from packstore import strategies
            root = {str(self.root)!r}
            keys = {keys!r}
            store = PackStore(root).open()
            def hook(seen, info):
                if seen == {phase!r}:
                    os._exit(77)
            store.crash_hook = hook
            strategies.segmented_replace(store, keys, segment_size=2048)
            """
        )
        script.write_text(code)
        env = {"PYTHONPATH": str(Path(__file__).parent.parent.resolve())}
        proc = subprocess.run(
            [sys.executable, "-I", str(script)],
            env=env, capture_output=True, text=True, timeout=30,
        )
        return proc.returncode, proc.stderr

    def test_real_kill_mid_segment_then_recover(self):
        before = {k: self.store.ref_of(k) for k in self.mapping}
        rc, err = self._run_child("segment:1")
        self.assertEqual(rc, 77, err)
        recovered = PackStore(self.root).open()
        for key, size in ((k, len(v)) for k, v in self.mapping.items()):
            r = recovered.open_object(key)
            self.assertIsNotNone(r, key)
            data = r.read()
            r.close()
            self.assertEqual(len(data), size)
            self.assertIn(data[:4], (b"OLD!", b"NEW!"), key)

    def test_real_kill_mid_switch_then_recover(self):
        rc, err = self._run_child("switch:1")
        self.assertEqual(rc, 77, err)
        recovered = PackStore(self.root).open()
        for key, size in ((k, len(v)) for k, v in self.mapping.items()):
            r = recovered.open_object(key)
            self.assertIsNotNone(r, key)
            data = r.read()
            r.close()
            self.assertEqual(len(data), size)
            self.assertIn(data[:4], (b"OLD!", b"NEW!"), key)


if __name__ == "__main__":
    unittest.main()
