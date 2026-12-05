"""Small durable-filesystem helpers.

Everything the store relies on for crash safety goes through this module:
atomic replace via temp-file + fsync + rename, explicit fsync of the
containing directory, and bounded reads.
"""

from __future__ import annotations

import json
import os
import tempfile
from pathlib import Path


def fsync_dir(path: str | os.PathLike[str]) -> None:
    """fsync a directory so a rename/unlink inside it is durable."""
    fd = os.open(os.fspath(path), os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def atomic_write_bytes(path: str | os.PathLike[str], data: bytes) -> None:
    """Write *data* atomically: readers see either the old or the new bytes."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=path.name + ".", suffix=".tmp")
    try:
        with os.fdopen(fd, "wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
        fsync_dir(path.parent)
    except BaseException:
        try:
            os.unlink(tmp)
        except FileNotFoundError:
            pass
        raise


def atomic_write_text(path: str | os.PathLike[str], text: str) -> None:
    atomic_write_bytes(path, text.encode("utf-8"))


def atomic_write_json(path: str | os.PathLike[str], obj: object) -> None:
    atomic_write_text(path, json.dumps(obj, sort_keys=True, separators=(",", ":")))


def read_json(path: str | os.PathLike[str], default: object = None) -> object:
    try:
        with open(path, "rb") as f:
            return json.load(f)
    except FileNotFoundError:
        return default


def read_bytes_up_to(path: Path, length: int) -> bytes:
    with open(path, "rb") as f:
        return f.read(length)


def dir_size(path: str | os.PathLike[str]) -> int:
    """Total bytes of all regular files under *path* (footprint metric)."""
    total = 0
    try:
        entries = os.scandir(path)
    except FileNotFoundError:
        return 0
    with entries:
        for entry in entries:
            if entry.is_dir(follow_symlinks=False):
                total += dir_size(entry.path)
            elif entry.is_file(follow_symlinks=False):
                try:
                    total += entry.stat(follow_symlinks=False).st_size
                except FileNotFoundError:
                    pass
    return total


def remove_tree(path: str | os.PathLike[str]) -> None:
    """rmtree that tolerates concurrent/partial removal."""
    import shutil

    shutil.rmtree(path, ignore_errors=True)
