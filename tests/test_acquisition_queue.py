# SPDX-License-Identifier: AGPL-3.0-only
import sqlite3
from concurrent.futures import ThreadPoolExecutor

import pytest

from kapa_runtime.storage.acquisition import AcquisitionQueue

A, B, C, D, E = [x * 64 for x in "abcde"]


def test_delayed_publication(tmp_path):
    q = AcquisitionQueue(tmp_path)
    assert q.freeze(A, 1) == ()
    assert q.offer(B)
    assert q.freeze(A, 1) == (B,)
    other = AcquisitionQueue(tmp_path)
    assert other.offer(C)
    assert not other.offer(B)
    assert other.freeze(A, 60) == (B,)
    with pytest.raises(RuntimeError):
        other.freeze(D, 1)
    with pytest.raises(ValueError):
        q.record_verified(A, (C,), E)
    q.record_verified(A, (B,), E)
    other.record_verified(A, (B,), E)
    with pytest.raises(ValueError):
        other.record_verified(A, (B,), D)
    assert not other.offer(B)
    with pytest.raises(ValueError):
        other.freeze(A, 1)
    assert other.freeze(D, 1) == (C,)


def test_parallel_producers(tmp_path):
    q = AcquisitionQueue(tmp_path)
    values = [f"{i:064x}" for i in range(63)]
    with ThreadPoolExecutor(4) as pool:
        assert sum(pool.map(q.offer, values * 2)) == 63
    first = q.freeze(A, 60)
    assert len(first) == 60
    q.record_verified(A, first, E)
    second = q.freeze(B, 60)
    assert len(second) == 3 and set(first + second) == set(values)


def test_recover_failed_transaction(tmp_path):
    q = AcquisitionQueue(tmp_path)
    q.offer(B)
    with pytest.raises(sqlite3.IntegrityError), q._write() as db:
        db.execute("INSERT INTO batches(id) VALUES (?)", (A,))
        db.execute("INSERT INTO batches(id) VALUES (?)", (C,))
    assert AcquisitionQueue(tmp_path).freeze(C, 1) == (B,)
    with pytest.raises(ValueError):
        q.offer("bad")
    with pytest.raises(ValueError):
        q.freeze(A, 61)


def test_process_crash_does_not_leave_writer_lock(tmp_path):
    import subprocess
    import sys
    from pathlib import Path

    q = AcquisitionQueue(tmp_path)
    q.offer(B)
    program = """
import os, sys
from pathlib import Path
sys.path.insert(0, sys.argv[1])
from kapa_runtime.storage.acquisition import AcquisitionQueue
q = AcquisitionQueue(Path(sys.argv[2]))
with q._write() as db:
    db.execute("INSERT INTO batches(id) VALUES (?)", ("a"*64,))
    db.execute("UPDATE receipts SET batch=?", ("a"*64,))
    os._exit(42)
"""
    src = Path(__file__).absolute().parents[1] / "src"
    result = subprocess.run(
        [sys.executable, "-IB", "-c", program, str(src), str(tmp_path)],
        check=False,
        timeout=30,
    )
    assert result.returncode == 42
    assert AcquisitionQueue(tmp_path).freeze(C, 1) == (B,)
