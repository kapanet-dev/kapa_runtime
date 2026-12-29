# SPDX-License-Identifier: AGPL-3.0-only
"""Local-only receipt staging for deferred S pairs under the StateStore lock."""

from contextlib import contextmanager
import json

from .hf import PublishError
from .s_accumulation import admitted_evidence, queued_inputs
from .spool import Spool
from ..storage.acquisition import AcquisitionQueue
from ..storage.state import StateStore


def _receipt(store, descriptor):
    evidence = admitted_evidence(store, descriptor)
    return {
        "version": 1,
        "descriptor": descriptor,
        "observations": {
            item["partition"]["service_id"]: item["partition"]["observation_id"]
            for item in evidence
        },
    }


def stage_deferred(store, directory):
    """Replay the authoritative FIFO after interruption, without granting admission.

    Use a dedicated queue per source ledger. The caller must retain the ledger
    and recheck the frozen set against it before publishing.
    """
    pending = queued_inputs(store)
    if not pending:
        return ()
    queue = AcquisitionQueue(directory)
    spool = Spool(queue.path.parent / "receipts")
    entries = []
    for descriptor in pending:
        document = _receipt(store, descriptor)
        entries.append(spool.put_document(document)["sha256"])
    if len(set(entries)) != len(entries):
        raise ValueError("duplicate deferred receipt")
    queue.offer_many(tuple(entries))
    return tuple(entries)


def recheck_deferred(store, directory, frozen):
    """Verify a frozen FIFO prefix under the StateStore lock and return its inputs."""
    ids = tuple(frozen)
    pending = queued_inputs(store)
    if not 1 <= len(ids) <= min(60, len(pending)) or len(set(ids)) != len(ids):
        raise ValueError("invalid deferred receipt batch")
    spool = Spool(directory / "receipts")
    inputs = tuple(pending[: len(ids)])
    for digest, descriptor in zip(ids, inputs, strict=True):
        # Match Spool.put_document exactly, without recreating missing objects.
        expected = json.dumps(
            _receipt(store, descriptor),
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        ).encode("utf-8")
        if spool.read({"sha256": digest, "size": len(expected)}) != expected:
            raise PublishError("Deferred receipt differs from ledger")
    return inputs


@contextmanager
def frozen_deferred(state_db, directory, batch, limit):
    """Hold the writer lock through local use. Retry with the same job digest.

    Use a dedicated directory per ledger. No publication or acknowledgement.
    """
    with StateStore(state_db) as store:
        staged = stage_deferred(store, directory)
        frozen = AcquisitionQueue(directory).freeze(batch, limit)
        if not frozen and staged:
            raise ValueError("missing deferred receipt batch")
        inputs = recheck_deferred(store, directory, frozen) if frozen else ()
        yield frozen, inputs
