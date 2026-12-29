# SPDX-License-Identifier: AGPL-3.0-only
"""Local-only receipt staging for deferred S pairs under the StateStore lock."""

from .s_accumulation import admitted_evidence, queued_inputs
from .spool import Spool
from ..storage.acquisition import AcquisitionQueue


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
        evidence = admitted_evidence(store, descriptor)
        document = {
            "version": 1,
            "descriptor": descriptor,
            "observations": {
                item["partition"]["service_id"]: item["partition"]["observation_id"]
                for item in evidence
            },
        }
        entries.append(spool.put_document(document)["sha256"])
    if len(set(entries)) != len(entries):
        raise ValueError("duplicate deferred receipt")
    for digest in entries:
        queue.offer(digest)
    return tuple(entries)
