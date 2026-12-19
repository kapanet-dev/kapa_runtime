# SPDX-License-Identifier: AGPL-3.0-only
"""Operator-only retirement of a verified rolled-back migration, never journal GC."""

import json

from .batch import _load
from .spool import Spool, inventory_digest
from ..storage.state import StateStore


def retire_layout_s_migration(
    settings, *, release_id, apply=False, dry_run=True, api=None
):
    from .. import pipeline as p

    p._id(release_id)
    with StateStore(settings.state_db) as store:
        store.migrate_jobs()
        p._require(
            store._connection.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='batch_publications'"
            ).fetchone(),
            "layout_s_retirement_not_eligible",
        )
        journal = _load(store, release_id)
        row = store._connection.execute(
            "SELECT state FROM collection_jobs WHERE job_id=?", (release_id,)
        ).fetchone()
        p._require(
            journal is not None
            and journal.get("migration")
            and (
                journal.get("rolled_back")
                or row
                and row[0] in ("blocked", "operator-review")
            ),
            "layout_s_retirement_not_eligible",
        )
        from .s_recovery import unresolved

        p._require(not unresolved(journal), "layout_s_unacknowledged_write")
        p._require(not store.pending_promotions(), "layout_s_restore_resume_required")
        p._require(
            p._read_manifest(settings.active_manifest)["schema_version"]
            == "kapa-runtime-release/2",
            "layout_s_v2_active_required",
        )
        spool = Spool(settings.state_db.parent / "publication-spool")
        verified, pins = [], []
        for phase in ("staging", "public"):
            writer = p._publisher(
                settings, api, staging=phase == "staging", read_only=True
            )
            p._require(
                journal[phase]["repo"] == writer.repo_id, "publication_target_changed"
            )
            entries = journal[phase + "_restore"]
            baseline = spool.replay(
                entries, inventory_digest(entries), writer, file_backed=True
            )
            head, _ = writer._head_tree()
            writer._verify_inventory(
                head, baseline, settings.cache_dir / "layout-s-retire"
            )
            tag_head = journal.get("tag_heads", {}).get(phase, journal[phase]["parent"])
            tags = writer.api.list_repo_refs(
                writer.repo_id, repo_type="dataset", token=writer._read_token
            ).tags
            matching = [tag for tag in tags if tag.name == "v2-final"]
            p._require(
                len(matching) == 1 and matching[0].target_commit == tag_head,
                "layout_s_tag_conflict",
            )
            info = writer.api.repo_info(
                writer.repo_id,
                repo_type="dataset",
                revision="refs/tags/v2-final",
                token=writer._read_token,
            )
            p._require(info.sha == tag_head, "layout_s_tag_conflict")
            writer._verify_inventory(
                tag_head, baseline, settings.cache_dir / "layout-s-retire-tag"
            )
            pins.append((writer, head))
            verified.append((writer.repo_id, head, tag_head, inventory_digest(entries)))
        if not apply:
            for writer, head in pins:
                writer._require_head(head)
            return dict(
                state="planned",
                dry_run=True,
                release_id=release_id,
                repositories=len(verified),
            )
        # Preserve the old journal as immutable audit evidence. The same original
        # v2-final head can be reused ONLY for its byte-identical verified restore.
        document = spool.put_document(journal)
        store._connection.execute(
            "CREATE TABLE IF NOT EXISTS layout_s_retired_jobs (job_id TEXT PRIMARY KEY,document TEXT NOT NULL)"
        )
        store._connection.execute(
            "CREATE TABLE IF NOT EXISTS layout_s_tag_reuse "
            "(repo_id TEXT,restored_head TEXT,tag_head TEXT,baseline_digest TEXT,PRIMARY KEY(repo_id,restored_head))"
        )
        store._connection.execute("BEGIN IMMEDIATE")
        try:
            for writer, head in pins:
                writer._require_head(head)
            release = store.get_release(release_id)
            if release and release["state"] in ("validated", "uploaded-candidate"):
                store.transition_release(
                    release_id,
                    "quarantined",
                    {"reason": "layout_s_migration_retired"},
                    _transaction=True,
                )
            store._connection.execute(
                "INSERT INTO layout_s_retired_jobs VALUES (?,?)",
                (release_id, json.dumps(document)),
            )
            store._connection.executemany(
                "INSERT OR REPLACE INTO layout_s_tag_reuse VALUES (?,?,?,?)", verified
            )
            store._connection.execute(
                "UPDATE collection_jobs SET state='retired' WHERE job_id=?",
                (release_id,),
            )
            store._connection.execute(
                "DELETE FROM batch_publications WHERE job_id=?", (release_id,)
            )
            store._connection.execute("COMMIT")
        except BaseException:
            store._connection.execute("ROLLBACK")
            raise
        return dict(state="retired", release_id=release_id)
