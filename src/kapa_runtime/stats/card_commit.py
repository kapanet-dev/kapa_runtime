# SPDX-License-Identifier: AGPL-3.0-only
"""Finish a missing card commit from a verified first commit, without collecting.

The caller supplies read_at(repo, sha, path) and commit(repo, files, *, parent_commit).
There is intentionally no credential discovery, Hub writer, retry, or CLI for publication.
The operator must first verify the data commit, its tree and the target visibility.
"""

import csv
from hashlib import sha256
import io

from ..releases.manifest import same_historical_hf_repo_id
from . import market, rone, rone_tables
from .common import full_sha
from .rone_collect import TABLES, Invalid, json_bytes, json_doc, window
from .rone_land import LAND_TABLES


MARKET = "kapanet-dev/kapa-market-stats"
RONE = "kapanet-dev/rone-stats"


def _rone_cards(read, sha):
    manifest = json_doc(read("manifests/release.json").decode("utf-8"))
    schema = manifest["schema_version"]
    with_tables = schema == rone.SCHEMA_TABLES
    with_land = schema == rone.SCHEMA_LAND or (
        with_tables and "land" in manifest.get("snapshots", {})
    )
    if (
        not same_historical_hf_repo_id(manifest["dataset"], RONE)
        or schema not in (rone.SCHEMA, rone.SCHEMA_LAND, rone.SCHEMA_TABLES)
        or manifest["format"] != "parquet"
    ):
        raise ValueError("unexpected_rone_release")
    entries = {entry["path"]: entry for entry in manifest["files"]}
    land_ids = list(LAND_TABLES) if with_land else []
    metadata = read("metadata/tables.json")
    if (
        "metadata/tables.json" not in entries
        or entries["metadata/tables.json"]["sha256"] != sha256(metadata).hexdigest()
    ):
        raise ValueError("metadata_digest_mismatch")
    tables = json_doc(metadata.decode("utf-8"))["tables"]
    more_ids = (
        [t for t in tables if t not in TABLES and t not in land_ids]
        if with_tables
        else []
    )
    if with_tables and (
        not more_ids or not set(more_ids) <= set(rone_tables.TABLE_SPECS)
    ):
        raise ValueError("unexpected_rone_inventory")
    expected = {
        "metadata/tables.json",
        "README.md",
        *(f"data/{t}/current.parquet" for t in (*TABLES, *land_ids, *more_ids)),
    }
    if set(entries) != expected or len(entries) != len(manifest["files"]):
        raise ValueError("unexpected_rone_inventory")
    if set(tables) != {*TABLES, *land_ids, *more_ids}:
        raise ValueError("unexpected_rone_inventory")
    land = {t: tables.pop(t) for t in land_ids} or None
    more = {t: tables.pop(t) for t in more_ids} or None
    weeks = window(entries["README.md"]["period_end"])
    if weeks[0] != entries["README.md"]["period_start"]:
        raise ValueError("invalid_window")
    args = tables, manifest["release_id"], weeks, manifest["format"]
    extra = {"land": land} if with_land else {}
    if with_tables:
        extra = {
            **({"land": land, "land_card": 2} if with_land else {}),
            "tables_more": more,
        }
    # Select only a known template with the original namespace and manifest digest.
    # The caller also checks the complete card bytes at the pinned first commit.
    original_namespace = manifest["dataset"].split("/")[0]
    entry = entries["README.md"]
    editions = (
        rone.TABLES_CARD_EDITIONS
        if with_tables
        else rone.LAND_CARD_EDITIONS
        if with_land
        else rone.WEEKLY_CARD_EDITIONS
    )
    for edition in editions:
        if edition["namespace"] != original_namespace:
            continue
        try:
            before = rone.card(*args, **extra, **edition).encode("utf-8")
        except Invalid:
            continue  # This edition needs metadata the original commit does not have (older edition).
        if entry["sha256"] == sha256(before).hexdigest():
            after = rone.card(*args, sha, **extra, **edition).encode("utf-8")
            entry["sha256"] = sha256(after).hexdigest()
            return before, {
                "README.md": after,
                "manifests/release.json": json_bytes(manifest),
            }
    raise ValueError("card_digest_mismatch")


def _market_cards(read, sha):
    report = market.metadata(read("provenance.json"))
    source = full_sha(report["source_revision"])
    # Only release metadata from the original pin is needed for coverage and fetched_at.
    release, selected, coverage = market.load_selection(source)
    if release != report["source_release"]:
        raise ValueError("source_release_mismatch")
    reader = csv.reader(
        io.StringIO(read("monthly_gu_sale.csv").decode("utf-8"), newline="")
    )
    if tuple(next(reader)) != market.SALE:
        raise ValueError("invalid_sale_header")
    end = max(m for m, _, _ in coverage["declared"])
    period = f"{end[:4]}-{end[4:]}"
    counts = report["output_csv_rows"]
    original = read("README.md")
    if market.national_summary(coverage):
        national_args = source, release, coverage, counts, period
        if market.national_card(*national_args) != original:
            raise ValueError("not_the_expected_first_commit_card")
        return {"README.md": market.national_card(*national_args, sha)}

    args = source, release, selected, list(reader), counts, period
    # Market's provenance has no original target ID. Select a known template
    # only by matching the complete bytes of the card at the data commit.
    for edition in market.MARKET_CARD_EDITIONS:
        if market.readme_bytes(*args, **edition) == original:
            return {"README.md": market.readme_bytes(*args, sha, **edition)}
    raise ValueError("not_the_expected_first_commit_card")


def finish_card_commit(repo, data_revision, *, read_at, commit):
    """Complete phase two only. A conflict/ambiguous result propagates; never rebase."""
    sha = full_sha(data_revision)
    rone_recovery = same_historical_hf_repo_id(repo, RONE)
    if not same_historical_hf_repo_id(repo, MARKET) and not rone_recovery:
        raise ValueError("unexpected_stats_dataset")

    def read(path):
        return read_at(repo, sha, path)

    if rone_recovery:
        before, patch = _rone_cards(read, sha)
        if read("README.md") != before:
            raise ValueError("not_the_expected_first_commit_card")
    else:
        patch = _market_cards(read, sha)
    return commit(repo, patch, parent_commit=sha)
