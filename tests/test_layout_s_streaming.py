# SPDX-License-Identifier: AGPL-3.0-only
from datetime import date, datetime, timezone
from decimal import Decimal
import json
import subprocess
import sys

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from kapa_runtime.releases import layout_s as s
from kapa_runtime.releases.manifest import build_manifest, dumps_manifest
from kapa_runtime.releases.manifest_v2 import KEY
from kapa_runtime.releases.snapshot import materialize
from kapa_runtime.storage.parquet import schema_for
from kapa_runtime.storage.query import TransactionQuery
from test_layout_s import candidate
from test_manifest_v2 import partitions


def rows_for(part, count, *, width=0):
    # Exercise decoded byte limits with fewer, wider rows. Keep the padding in
    # a typed string: JSON serialization throughput is not the proof under test.
    padding = "x" * width
    for i in range(count):
        row = {f.name: None for f in schema_for("kapa-runtime-data/2")}
        row.update(
            observation_id=part["observation_id"],
            record_version_id=f"v{i:06d}",
            fingerprint=f"f{i:06d}",
            asset_type="apartment",
            transaction_type=part["service_id"].rsplit("-", 1)[1],
            contract_date=date(2025, 10, 1),
            lawd_code=part["lawd_code"],
            address_visibility="partial",
            first_seen_at=datetime(2026, 11, 12, tzinfo=timezone.utc),
            last_seen_at=datetime(2026, 11, 12, tzinfo=timezone.utc),
            match_status="unresolved",
            building_name=padding,
            extra=json.dumps({"i": i}),
            area_m2=Decimal("84.0000"),
        )
        yield row


def template(release="A"):
    result = build_manifest(
        release_id=release,
        state="validated",
        files=[],
        parser_version="parser/1",
        created_at="2026-11-12T00:00:00+09:00",
    )
    result.update(
        release_kind="migration",
        parent_snapshot={"release_id": "parent", "digest": "c" * 64},
        batch_scope={"declared_pairs": []},
    )
    return result


@pytest.mark.slow
def test_big_sido_month_splits_decoded_groups_not_observations():
    observations = []
    for code in (
        "11110",
        "11140",
        "11170",
        "11200",
        "11215",
        "11230",
        "11260",
        "11290",
        "11305",
        "11320",
    ):
        for part in partitions(region=code):
            count = 64 if part["service_id"].endswith("rent") else 1
            part["rows"] = part["files"][0]["rows"] = count
            observations.append((part, list(rows_for(part, count, width=32 * 1024))))
    ref, body, parts = s.make_pack("A", 2026, observations)
    manifest, payloads = s.build(
        template(),
        parts,
        [{n: p[n] for n in KEY} for p in parts],
        [ref],
        {ref["path"]: body},
    )
    rent = next(r for r in manifest["current_files"] if "/rent/" in r["path"])
    reader = pq.ParquetFile(pa.BufferReader(payloads[rent["path"]]))
    assert reader.num_row_groups > 1
    for i in range(reader.num_row_groups):
        group = reader.metadata.row_group(i)
        assert group.total_byte_size <= 32 * 1024 * 1024
        assert all(
            group.column(j).total_uncompressed_size <= 16 * 1024 * 1024
            for j in range(group.num_columns)
        )
        assert reader.read_row_group(i, columns=["deal_ymd"]).column(
            0
        ).unique().to_pylist() == ["202510"]
    assert sum(r["rows"] for r in manifest["current_files"]) == 650
    assert (
        s.verify(manifest, payloads.__getitem__, archive=True)["current_digest"]
        == manifest["current_digest"]
    )
    ref2, body2, parts2 = s.make_pack("A", 2026, observations)
    assert ref2 == ref and body2 == body and parts2 == parts


def test_s_queries_do_not_verify_unrelated_data_files(tmp_path, monkeypatch):
    manifest, payloads, _ = candidate()
    materialize(manifest, tmp_path / "snapshot", payloads.__getitem__, enabled=True)
    root = tmp_path / "snapshot"
    rent = next(r for r in manifest["current_files"] if "/rent/" in r["path"])
    (root / rent["path"]).write_bytes(b"corrupt unrelated file")
    query = TransactionQuery(root, data_schema_version=s.DATA, manifest=manifest)
    result = query.search({"transaction_type": "sale"})
    assert result["total"] == 1 and result["verification"]["files_checked"] == 1
    with pytest.raises(ValueError):
        query.search({"transaction_type": "rent"})


@pytest.mark.slow
def test_current_over_256_mib_has_bounded_streaming_rss(tmp_path, capsys):
    packs, payloads, selected = [], {}, []
    canonical_total = 0
    bindings = {}
    for index in range(16):
        producer = f"producer-{index:02d}"
        code = f"{11 + index:02d}110"
        observations = []
        for part in partitions(producer, region=code):
            count = 512 if part["service_id"].endswith("rent") else 1
            part["rows"] = part["files"][0]["rows"] = count
            observations.append((part, list(rows_for(part, count, width=32 * 1024))))
        ref, body, parts = s.make_pack(producer, 2026, observations)
        packs.append(ref)
        payloads[ref["path"]] = body
        bindings[producer] = "c" * 64
        for p in parts:
            p["origin_digest"] = bindings[producer]
        selected.extend(parts)
        # Exact canonical rows, not encoded/compressed sizes, cross the old guard.
        canonical_total += sum(
            len(s.canonical_row(row)) for row in s._rows(body, ref["path"])[1]
        )
    assert canonical_total > 256 * 1024 * 1024
    root_template = template("view")
    root_template["quality"]["producer_bindings"] = bindings
    manifest, payloads = s.build(
        root_template,
        selected,
        [{n: p[n] for n in KEY} for p in selected],
        packs,
        payloads,
    )
    root = tmp_path / "snapshot"
    materialize(manifest, root, payloads.__getitem__, enabled=True)
    manifest_path = tmp_path / "root.json"
    manifest_path.write_text(dumps_manifest(manifest), encoding="utf-8")
    code = """import ctypes, json, os, sys
from pathlib import Path
from kapa_runtime.releases.manifest import loads_manifest
from kapa_runtime.releases import layout_s as s
if os.name == 'nt':
    class PMC(ctypes.Structure):
        _fields_ = [('cb', ctypes.c_ulong), ('faults', ctypes.c_ulong)] + [(n, ctypes.c_size_t) for n in
            ('peak', 'working', 'peak_paged', 'paged', 'peak_nonpaged', 'nonpaged', 'pagefile', 'peak_pagefile')]
    def peak():
        counters = PMC(); counters.cb = ctypes.sizeof(counters)
        kernel = ctypes.windll.kernel32; kernel.GetCurrentProcess.restype = ctypes.c_void_p
        assert ctypes.windll.psapi.GetProcessMemoryInfo(ctypes.c_void_p(kernel.GetCurrentProcess()), ctypes.byref(counters), counters.cb)
        return counters.peak
else:
    import resource
    def peak():
        value = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        return value if sys.platform == 'darwin' else value * 1024
manifest = loads_manifest(Path(sys.argv[1]).read_text(encoding='utf-8'))
root = Path(sys.argv[2])
before = peak()
s.verify(manifest, lambda name: root / name)
growth = peak() - before
print(json.dumps({'rss_growth_bytes': growth, 'files': len(manifest['current_files'])}))
assert growth < 96 * 1024 * 1024, growth
"""
    result = subprocess.run(
        [sys.executable, "-I", "-B", "-c", code, str(manifest_path), str(root)],
        capture_output=True,
        text=True,
        timeout=600,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    with capsys.disabled():
        print(
            "S_STREAMING_SCALE="
            + result.stdout.strip()
            + "; canonical_bytes="
            + str(canonical_total)
        )
