# SPDX-License-Identifier: AGPL-3.0-only
import copy
from datetime import timezone, timedelta
import hashlib

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from kapa_runtime.releases import layout_s as s
from kapa_runtime.releases.manifest import ManifestError
from kapa_runtime.storage.parquet import schema_for
from test_layout_s import candidate


def test_stable_overflow_hash_intervals(monkeypatch):
    original, _, observations = candidate()
    for p, rows in observations:
        base = rows[0]
        rows[:] = []
        for i in range(256):
            row = copy.deepcopy(base)
            row["fingerprint"] = hashlib.sha256(str(i).encode()).hexdigest()
            row["building_name"] = "".join(
                hashlib.sha256(f"{i}-{j}".encode()).hexdigest() for j in range(20)
            )
            rows.append(row)
        p["rows"] = p["files"][0]["rows"] = len(rows)
    ref, body, parts = s.make_pack("A", 2026, observations)
    template = {
        n: copy.deepcopy(v)
        for n, v in original.items()
        if n
        not in (
            "selection_files",
            "current_files",
            "release_packs",
            "routing",
            "current_digest",
            "withdrawn_observations",
        )
    }
    monkeypatch.setattr(s, "MAX_CURRENT", 40 * 1024)
    declared = [
        {n: p[n] for n in ("lawd_code", "deal_ymd", "service_id")} for p in parts
    ]
    m, payloads = s.build(template, parts, declared, [ref], {ref["path"]: body})
    assert len(m["current_files"]) > 2
    assert all(f["size"] <= 40 * 1024 for f in m["current_files"])
    repeated, repeated_payloads = s.build(
        template, parts, declared, [ref], {ref["path"]: body}, routing=m["routing"]
    )
    assert m == repeated and payloads == repeated_payloads
    for leaves in m["routing"].values():
        assert leaves[0] == "00"
        for i in range(256):
            assert max(leaf for leaf in leaves if leaf <= f"{i:02x}") in leaves


def test_current_logical_payload_budget_is_enforced(monkeypatch):
    m, payloads, _ = candidate()
    monkeypatch.setattr(s, "MAX_CURRENT_LOGICAL", 1)
    with pytest.raises(ValueError, match="payload limit"):
        s.verify(m, payloads.__getitem__)


def replace_current(m, payloads, rows, *, groups=None):
    ref = m["current_files"][0]
    sink = pa.BufferOutputStream()
    table = pa.Table.from_pylist(rows, schema=schema_for(s.DATA))
    pq.write_table(
        table, sink, compression="zstd", use_dictionary=False, row_group_size=groups
    )
    body = sink.getvalue().to_pybytes()
    payloads[ref["path"]] = body
    ref.update(sha256=hashlib.sha256(body).hexdigest(), size=len(body), rows=len(rows))


@pytest.mark.parametrize(
    "mutation", ["duplicate", "drop", "month", "producer", "service", "time", "value"]
)
def test_physical_hashes_alone_do_not_authorize_changed_current(mutation):
    m, payloads, _ = candidate()
    name = m["current_files"][0]["path"]
    rows = s._rows(payloads[name], name)[1]
    if mutation == "duplicate":
        rows += copy.deepcopy(rows)
    elif mutation == "drop":
        rows = []
    elif mutation == "month":
        rows[0]["deal_ymd"] = "202509"
    elif mutation == "producer":
        rows[0]["producer_release_id"] = "forged"
    elif mutation == "service":
        rows[0]["service_id"] = "molit-apartment-sale"
    elif mutation == "time":
        rows[0]["fetched_at"] += timedelta(microseconds=1)
    else:
        rows[0]["floor"] = 999
    replace_current(m, payloads, rows)
    with pytest.raises(ValueError):
        s.verify(m, payloads.__getitem__, archive=True)


def test_monthly_groups_use_requested_month_even_with_null_contract_date():
    m, _, observations = candidate()
    expanded = []
    for p, rows in observations:
        for month in ("202509", "202510"):
            part = copy.deepcopy(p)
            part["deal_ymd"] = month
            part["observation_id"] += "-" + month
            part["run_id"] += "-" + month
            part["files"][0]["path"] = part["files"][0]["path"].replace(
                "/contract_month=10/", "/contract_month=" + month[4:] + "/"
            )
            row = copy.deepcopy(rows[0])
            row.update(observation_id=part["observation_id"], contract_date=None)
            expanded.append((part, [row]))
    ref, body, parts = s.make_pack("A", 2026, expanded)
    m["batch_scope"]["declared_pairs"] = [
        dict(lawd_code="11110", deal_ymd=month) for month in ("202509", "202510")
    ]
    declared = [
        {n: p[n] for n in ("lawd_code", "deal_ymd", "service_id")} for p in parts
    ]
    result, payloads = s.build(m, parts, declared, [ref], {ref["path"]: body})
    for current in result["current_files"]:
        reader = pq.ParquetFile(pa.BufferReader(payloads[current["path"]]))
        assert reader.num_row_groups == 2
        assert [
            reader.read_row_group(i, columns=["deal_ymd"]).column(0).to_pylist()
            for i in range(2)
        ] == [["202509"], ["202510"]]


def test_s_multiset_digest_canonical_extra_and_timezone():
    m, payloads, _ = candidate()
    name = m["current_files"][0]["path"]
    row = s._rows(payloads[name], name)[1][0]
    p = s.resolve(m, payloads.__getitem__)["selected_partitions"][0]
    a, b = copy.deepcopy(row), copy.deepcopy(row)
    a["extra"] = '{"a":1,"z":2}'
    b["extra"] = '{ "z": 2, "a": 1 }'
    b["fetched_at"] = a["fetched_at"].astimezone(timezone(timedelta(hours=9)))
    assert s.canonical_row(a) == s.canonical_row(b)
    assert s.row_digest(p, [a, b]) == s.row_digest(p, [b, a])
    assert s.row_digest(p, [a, a]) != s.row_digest(p, [a])
    b["extra"] = '{"a":NaN}'
    with pytest.raises(ValueError):
        s.canonical_row(b)


def test_split_month_groups_still_check_duplicate_multiplicity():
    m, payloads, _ = candidate()
    name = m["current_files"][0]["path"]
    rows = s._rows(payloads[name], name)[1] * 2
    replace_current(m, payloads, rows, groups=1)
    with pytest.raises(ManifestError, match="row count mismatch"):
        s.verify(m, payloads.__getitem__)


def test_tombstones_never_resurrect_selection_or_packs():
    m, payloads, _ = candidate()
    m["withdrawn_observations"] = ["A-11110-rent"]
    with pytest.raises(ValueError, match="Selection observation mismatch"):
        s.verify(m, payloads.__getitem__, archive=True)


def test_declared_gap_is_not_a_forged_empty_observation():
    m, payloads, _ = candidate()
    ref = m["selection_files"][0]
    reader, rows = s._rows(payloads[ref["path"]], ref["path"])
    rows[0]["status"] = "not_collected"
    body = s._write(rows, selection=True)
    payloads[ref["path"]] = body
    ref.update(sha256=hashlib.sha256(body).hexdigest(), size=len(body))
    with pytest.raises(ValueError, match="Forged gap"):
        s.resolve(m, payloads.__getitem__)
