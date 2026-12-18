# SPDX-License-Identifier: AGPL-3.0-only
"""서울 아파트 거래사례 비교표: 모든 데이터·판본·판단은 합성입니다."""

from copy import deepcopy
import csv
from dataclasses import asdict
from io import StringIO
import json

import pytest

from kapa_runtime.comparables import ComparisonError, render_comparison
from kapa_runtime.models import TransactionRecord


@pytest.fixture
def 합성_page():
    observed = "2026-12-01T02:00:00+00:00"
    row = asdict(
        TransactionRecord(
            observation_id="synthetic-observation",
            record_version_id="d" * 64,
            fingerprint="f" * 64,
            asset_type="apartment",
            transaction_type="sale",
            contract_date="2025-10-02",
            lawd_code="11110",
            address_original=None,
            address_visibility="partial",
            building_name="합성 단지",
            area_type="exclusive",
            area_m2="84.9900",
            source_price="82,000",
            source_price_unit="10k-KRW",
            price_krw=820_000_000,
            floor=9,
            build_year=2007,
            cancellation_status=None,
            cancellation_date=None,
            first_seen_at=observed,
            last_seen_at=observed,
            source_payload_ref="synthetic-observation#page=1&item=1",
        )
    )
    refs = [{"repo_id": "synthetic/synthetic-data", "commit_sha": "b" * 40}]
    return {
        "schema_version": "kapa-runtime-mcp/1",
        "request_id": "합성-요청",
        "status": "ok",
        "data": {
            "rows": [
                row,
                {**row, "record_version_id": "c" * 64, "price_krw": 510_000_000},
            ],
            "total": 2,
        },
        "provenance": {
            "release_id": "synthetic-release",
            "manifest_sha256": "a" * 64,
            "hugging_face_revisions": refs,
        },
        "snapshot_refs": deepcopy(refs),
        "partition_provenance": [],
        "partition_provenance_summary": {},
        "excluded": {"count": 1, "reason": "cancelled"},
        "coverage": {
            "release": {
                "services": ["molit-apartment-sale"],
                "lawd_code": "11110",
                "deal_ymd": "202510",
                "complete": True,
            },
            "query": {
                "scope": "snapshot-present-records",
                "lawd_codes": ["11110"],
                "months": ["2025-10"],
            },
        },
        "verification": {
            "complete": True,
            "hashes_verified": True,
            "rows_verified": True,
            "scope": "full-current-inventory-pre-post",
            "archive_checked": False,
            "files_checked": 1,
        },
        "warnings": ["합성 조회 경고"],
        "limitations": ["합성 조회 한계"],
        "unresolved_gaps": ["합성 미수집 구간"],
        "next_cursor": None,
        "observed_at": observed,
        "legal_verified": False,
    }


def _choices(*items):
    return [
        {"record_version_id": char * 64, "decision": choice, "reason": reason, **notes}
        for char, choice, reason, notes in items
    ]


def _csv(table):
    return list(csv.DictReader(StringIO(table, newline="")))


def test_renders_only_user_decisions_in_input_order(합성_page):
    choices = _choices(
        (
            "d",
            "배제",
            "합성: 특수 거래 여부 확인 불가",
            {"notes": "재조회 | 기록\n예정"},
        )
    )
    markdown = render_comparison(합성_page, choices)
    assert r"`재조회 \| 기록 예정`" in markdown
    assert "84.9900" in markdown and "미결정" in markdown
    assert (
        "합성 미수집 구간" in markdown and "2025-10 일부 자치구 누락 사례" in markdown
    )
    records = _csv(render_comparison(합성_page, choices, output_format="csv"))
    rows = [r for r in records if r["구분"] == "후보"]
    assert [r["레코드 ID"] for r in rows] == ["d" * 64, "c" * 64]
    assert [r["거래금액(원)"] for r in rows] == ["820000000", "510000000"]
    assert [r["사용자 판단"] for r in rows] == ["배제", "미결정"]
    assert rows[0]["메모"] == "재조회 | 기록\n예정"
    assert rows[1]["사유"] == rows[1]["메모"] == rows[1]["수집 시각"] == ""
    assert rows[0]["HF 판본"] == "synthetic/synthetic-data@" + "b" * 40
    assert rows[0]["최초 관측 시각"] == "2026-12-01T02:00:00+00:00"
    assert set(합성_page["data"]["rows"][0]) == set(합성_page["data"]["rows"][1])


def test_partition_fields_are_matched_by_observation_service_district_and_month(
    합성_page,
):
    p = {
        "service_id": "molit-apartment-sale",
        "lawd_code": "11110",
        "deal_ymd": "202510",
        "producer_release_id": "synthetic-producer",
        "origin_digest": "9" * 64,
        "observation_id": "synthetic-observation",
        "run_id": "synthetic-run",
        "fetched_at": "2026-12-01T01:00:00+00:00",
        "status": "success",
        "evidence_digest": "e" * 64,
        "previous_observation": {
            "observation_id": "synthetic-previous",
            "producer_release_id": "synthetic-previous-release",
            "digest": "f" * 64,
        },
    }
    scope = {"scope": "digest-bound-exact-sets", "details": "합성 exact coverage"}
    합성_page.update(
        partition_provenance=[p],
        partition_provenance_summary={"total": 2, "limit": 1, "truncated": True},
        coverage={"release": scope, "query": scope.copy()},
    )
    current_release = 합성_page["provenance"]["release_id"]
    for producer, digest in ((current_release, "9" * 64), ("synthetic-producer", None)):
        page = deepcopy(합성_page)
        page["partition_provenance"][0].update(
            producer_release_id=producer, origin_digest=digest
        )
        with pytest.raises(
            ComparisonError, match=r"partition_provenance\.origin_digest"
        ):
            render_comparison(page, [])
    page = deepcopy(합성_page)
    page["partition_provenance"][0].update(
        producer_release_id=current_release, origin_digest=None
    )
    page["partition_provenance_summary"].update(total=1, truncated=False)
    assert "synthetic-run" in render_comparison(page, [])

    합성_page["data"]["rows"][1]["lawd_code"] = "11140"
    choices = _choices(
        ("c", "보류", "합성: 수집 시각 확인 필요", {}),
        ("d", "채택", "합성: 조건 확인", {}),
    )
    records = _csv(render_comparison(합성_page, choices, output_format="csv"))
    rows = [r for r in records if r["구분"] == "후보"]
    assert [r["사용자 판단"] for r in rows] == ["채택", "보류"]
    assert [r["수집 실행 ID"] for r in rows] == ["synthetic-run", ""]
    assert [r["수집 시각"] for r in rows] == ["2026-12-01T01:00:00+00:00", ""]
    assert rows[0]["수집 근거 SHA-256"] == "e" * 64
    assert rows[0]["이전 관측 ID"] == "synthetic-previous"
    assert any("일부만" in r["조회 내용"] for r in records)
    compact = render_comparison(합성_page, choices)
    wide = [
        line[2:-2].split(" | ")
        for line in render_comparison(합성_page, choices, detail="full").splitlines()
        if line.startswith("| ")
    ]
    first_wide_row = dict(zip(wide[0], wide[2], strict=True))
    expected_provenance = {
        "제공기관·출처": "국토교통부 / 공공데이터포털",
        "서비스 ID": p["service_id"],
        "관측 ID": p["observation_id"],
        "원자료 참조": 합성_page["data"]["rows"][0]["source_payload_ref"],
        "최초 관측 시각": 합성_page["data"]["rows"][0]["first_seen_at"],
        "최종 관측 시각": 합성_page["data"]["rows"][0]["last_seen_at"],
        "수집 시각": p["fetched_at"],
        "수집 실행 ID": p["run_id"],
        "관측 생산 릴리스": p["producer_release_id"],
        "수집 상태": p["status"],
        "수집 근거 SHA-256": p["evidence_digest"],
        "수집 대상 월": p["deal_ymd"],
        "관측 생산 근거 SHA-256": p["origin_digest"],
        "이전 관측 ID": p["previous_observation"]["observation_id"],
        "이전 관측 생산 릴리스": p["previous_observation"]["producer_release_id"],
        "이전 관측 근거 SHA-256": p["previous_observation"]["digest"],
        "스냅샷 릴리스": 합성_page["provenance"]["release_id"],
        "매니페스트 SHA-256": "a" * 64,
        "HF 판본": "synthetic/synthetic-data@" + "b" * 40,
    }
    for label, value in expected_provenance.items():
        assert rows[0][label] == value
        assert first_wide_row[label] == f"`{value}`"
        assert f"- **{label}**: `{value}`" in compact

    # Without a contract month, a truncated provenance list cannot identify the partition.
    합성_page["data"]["rows"][0]["contract_date"] = None
    records = _csv(render_comparison(합성_page, choices, output_format="csv"))
    assert next(r for r in records if r["구분"] == "후보")["수집 실행 ID"] == ""

    # Every header is still attributable to a particular row, even if a result was truncated.
    for replacement in (
        {"status": "zero"},
        {"observation_id": "synthetic-wrong"},
        {"deal_ymd": "202511"},
    ):
        page = deepcopy(합성_page)
        page["data"]["rows"][0]["contract_date"] = "2025-10-02"
        page["partition_provenance"][0].update(replacement)
        with pytest.raises(ComparisonError, match="partition_provenance"):
            render_comparison(page, [])
    page = deepcopy(합성_page)
    page["partition_provenance_summary"] = {"total": 1, "limit": 1, "truncated": False}
    with pytest.raises(ComparisonError, match="partition_provenance"):
        render_comparison(page, [])

    markdown = render_comparison(합성_page, choices)
    assert f"### 1. `{'d' * 12}`" in markdown and "수집 정보**: 미확인" in markdown

    # When both partitions are listed, verify the complete mapping and keep the full row provenance.
    합성_page["partition_provenance"].append(
        {**p, "lawd_code": "11140", "run_id": "synthetic-other"}
    )
    합성_page["partition_provenance_summary"].update(limit=2, truncated=False)
    markdown = render_comparison(합성_page, choices)
    assert "수집 실행 ID**: `synthetic-run`" in markdown
    assert "수집 실행 ID**: `synthetic-other`" in markdown
    assert f"이전 관측 근거 SHA-256**: `{'f' * 64}`" in markdown
    # A snapshot cannot list two current owners of the same service/district/month.
    합성_page["partition_provenance"][1].update(
        lawd_code="11110", observation_id="synthetic-other-owner"
    )
    with pytest.raises(ComparisonError, match="중복 파티션"):
        render_comparison(합성_page, [])


def test_empty_and_partial_results_keep_caveats_in_both_formats(합성_page):
    for output_format in ("markdown", "csv"):
        page = deepcopy(합성_page)
        page["data"]["total"] = 5
        page["next_cursor"] = "synthetic-opaque-cursor"
        assert "조회 결과 일부" in render_comparison(
            page, [], output_format=output_format
        )
        page.update(data={"rows": [], "total": 0}, status="no_data", next_cursor=None)
        table = render_comparison(page, [], output_format=output_format)
        for expected in (
            "0행은 거래가 없었다는 뜻이 아닙니다",
            "최신 수록 월은 잠정치",
            "2025-10 일부 자치구 누락 사례가 있었음(판본별로 다름)",
            "현재 ACTIVE 스냅샷",
            "저장한 조회 응답과 같은지",
            "synthetic-release",
        ):
            assert expected in table
        assert "19개 구" not in table and "21개 구" not in table
        assert "provenance.manifest" in table
        if output_format == "csv":
            assert {r["구분"] for r in _csv(table)} == {"조회 정보"}
    합성_page["data"]["total"] = 3  # Last page still is not the full query.
    assert "조회 결과 일부" in render_comparison(합성_page, [])


@pytest.mark.parametrize(
    "bad",
    [
        {"record_version_id": "x" * 64, "decision": "채택", "reason": "합성"},
        {"record_version_id": "d" * 64, "decision": "미결정", "reason": "합성"},
        {"record_version_id": "d" * 64, "decision": "배제", "reason": " \t\n"},
        {"record_version_id": "d" * 64, "decision": "채택", "reason": 5},
        {
            "record_version_id": "d" * 64,
            "decision": "보류",
            "reason": "합성",
            "notes": None,
        },
        {
            "record_version_id": "d" * 64,
            "decision": "보류",
            "reason": "합성",
            "unknown": "합성",
        },
    ],
)
def test_rejects_invalid_decisions(합성_page, bad):
    with pytest.raises(ComparisonError):
        render_comparison(합성_page, [bad])


def test_duplicate_record_ids_require_ref_and_do_not_spread_a_decision(합성_page):
    rows = 합성_page["data"]["rows"]
    first_ref = rows[0]["source_payload_ref"]
    second_ref = first_ref.replace("item=1", "item=2")
    decisions = _choices(("d", "채택", "합성", {}))
    with pytest.raises(ComparisonError, match="중복 판단"):
        render_comparison(
            합성_page, [*decisions, {**decisions[0], "source_payload_ref": first_ref}]
        )
    rows.insert(1, {**rows[0], "source_payload_ref": second_ref})
    합성_page["data"]["total"] = 3
    with pytest.raises(ComparisonError, match="같은 레코드 ID가 여러 행"):
        render_comparison(합성_page, decisions)
    with pytest.raises(ComparisonError, match="해당하는 원자료 참조가 아닙니다"):
        render_comparison(
            합성_page, [{**decisions[0], "source_payload_ref": "synthetic-wrong"}]
        )
    decisions[0]["source_payload_ref"] = second_ref
    candidates = [
        r
        for r in _csv(render_comparison(합성_page, decisions, output_format="csv"))
        if r["구분"] == "후보"
    ]
    assert [r["사용자 판단"] for r in candidates] == ["미결정", "채택", "미결정"]
    assert [r["원자료 참조"] for r in candidates[:2]] == [first_ref, second_ref]
    markdown = render_comparison(합성_page, decisions)
    assert f"| 1 | `{'d' * 12} / page=1&item=1` |" in markdown
    assert f"| 2 | `{'d' * 12} / page=1&item=2` |" in markdown
    rows[1]["source_payload_ref"] = first_ref
    with pytest.raises(ComparisonError, match="모두 중복"):
        render_comparison(합성_page, [])


@pytest.mark.parametrize(
    "ref",
    [
        "synthetic-other#page=1&item=1",
        "synthetic-observation",
        "synthetic-observation#page=1&item=0",
    ],
)
def test_source_payload_ref_requires_the_native_owner_and_locator(합성_page, ref):
    합성_page["data"]["rows"][0]["source_payload_ref"] = ref
    with pytest.raises(ComparisonError, match=r"data\.rows\[0\]\.source_payload_ref"):
        render_comparison(합성_page, [])


def test_legacy_unknown_extras_get_one_fixed_warning_without_echo(합성_page):
    for row in 합성_page["data"]["rows"]:
        row["extra"] = {"synthetic-unexported-key": "synthetic-unexported-value"}
    for output_format in ("markdown", "csv"):
        table = render_comparison(합성_page, [], output_format=output_format)
        assert table.count("원자료 확장 필드 일부 생략") == 1
        assert "synthetic-unexported" not in table
    # Current allowlisted values still have their original type contract.
    row["extra"] = {"dealingGbn": False}
    with pytest.raises(ComparisonError, match="extra"):
        render_comparison(합성_page, [])


def test_compact_markdown_keeps_claims_once_and_keys_the_row_details(합성_page):
    compact = render_comparison(합성_page, [])
    table, detail = compact.split("## 후보별 출처 상세")
    assert "| 순번 | 키 | 단지명 | 제공 주소 |" in table
    assert "| 거래금액(원) | 보증금(원) | 월세(원) |" in table
    assert "| 매니페스트 SHA-256 |" not in table
    assert "synthetic-release" in table and "synthetic-release" not in detail
    assert table.count("미결정") == 2
    assert f"### 1. `{'d' * 12}`" in detail and f"### 2. `{'c' * 12}`" in detail
    assert "d" * 64 in detail and "`synthetic-observation#page=1&item=1`" in detail
    wide = render_comparison(합성_page, [], detail="full")
    assert "| 레코드 ID | 거래 유형 |" in wide and "| 매니페스트 SHA-256 |" in wide
    assert "## 후보별 출처 상세" not in wide
    assert render_comparison(합성_page, [], output_format="csv") == render_comparison(
        합성_page, [], output_format="csv", detail="full"
    )


@pytest.mark.parametrize(
    ("keys", "value"),
    [
        (("unexpected",), False),
        (("status",), "error"),
        (("legal_verified",), True),
        (("verification", "complete"), False),
        (("data", "rows", 0, "lawd_code"), "26110"),
        (("data", "rows", 0, "asset_type"), "land"),
        (("data", "rows", 0, "area_m2"), 84.99),
        (("data", "rows", 0, "price_krw"), True),
        (("data", "rows", 0, "contract_date"), "2025-02-29"),
        (("data", "rows", 0, "first_seen_at"), "2026-12-01T01:00:00"),
        (("data", "rows", 0, "extra"), "합성 객체가 아님"),
        (("data", "rows", 0, "unknown"), 123),
        (("coverage", "query", "unknown"), 123),
        (("provenance", "hugging_face_revisions", 0, "unknown"), 123),
    ],
)
def test_rejects_out_of_scope_invalid_or_unknown_fields(합성_page, keys, value):
    target = 합성_page
    for key in keys[:-1]:
        target = target[key]
    target[keys[-1]] = value
    with pytest.raises(ComparisonError):
        render_comparison(합성_page, [])


def test_consumes_native_types_through_mcp_search_envelope(합성_page):
    from datetime import date, datetime
    from decimal import Decimal

    pytest.importorskip("mcp")
    from kapa_runtime.mcp.server import envelope
    from kapa_runtime.releases.manifest import build_manifest

    # 합성 레코드를 실제 MCP 직렬화 방식으로 저장한 결과를 읽는다.
    row = {
        **합성_page["data"]["rows"][0],
        "contract_date": date(2025, 10, 2),
        "area_m2": Decimal("84.9900"),
        "first_seen_at": datetime.fromisoformat(합성_page["observed_at"]),
        "extra": {"dealingGbn": "합성"},
    }
    manifest = build_manifest(
        release_id="synthetic-release",
        parser_version="synthetic/1",
        files=[],
        coverage=합성_page["coverage"]["release"],
        hugging_face_revisions=합성_page["snapshot_refs"],
    )
    result = {
        "rows": [row],
        "total": 1,
        "coverage": 합성_page["coverage"]["query"],
        "verification": 합성_page["verification"],
    }
    actual = envelope("ok", result, manifest=manifest, result=result)
    assert "84.9900" in render_comparison(actual, _choices(("d", "채택", "합성", {})))


def test_rent_values_stay_separate_and_nullable(합성_page):
    row = 합성_page["data"]["rows"][0]
    row.update(
        transaction_type="rent",
        price_krw=None,
        deposit_krw=10_000_000,
        monthly_rent_krw=0,
        extra={"useRRRight": "합성"},
    )
    table = _csv(render_comparison(합성_page, [], output_format="csv"))
    candidate = next(r for r in table if r["구분"] == "후보")
    assert (
        candidate["거래 유형"],
        candidate["거래금액(원)"],
        candidate["보증금(원)"],
        candidate["월세(원)"],
    ) == ("전월세", "", "10000000", "0")


def test_markdown_source_and_notes_are_literal_code_spans(합성_page):
    row = 합성_page["data"]["rows"][0]
    row.update(
        building_name="<img> [합성](https://example.invalid) |",
        address_original="//example.org/source",
    )
    합성_page["warnings"] = ["자료_https://example.org"]
    notes = "`자료_https://example.org` `` //example.org/source | 합성\r\n끝`"
    choices = _choices(("d", "채택", "  =1+1", {"notes": notes}))
    for detail in ("compact", "full"):
        markdown = render_comparison(합성_page, choices, detail=detail)
        assert (
            r"| `<img> [합성](https://example.invalid) \|` | `//example.org/source` |"
            in markdown
        )
        assert (
            r"| `   =1+1 ` | ``` `자료_https://example.org` `` //example.org/source \| 합성 끝` ``` |"
            in markdown
        )
        assert "- **조회 경고**: `자료_https://example.org`" in markdown


def test_csv_formulas_are_still_text(합성_page):
    choices = _choices(("d", "채택", "  =1+1", {"notes": "\t합성"}))
    table = _csv(render_comparison(합성_page, choices, output_format="csv"))
    candidate = next(r for r in table if r["구분"] == "후보")
    assert candidate["사유"] == "'  =1+1" and candidate["메모"] == "'\t합성"


@pytest.mark.parametrize("reason", ["​", "\t\n 　", "", "͸", "\ud800", "\u0085", "️"])
def test_reason_requires_a_letter_number_punctuation_or_symbol(합성_page, reason):
    with pytest.raises(ComparisonError, match=r"판단\[0\]\.reason"):
        render_comparison(합성_page, _choices(("d", "채택", reason, {})))


@pytest.mark.parametrize(
    "char",
    [
        chr(i)
        for i in (
            *range(0x202A, 0x202F),
            *range(0x2066, 0x206A),
            0x200B,
            0x200D,
            0xFEFF,
        )
    ],
)
def test_format_characters_are_rejected_even_inside_otherwise_valid_text(
    합성_page, char
):
    text = f"합{char}성"
    for reason, notes, field in (
        (text, {}, "reason"),
        ("합성", {"notes": text}, "notes"),
    ):
        with pytest.raises(ComparisonError, match=field):
            render_comparison(합성_page, _choices(("d", "채택", reason, notes)))
    합성_page["data"]["rows"][0]["building_name"] = text
    with pytest.raises(ComparisonError, match="building_name"):
        render_comparison(합성_page, [])


@pytest.mark.parametrize(
    "field",
    ["observation_id", "record_version_id", "fingerprint", "source_payload_ref"],
)
def test_all_required_record_text_uses_the_same_nonblank_rule(합성_page, field):
    합성_page["data"]["rows"][0][field] = "　͸"
    with pytest.raises(ComparisonError, match=field):
        render_comparison(합성_page, [])


def _cli_input(tmp_path, page):
    source = tmp_path / "synthetic-search.json"
    decisions = tmp_path / "synthetic-decisions.json"
    source.write_text(json.dumps(page, ensure_ascii=False), encoding="utf-8-sig")
    decisions.write_text("[]", encoding="utf-8")
    return [
        "compare-transactions",
        "--transactions",
        str(source),
        "--decisions",
        str(decisions),
    ], decisions


@pytest.mark.parametrize(("format_", "bom"), [("markdown", False), ("csv", True)])
def test_cli_uses_no_config_and_writes_new_utf8_file(
    합성_page, format_, bom, tmp_path, monkeypatch, capsys
):
    from kapa_runtime import cli

    def forbidden(*args, **kwargs):
        pytest.fail("합성 테스트: 운영 설정·자격증명·HF 초기화 금지")

    monkeypatch.setattr(cli.RuntimeSettings, "load", forbidden)
    monkeypatch.setattr(cli, "_quiet_hub", forbidden)
    monkeypatch.setattr(cli, "load_secret", forbidden)
    cmd, _ = _cli_input(tmp_path, 합성_page)
    output = tmp_path / "synthetic-table"
    args = [*cmd, "--format", format_, "--output", str(output)]
    assert cli.main(args) == 0
    assert capsys.readouterr().out == ""
    original = output.read_bytes()
    assert original.startswith(b"\xef\xbb\xbf") == bom
    assert "합성 단지" in original.decode("utf-8-sig")
    assert cli.main(args) == 1 and output.read_bytes() == original
    assert "파일이 이미 있습니다" in capsys.readouterr().err
    assert cli.main([*cmd, "--format", format_]) == 0
    stdout = capsys.readouterr().out
    assert not stdout.startswith("﻿")
    assert "합성 단지" in stdout
    if format_ == "markdown":
        assert "| 순번 | 키 |" in stdout
        assert cli.main([*cmd, "--detail", "full"]) == 0
        assert "| 매니페스트 SHA-256 |" in capsys.readouterr().out


@pytest.mark.parametrize(
    "invalid", ['[{"reason": "합성", "reason": "중복"}]', "[NaN]", "[Infinity]"]
)
def test_cli_rejects_invalid_json_without_creating_output(
    합성_page, tmp_path, capsys, invalid
):
    from kapa_runtime.cli import main

    cmd, decisions = _cli_input(tmp_path, 합성_page)
    decisions.write_text(invalid, encoding="utf-8")
    output = tmp_path / "synthetic-table.md"
    assert main([*cmd, "--output", str(output)]) == 2
    assert not output.exists()
    result = capsys.readouterr()
    assert result.out == "" and "판단 파일" in result.err
