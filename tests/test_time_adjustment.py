# SPDX-License-Identifier: AGPL-3.0-only
"""시점수정 계산표: 지수, 사례, 판본, 날짜는 모두 합성 자료다."""

import codecs
import csv
from decimal import Inexact, localcontext
from io import StringIO
import json

import pytest

from kapa_runtime.comparables import ComparisonError
from kapa_runtime.time_adjustment import render_time_adjustment


@pytest.fixture
def 합성():
    return {
        "reference_period": "2026-03",
        "asset_category": "집합건물",
        "index": {
            "name": "합성 아파트 매매가격지수",
            "category": "아파트 매매가격지수",
            "source": "합성 출처",
            "publisher": "합성 기관",
            "table": "합성 표 / 합성 지역",
            "unit": "지수",
            "base_period": "2026-01=100",
            "retrieved_on": "2026-03-12",
            "revision": "합성 판본 A",
            "granularity": "monthly",
        },
        "cases": [
            {"id": "합성-A", "period": "2026-02"},
            {"id": "합성-B", "period": "2026-01"},
        ],
        "series": [
            {"period": "2026-03", "value": "0102.00"},
            {"period": "2026-01", "value": "100"},
            {"period": "2026-02", "value": "101.0", "base_period": "2026-01=100"},
        ],
    }


def _csv(data):
    report = render_time_adjustment(data, output_format="csv")
    records = list(csv.DictReader(StringIO(report.table, newline="")))
    return (
        report,
        [(r["항목"], r["내용"]) for r in records if r["구분"] == "계산 정보"],
        [r for r in records if r["구분"] == "사례"],
    )


def test_monthly_preserves_tokens_case_order_and_evidence(합성):
    report, details, rows = _csv(합성)
    assert not report.has_holds
    assert [r["사례 ID"] for r in rows] == ["합성-A", "합성-B"]
    assert [r["비율"] for r in rows] == ["1.00990099", "1.02000000"]
    assert [r["사례값"] for r in rows] == ["101.0", "100"]
    assert all(r["기준값"] == "0102.00" and r["상태"] == "계산" for r in rows)
    assert ("산식", "기준시점 지수값 ÷ 사례시점 지수값") in details
    assert (
        "유의사항",
        "법적 검증 아님 / 적용 지수의 적정성은 감정평가사 판단",
    ) in details
    assert ("판본", "합성 판본 A") in details
    markdown = render_time_adjustment(합성).table
    assert "ROUND_HALF_UP" in markdown and "중간 반올림 없음" in markdown
    assert (
        "| `합성-A` | `2026-03` | `0102.00` | `2026-02` | `101.0` | `1.00990099` |"
        in markdown
    )


def test_iso_week_across_year_boundary(합성):
    합성.update(
        reference_period="202101",
        cases=[{"id": "합성-A", "period": "202053"}],
        series=[
            {"period": "202053", "value": "100"},
            {"period": "202101", "value": "110.50"},
        ],
    )
    합성["index"].update(granularity="weekly", retrieved_on="2021-01-07")
    report, _, rows = _csv(합성)
    assert not report.has_holds and rows[0]["비율"] == "1.10500000"
    합성["index"]["retrieved_on"] = "2021-01-03"
    report, details, rows = _csv(합성)
    assert report.has_holds and not rows[0]["비율"]
    assert any(
        "202101" in message and "조회일 이후" in message for _, message in details
    )
    합성["cases"][0]["period"] = "202153"
    with pytest.raises(ComparisonError, match="달력에 없는 기간"):
        _csv(합성)


def test_daily_land_level_same_retrieval_day(합성):
    합성.update(
        asset_category="토지",
        reference_period="2024-02-29",
        cases=[{"id": "합성-A", "period": "2024-02-28"}],
        series=[
            {"period": "2024-02-28", "value": "1.0012"},
            {"period": "2024-02-29", "value": "1.0012"},
        ],
    )
    합성["index"].update(
        name="합성 토지 누적계수",
        category="지가변동률",
        granularity="daily",
        unit="배율",
        retrieved_on="2024-02-29",
        base_period="2024-02-01=1",
    )
    report, details, rows = _csv(합성)
    assert not report.has_holds and rows[0]["비율"] == "1.00000000"
    assert not any(label == "경고" for label, _ in details)


def test_land_apartment_is_held_even_with_justification(합성):
    합성.update(asset_category="토지", appraiser_justification="합성 예외 요청")
    report, details, rows = _csv(합성)
    assert report.has_holds and all(
        r["상태"] == "보류" and r["비율"] == "" for r in rows
    )
    assert any(
        "토지에는" in message and "지가변동률" in message for _, message in details
    )


@pytest.mark.parametrize(
    "asset, category",
    [("건물", "아파트 매매가격지수"), ("기타", "기타"), ("집합건물", "생산자물가지수")],
)
def test_other_mismatch_requires_a_reason_and_warns_afterwards(합성, asset, category):
    합성["asset_category"] = asset
    합성["index"]["category"] = category
    report, details, rows = _csv(합성)
    assert report.has_holds and not any(r["비율"] for r in rows)
    assert any(label == "경고" for label, _ in details)
    assert any("적용 사유가 필요" in message for _, message in details)
    합성["appraiser_justification"] = "합성: 계열의 대상과 한계를 별도로 검토함"
    report, details, rows = _csv(합성)
    assert not report.has_holds and rows[0]["비율"] == "1.00990099"
    assert ("감정평가사 적용 사유", 합성["appraiser_justification"]) in details
    assert any(label == "경고" for label, _ in details)


def test_missing_exact_period_only_holds_affected_rows(합성):
    합성["series"].pop()
    report, details, rows = _csv(합성)
    assert report.has_holds and ("보간 방법", "사용 안 함") in details
    assert rows[0]["상태"] == "보류" and rows[0]["비율"] == ""
    assert "사례시점(2026-02) 자료가 없습니다" in rows[0]["사유"]
    assert rows[1]["비율"] == "1.02000000"
    합성["series"].pop(0)
    report, _, rows = _csv(합성)
    assert report.has_holds and not any(r["비율"] for r in rows)
    assert all("기준시점(2026-03) 자료가 없습니다" in r["사유"] for r in rows)


def test_linear_is_opt_in_and_uses_exact_native_period_weights(합성):
    합성.update(
        interpolation_method="linear",
        reference_period="2026-02",
        series=[
            {"period": "2026-04", "value": "105.0"},
            {"period": "2026-01", "value": "100.00"},
        ],
    )
    합성["index"]["retrieved_on"] = "2026-04-15"
    합성["cases"][0]["period"] = "2026-03"
    report, details, rows = _csv(합성)
    assert not report.has_holds
    assert any("선형 보간" in message for _, message in details)
    assert (
        rows[0]["비율"] == "0.98387097"
    )  # (305/3)/(310/3), annual/monthly dates not weighted by days.
    assert rows[0]["기준값"] == "(100.00 × 2 + 105.0 × 1) ÷ 3"
    assert rows[0]["사례값"] == "(100.00 × 1 + 105.0 × 2) ÷ 3"
    assert "2026-01(100.00) ~ 2026-04(105.0)" in rows[0]["보간 근거"]
    assert rows[1]["사례값"] == "100.00" and rows[1]["비율"] == "1.01666667"
    합성["cases"][0]["period"] = "2025-12"
    합성["cases"][1]["period"] = "2026-05"
    report, _, rows = _csv(합성)
    assert report.has_holds and not any(r["비율"] for r in rows)
    assert "양쪽 관측값" in rows[0]["사유"] and "조회일 이후" in rows[1]["사유"]


@pytest.mark.parametrize(
    "update, text",
    [
        ({"base_period": "2020-01=100"}, "기준기간이 섞여"),
        ({"period": "2026-03"}, "중복 기간"),
        ({"period": "2026-04"}, "조회일 이후"),
        ({"value": "0.000"}, "양수가 아닙니다"),
        ({"value": "-1.000"}, "양수가 아닙니다"),
    ],
)
def test_series_defects_hold_every_case_even_if_unused(합성, update, text):
    합성["series"].append({"period": "2025-12", "value": "90", **update})
    report, details, rows = _csv(합성)
    assert report.has_holds and all(r["상태"] == "보류" and not r["비율"] for r in rows)
    assert any(label == "보류 사유" and text in message for label, message in details)


def test_raw_rates_are_not_index_levels(합성):
    합성["index"].update(unit="%", category="지가변동률")
    합성["asset_category"] = "토지"
    report, details, rows = _csv(합성)
    assert report.has_holds and not any(r["비율"] for r in rows)
    assert any("기간별 변동률은 나눌 수 없습니다" in message for _, message in details)


@pytest.mark.parametrize(
    "raw, expected",
    [
        ("123456788.5", "1.23456789"),
        ("123456788.4999999999999999999999999999999999999999", "1.23456788"),
        ("123456788.5000000000000000000000000000000000000001", "1.23456789"),
    ],
)
def test_decimal_rounds_once_at_eighth_place(합성, raw, expected):
    합성["series"][0]["value"] = raw
    합성["series"][1]["value"] = "100000000"
    with localcontext() as context:
        context.prec = 2
        context.traps[Inexact] = True
        _, _, rows = _csv(합성)
    assert rows[1]["비율"] == expected


@pytest.mark.parametrize(
    "key, value",
    [
        ("reference_period", "2026-03-01"),
        ("reference_period", "2026-13"),
        ("interpolation_method", "추정"),
        ("appraiser_justification", " \t"),
        ("price", 100),
    ],
)
def test_strict_schema(합성, key, value):
    합성[key] = value
    with pytest.raises(ComparisonError):
        _csv(합성)


@pytest.mark.parametrize("bad_value", [102, "1e2", "NaN", "1,002", " "])
def test_strict_value_tokens(합성, bad_value):
    합성["series"][0]["value"] = bad_value
    with pytest.raises(ComparisonError, match="지수 계열 1행 값"):
        _csv(합성)


def test_csv_guards_all_free_text_and_preserves_protected_value(합성):
    합성["index"].update(
        source="  =합성", publisher="\t합성", revision="\n합성", table="＠합성"
    )
    합성["series"][0]["value"] = "+00102.00"
    _, details, rows = _csv(합성)
    detail = dict(details)
    assert detail["출처"] == "'  =합성"
    assert detail["제공기관"] == "'\t합성" and detail["판본"] == "'\n합성"
    assert detail["통계표·계열"] == "'＠합성"
    assert rows[0]["사례 ID"] == "합성-A" and rows[0]["기준값"] == "'+00102.00"


def test_markdown_renders_input_as_literal_code_spans(합성):
    합성["index"]["source"] = "| <b>합성</b>\n[새](https://example.invalid)"
    합성.update(
        asset_category="건물",
        appraiser_justification="`합성` | [사유](https://example.invalid)",
    )
    text = render_time_adjustment(합성).table
    assert "- **출처**: `| <b>합성</b> [새](https://example.invalid)`" in text
    assert (
        "- **감정평가사 적용 사유**: `` `합성` | [사유](https://example.invalid) ``"
        in text
    )


@pytest.mark.parametrize("invalid", ["​", "‮", " \t\r\n "])
def test_invisible_justification_does_not_unlock_mismatch(
    합성, invalid, tmp_path, capsys
):
    from kapa_runtime.cli import main

    합성.update(asset_category="건물", appraiser_justification=invalid)
    source = tmp_path / "case.json"
    source.write_text(json.dumps(합성), encoding="utf-8")
    assert main(["time-adjustment", "--input", str(source)]) == 2
    capture = capsys.readouterr()
    assert not capture.out and "감정평가사 적용 사유" in capture.err


@pytest.mark.parametrize("invalid", ["​", "‮", " \t\r\n "])
def test_invisible_required_provenance_is_rejected(합성, invalid):
    합성["index"]["publisher"] = invalid
    with pytest.raises(ComparisonError, match="제공기관"):
        _csv(합성)


@pytest.mark.parametrize(
    "invalid", ["A-17 ", " A-17", "A-17\n", "+합성", "A/17", "A​17", "A" * 65]
)
def test_case_id_rejects_values_outside_allowlist(합성, invalid):
    합성["cases"][0]["id"] = "A-17"
    합성["cases"][1]["id"] = invalid
    with pytest.raises(ComparisonError, match="사례 ID"):
        _csv(합성)


def test_case_id_rejects_exact_duplicate_without_normalizing(합성):
    합성["cases"][0]["id"] = "A-17"
    합성["cases"][1]["id"] = "A-17"
    with pytest.raises(ComparisonError, match="중복 ID"):
        _csv(합성)
    합성["cases"][1]["id"] = "가A-17_." + "x" * 57
    _, _, rows = _csv(합성)
    assert [r["사례 ID"] for r in rows] == ["A-17", 합성["cases"][1]["id"]]
    assert len(rows[1]["사례 ID"]) == 64


def test_cli_exclusive_utf8_output_and_no_runtime_configuration(
    합성, tmp_path, capsys, monkeypatch
):
    from kapa_runtime.cli import main

    monkeypatch.setenv("KAPA_RUNTIME_CONFIG", str(tmp_path / "missing.json"))
    source, output = tmp_path / "case.json", tmp_path / "result.csv"
    source.write_text(json.dumps(합성, ensure_ascii=False), encoding="utf-8-sig")
    args = ["time-adjustment", "--input", str(source), "--format", "csv", "--output"]
    assert main([*args, str(output)]) == 0
    before = output.read_bytes()
    assert before.startswith(codecs.BOM_UTF8) and "합성-A".encode() in before
    assert b"\r\r\n" not in before
    assert main([*args, str(output)]) == 1 and output.read_bytes() == before
    assert main([*args, str(source)]) == 1 and source.read_text(
        encoding="utf-8-sig"
    ).startswith("{")
    assert "파일이 이미 있습니다" in capsys.readouterr().err


def test_cli_renders_hold_but_rejects_duplicate_json_keys(합성, tmp_path, capsys):
    from kapa_runtime.cli import main

    source, output = tmp_path / "case.json", tmp_path / "hold.md"
    합성["series"].clear()
    source.write_text(json.dumps(합성, ensure_ascii=False), encoding="utf-8")
    cmd = ["time-adjustment", "--input", str(source)]
    assert main(cmd) == 3
    stdout = capsys.readouterr().out
    assert stdout.startswith("# 시점수정 계산표") and "보류" in stdout
    assert main([*cmd, "--output", str(output)]) == 3
    assert output.read_bytes() == stdout.encode("utf-8")
    source.write_text('{"series": [], "series": []}', encoding="utf-8")
    assert main(cmd) == 2
    capture = capsys.readouterr()
    assert not capture.out and "중복 키" in capture.err
