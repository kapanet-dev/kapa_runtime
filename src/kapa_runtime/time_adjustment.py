# SPDX-License-Identifier: AGPL-3.0-only
"""Offline quotient of the index levels explicitly supplied by an appraiser."""

from __future__ import annotations

from bisect import bisect_left
import csv
from dataclasses import dataclass
from datetime import date
from decimal import Context, Decimal, localcontext
from io import StringIO

from .comparables import (
    ComparisonError,
    _csv_cell,
    _enum,
    _list,
    _markdown,
    _markdown_table,
    _obj,
    _require,
    _text,
)


_FORMULA = "기준시점 지수값 ÷ 사례시점 지수값"
_ROUNDING = "비율을 소수점 이하 8자리까지 표시(9번째 자리에서 반올림, ROUND_HALF_UP). 중간 반올림 없음."
_NOTICE = "법적 검증 아님 / 적용 지수의 적정성은 감정평가사 판단"
_INDEX_DETAILS = {
    "name": "선택 지수",
    "category": "지수 구분",
    "source": "출처",
    "publisher": "제공기관",
    "table": "통계표·계열",
    "unit": "단위",
    "base_period": "지수 기준기간",
    "retrieved_on": "조회일",
    "revision": "판본",
}
_PERIODS = {
    "daily": (r"[0-9]{4}-[0-9]{2}-[0-9]{2}", "일간(YYYY-MM-DD)"),
    "weekly": (r"[0-9]{6}", "주간(ISO YYYYWW)"),
    "monthly": (r"[0-9]{4}-[0-9]{2}", "월간(YYYY-MM)"),
}
_APARTMENT = ("아파트 매매가격지수", "아파트 전세가격지수")
_CATEGORIES = ("지가변동률", *_APARTMENT, "생산자물가지수", "기타")
_CASE_ID = r"[0-9A-Za-z가-힣][0-9A-Za-z가-힣._-]{0,63}"
_COLUMNS = (
    "사례 ID",
    "기준시점",
    "기준값",
    "사례시점",
    "사례값",
    "비율",
    "상태",
    "사유",
    "보간 근거",
)


@dataclass(frozen=True)
class RenderedTimeAdjustment:
    table: str
    has_holds: bool


@dataclass(frozen=True)
class _Level:
    numerator: Decimal
    denominator: int
    display: str
    evidence: str = ""


def _period(token, granularity, field):
    _text(token, field, nonblank=True, pattern=_PERIODS[granularity][0])
    try:
        if granularity == "weekly":
            return date.fromisocalendar(int(token[:4]), int(token[4:]), 1)
        return date.fromisoformat(token + "-01" if granularity == "monthly" else token)
    except ValueError:
        raise ComparisonError(f"{field}: 달력에 없는 기간입니다.") from None


def _position(start, granularity):
    if granularity == "monthly":
        return start.year * 12 + start.month
    if granularity == "weekly":
        return (start.toordinal() - 1) // 7
    return start.toordinal()


def _series(items, granularity, retrieved, base_period):
    points, issues = {}, []
    for i, item in enumerate(_list(items, "지수 계열"), 1):
        field = f"지수 계열 {i}행"
        _obj(item, field, "period value", "base_period")
        token, raw = item["period"], item["value"]
        start = _period(token, granularity, f"{field} 기간")
        if "base_period" in item:
            _text(item["base_period"], f"{field} 기준기간", nonblank=True)
            if item["base_period"] != base_period:
                issues.append(f"{field}({token}): 지수 기준기간이 섞여 있습니다.")
        if start > retrieved:
            issues.append(f"{field}({token}): 조회일 이후 기간입니다.")
        _text(
            raw,
            f"{field} 값",
            nonblank=True,
            pattern=r"[+-]?[0-9]{1,60}(?:\.[0-9]{1,60})?",
        )
        value = Decimal(raw)
        if value <= 0:
            issues.append(f"{field}({token}): 지수값이 양수가 아닙니다.")
        position = _position(start, granularity)
        if position in points:
            issues.append(f"{field}({token}): 중복 기간입니다.")
        points[position] = (token, _Level(value, 1, raw))
    return points, issues


def _level(token, start, granularity, retrieved, points, positions, method, label):
    if start > retrieved:
        return None, f"{label}({token})이 조회일 이후 기간입니다."
    position = _position(start, granularity)
    if position in points:
        return points[position][1], ""
    if method == "linear":
        right = bisect_left(positions, position)
        if 0 < right < len(positions):
            lo, hi = positions[right - 1], positions[right]
            lo_period, low = points[lo]
            hi_period, high = points[hi]
            left_weight, right_weight = hi - position, position - lo
            span = hi - lo
            exact = low.numerator * left_weight + high.numerator * right_weight
            display = f"({low.display} × {left_weight} + {high.display} × {right_weight}) ÷ {span}"
            evidence = f"{label} {token}: {lo_period}({low.display}) ~ {hi_period}({high.display})"
            return _Level(exact, span, display, evidence), ""
        return (
            None,
            f"{label}({token}) 자료가 없고 양쪽 관측값이 없어 보간할 수 없습니다.",
        )
    return None, f"{label}({token}) 자료가 없습니다."


def _ratio(reference, case):
    # Scale before division. Integer quotient/remainder implements half-up in
    # one step, without rounding a repeating quotient before display rounding.
    scaled = reference.numerator * case.denominator * 100_000_000
    denominator = case.numerator * reference.denominator
    quotient, remainder = divmod(scaled, denominator)
    if remainder * 2 >= denominator:
        quotient += 1
    return format(quotient.scaleb(-8), ".8f")


def _calculate(data):
    _obj(
        data,
        "입력",
        "reference_period cases asset_category index series",
        "appraiser_justification interpolation_method",
    )
    asset = data["asset_category"]
    _text(asset, "대상 물건 구분", nonblank=True)
    _enum(asset, "대상 물건 구분", ("토지", "집합건물", "건물", "기타"))
    index = data["index"]
    _obj(index, "선택 지수", (*_INDEX_DETAILS, "granularity"))
    for key, label in _INDEX_DETAILS.items():
        _text(index[key], label, nonblank=True)
    category, granularity = index["category"], index["granularity"]
    _enum(category, "지수 구분", _CATEGORIES)
    _text(granularity, "기간 단위", nonblank=True)
    _enum(granularity, "기간 단위", _PERIODS)
    retrieved = _period(index["retrieved_on"], "daily", "조회일")
    reference = data["reference_period"]
    reference_start = _period(reference, granularity, "기준시점")
    justification = data.get("appraiser_justification", "")
    if "appraiser_justification" in data:
        _text(justification, "감정평가사 적용 사유", nonblank=True)
    method = data.get("interpolation_method", "none")
    _text(method, "보간 방법", nonblank=True)
    _enum(method, "보간 방법", ("none", "linear"))

    cases = _list(data["cases"], "사례 목록")
    _require(bool(cases), "사례 목록", "한 건 이상 필요합니다.")
    case_dates = {}
    for case in cases:
        _obj(case, "사례", "id period")
        case_id = case["id"]
        _text(case_id, "사례 ID", nonblank=True, pattern=_CASE_ID)
        _require(case_id not in case_dates, "사례 ID", "중복 ID입니다.")
        case_dates[case_id] = _period(case["period"], granularity, "사례시점")

    points, issues = _series(
        data["series"], granularity, retrieved, index["base_period"]
    )
    details = [
        ("대상 물건 구분", asset),
        ("기준시점", reference),
        *((label, index[key]) for key, label in _INDEX_DETAILS.items()),
        ("기간 단위", _PERIODS[granularity][1]),
        ("산식", _FORMULA),
        ("반올림", _ROUNDING),
        (
            "보간 방법",
            "선형 보간(양쪽 관측값 사이, 외삽 없음)"
            if method == "linear"
            else "사용 안 함",
        ),
    ]
    if asset == "토지" and category != "지가변동률":
        issues.append("토지에는 이 도구에서 지가변동률 계열만 사용할 수 있습니다.")
    elif asset != "토지" and not (asset == "집합건물" and category in _APARTMENT):
        details.append(
            ("경고", "대상 물건과 지수 구분이 맞지 않거나 대응이 정해져 있지 않습니다.")
        )
        if not justification:
            issues.append("지수 구분 불일치: 감정평가사 적용 사유가 필요합니다.")
    if justification:
        details.append(("감정평가사 적용 사유", justification))
    if index["unit"] not in ("지수", "배율"):
        issues.append(
            "지수 수준값(지수) 또는 누적계수(배율)가 필요합니다. 기간별 변동률은 나눌 수 없습니다."
        )
    details.extend(("보류 사유", issue) for issue in issues)
    details.append(("유의사항", _NOTICE))

    if issues:
        rows = [
            (
                case["id"],
                reference,
                "",
                case["period"],
                "",
                "",
                "보류",
                "공통 보류 사유 참조",
                "",
            )
            for case in cases
        ]
        return details, rows

    positions = sorted(points)
    ref_value, ref_issue = _level(
        reference,
        reference_start,
        granularity,
        retrieved,
        points,
        positions,
        method,
        "기준시점",
    )
    rows = []
    for case in cases:
        case_id, token = case["id"], case["period"]
        value, issue = _level(
            token,
            case_dates[case_id],
            granularity,
            retrieved,
            points,
            positions,
            method,
            "사례시점",
        )
        evidence = "; ".join(
            level.evidence for level in (ref_value, value) if level and level.evidence
        )
        reason = "; ".join(filter(None, (ref_issue, issue)))
        ratio = (
            _ratio(ref_value, value)
            if ref_value is not None and value is not None
            else ""
        )
        rows.append(
            (
                case_id,
                reference,
                ref_value.display if ref_value else "",
                token,
                value.display if value else "",
                ratio,
                "보류" if reason else "계산",
                reason,
                evidence,
            )
        )
    return details, rows


def render_time_adjustment(data, *, output_format="markdown") -> RenderedTimeAdjustment:
    """Validate, then render all calculations and holds in the submitted case order."""
    _enum(output_format, "형식", ("markdown", "csv"))
    # Fixed-point tokens permit 60 digits on each side. Interpolation weights
    # are bounded by the calendar (~3.7M days), and multiplying two weights
    # and the final display scale stays well within this exact work precision.
    with localcontext(Context(prec=320)):
        details, rows = _calculate(data)
    if output_format == "csv":
        stream = StringIO(newline="")
        writer = csv.writer(stream)
        writer.writerow(("구분", "항목", "내용", *_COLUMNS))
        for label, message in details:
            writer.writerow(
                ("계산 정보", label, _csv_cell(message), *([""] * len(_COLUMNS)))
            )
        for row in rows:
            writer.writerow(("사례", "", "", *map(_csv_cell, row)))
        table = stream.getvalue()
    else:
        lines = ["# 시점수정 계산표", ""]
        lines.extend(
            f"- **{label}**: {_markdown(message)}" for label, message in details
        )
        lines.append("")
        lines.extend(_markdown_table(_COLUMNS, rows))
        table = "\n".join(lines) + "\n"
    return RenderedTimeAdjustment(table, any(row[6] == "보류" for row in rows))
