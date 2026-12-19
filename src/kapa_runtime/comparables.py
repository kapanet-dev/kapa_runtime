# SPDX-License-Identifier: AGPL-3.0-only
"""Offline transcription of one MCP search page and the appraiser's decisions."""

from __future__ import annotations

import csv
from dataclasses import fields
from datetime import date, datetime
from functools import cache
from io import StringIO
import json
import re
from unicodedata import category

from .models import TransactionRecord
from .registry import ServiceRegistry


class ComparisonError(ValueError):
    """Input error that identifies the field but never echoes its value."""


_SCHEMA = "kapa-runtime-mcp/1"
_SEOUL = frozenset(
    "11110 11140 11170 11200 11215 11230 11260 11290 11305 11320 11350 11380 "
    "11410 11440 11470 11500 11530 11545 11560 11590 11620 11650 11680 11710 11740".split()
)
_SERVICES = {"sale": "molit-apartment-sale", "rent": "molit-apartment-rent"}
_CAVEATS = (
    "자료의 최신 수록 월은 잠정치입니다. 한 페이지의 가장 최근 계약월을 최신 수록 월로 보지 마세요.",
    "2025-10 일부 자치구 누락 사례가 있었음(판본별로 다름).",
    "0행은 거래가 없었다는 뜻이 아닙니다. 조회 조건, 취소 제외, 미수집 및 조회 오류를 구분하세요.",
    "법적 검증 및 감정평가 결과가 아닙니다. 제공된 거래금액을 그대로 표시하며 사례 추천·순위·가격 산출을 하지 않습니다.",
)
_TOP = (
    "schema_version request_id status data provenance snapshot_refs partition_provenance "
    "partition_provenance_summary excluded verification limitations coverage warnings unresolved_gaps "
    "next_cursor observed_at legal_verified"
)
_ROW_FIELDS = frozenset(f.name for f in fields(TransactionRecord))
_TEXT_REQUIRED = (
    "observation_id record_version_id fingerprint address_visibility area_type source_payload_ref "
    "match_status"
).split()
_TEXT_NULLABLE = (
    "address_original building_name source_price source_price_unit cancellation_status "
    "provider_record_id contract_term new_or_renewal"
).split()
_INT_NULLABLE = (
    "price_krw floor build_year deposit_krw monthly_rent_krw "
    "previous_deposit_krw previous_monthly_rent_krw"
).split()
# label, source mapping, field: every format uses this same provenance schema.
_PROVENANCE_FIELDS = (
    ("제공기관·출처", "context", "provider"),
    ("서비스 ID", "context", "service"),
    ("관측 ID", "row", "observation_id"),
    ("원자료 참조", "row", "source_payload_ref"),
    ("최초 관측 시각", "row", "first_seen_at"),
    ("최종 관측 시각", "row", "last_seen_at"),
    ("수집 시각", "part", "fetched_at"),
    ("수집 실행 ID", "part", "run_id"),
    ("관측 생산 릴리스", "part", "producer_release_id"),
    ("수집 상태", "part", "status"),
    ("수집 근거 SHA-256", "part", "evidence_digest"),
    ("수집 대상 월", "part", "deal_ymd"),
    ("관측 생산 근거 SHA-256", "part", "origin_digest"),
    ("이전 관측 ID", "previous", "observation_id"),
    ("이전 관측 생산 릴리스", "previous", "producer_release_id"),
    ("이전 관측 근거 SHA-256", "previous", "digest"),
    ("스냅샷 릴리스", "snapshot", "release_id"),
    ("매니페스트 SHA-256", "snapshot", "manifest_sha256"),
    ("HF 판본", "snapshot", "revisions"),
)
_COLUMNS = (
    "레코드 ID",
    "거래 유형",
    "자치구 코드",
    "단지명",
    "제공 주소",
    "주소 공개 범위",
    "계약일",
    "전용면적(㎡)",
    "층",
    "건축연도",
    "거래금액(원)",
    "보증금(원)",
    "월세(원)",
    "원자료 금액",
    "원자료 단위",
    "취소 표시(원자료)",
    "취소일",
    *(label for label, _, _ in _PROVENANCE_FIELDS),
    "사용자 판단",
    "사유",
    "메모",
)


def _require(ok, field, message):
    if not ok:
        raise ComparisonError(f"{field}: {message}")


def _obj(value, field, required="", optional=""):
    required = set(required.split() if isinstance(required, str) else required)
    allowed = required | set(
        optional.split() if isinstance(optional, str) else optional
    )
    _require(isinstance(value, dict), field, "객체여야 합니다.")
    _require(
        required <= value.keys() <= allowed,
        field,
        "필수 키가 없거나 허용되지 않은 키가 있습니다.",
    )


def _text(value, field, *, nullable=False, nonblank=False, pattern=None):
    if value is None and nullable:
        return
    _require(isinstance(value, str), field, "유효한 문자열이어야 합니다.")
    visible = False
    for char in value:
        kind = category(char)
        _require(
            kind not in ("Cf", "Cs") and (kind != "Cc" or char in "\t\r\n"),
            field,
            "제어 문자나 형식 문자는 허용되지 않습니다.",
        )
        visible |= kind[0] in "LNPS"
    _require(
        (not nonblank or visible) and (pattern is None or re.fullmatch(pattern, value)),
        field,
        "유효한 문자열이어야 합니다.",
    )


def _enum(value, field, choices):
    _require(
        value in choices if isinstance(value, str) else False,
        field,
        "허용되지 않은 값입니다.",
    )


def _list(value, field):
    _require(isinstance(value, list), field, "배열이어야 합니다.")
    return value


def _integer(value, field, minimum=None):
    _require(
        type(value) is int and (minimum is None or value >= minimum),
        field,
        "허용되는 정수여야 합니다.",
    )


def _boolean(value, field):
    _require(type(value) is bool, field, "참 또는 거짓이어야 합니다.")


def _date(value, field):
    if value is not None:
        _text(value, field, pattern=r"[0-9]{4}-[0-9]{2}-[0-9]{2}")
        try:
            date.fromisoformat(value)
        except ValueError:
            raise ComparisonError(f"{field}: 유효한 날짜여야 합니다.") from None


def _timestamp(value, field):
    # MCP row datetimes are serialized by str(), while envelope time uses isoformat().
    _text(
        value,
        field,
        pattern=r"[0-9]{4}-[0-9]{2}-[0-9]{2}[T ][0-9]{2}:[0-9]{2}:[0-9]{2}"
        r"(?:\.[0-9]{1,6})?(?:Z|[+-][0-9]{2}:[0-9]{2}(?::[0-9]{2}(?:\.[0-9]{1,6})?)?)",
    )
    try:
        datetime.fromisoformat(value)
    except ValueError:
        raise ComparisonError(
            f"{field}: 시간대가 있는 유효한 시각이어야 합니다."
        ) from None


def _month(value, field):
    _text(value, field, pattern=r"[0-9]{4}-?(?:0[1-9]|1[0-2])")


def _texts(values, field, pattern=None):
    for value in _list(values, field):
        _text(value, field, nonblank=True, pattern=pattern)


def _refs(refs, field):
    for ref in _list(refs, field):
        _obj(ref, field, "repo_id commit_sha")
        _text(ref["repo_id"], field, pattern=r"[\w.-]+/[\w.-]+")
        _text(ref["commit_sha"], field, pattern=r"[0-9a-fA-F]{40}")


def _coverage(coverage):
    _obj(coverage, "coverage", "release query")
    release, query = coverage["release"], coverage["query"]
    if isinstance(release, dict) and release.get("scope") == "digest-bound-exact-sets":
        for name, part in coverage.items():
            _obj(part, f"coverage.{name}", "scope details")
            _enum(part["scope"], f"coverage.{name}.scope", ("digest-bound-exact-sets",))
            _text(part["details"], f"coverage.{name}.details", nonblank=True)
    else:
        _obj(
            release,
            "coverage.release",
            optional="services lawd_code lawd_codes deal_ymd months contract_months complete",
        )
        _obj(query, "coverage.query", "scope lawd_codes months")
        _enum(query["scope"], "coverage.query.scope", ("snapshot-present-records",))
        for name, part in coverage.items():
            field = f"coverage.{name}"
            if "services" in part:
                _texts(part["services"], f"{field}.services")
            if "lawd_code" in part:
                _text(part["lawd_code"], f"{field}.lawd_code", pattern=r"[0-9]{5}")
            if "lawd_codes" in part:
                _texts(part["lawd_codes"], f"{field}.lawd_codes", r"[0-9]{5}")
            if "deal_ymd" in part:
                _month(part["deal_ymd"], f"{field}.deal_ymd")
            for key in ("months", "contract_months"):
                if key in part:
                    for month in _list(part[key], f"{field}.{key}"):
                        _month(month, f"{field}.{key}")
            if "complete" in part:
                _boolean(part["complete"], f"{field}.complete")


def _partitions(page):
    index = {}
    parts = _list(page["partition_provenance"], "partition_provenance")
    summary = page["partition_provenance_summary"]
    exact = page["coverage"]["query"]["scope"] == "digest-bound-exact-sets"
    _obj(
        summary,
        "partition_provenance_summary",
        "total limit truncated" if exact else "",
    )
    if exact:
        _integer(summary["total"], "partition_provenance_summary.total", 0)
        _integer(summary["limit"], "partition_provenance_summary.limit", 1)
        _boolean(summary["truncated"], "partition_provenance_summary.truncated")
        _require(
            len(parts) == min(summary["total"], summary["limit"])
            and summary["truncated"] == (summary["total"] > summary["limit"]),
            "partition_provenance_summary",
            "파티션 건수와 맞지 않습니다.",
        )
    else:
        _require(
            not parts, "partition_provenance", "이 범위에는 파티션 출처가 없습니다."
        )
    partition_keys = set()
    for part in parts:
        field = "partition_provenance"
        _obj(
            part,
            field,
            "service_id lawd_code deal_ymd producer_release_id origin_digest observation_id "
            "run_id fetched_at status evidence_digest previous_observation",
        )
        _enum(part["service_id"], field, _SERVICES.values())
        _text(part["lawd_code"], field, pattern=r"[0-9]{5}")
        _text(part["deal_ymd"], field, pattern=r"[0-9]{4}(?:0[1-9]|1[0-2])")
        _require(
            part["status"] == "success",
            field,
            "후보를 반환한 파티션의 수집 상태는 success여야 합니다.",
        )
        partition_key = (part["service_id"], part["lawd_code"], part["deal_ymd"])
        _require(partition_key not in partition_keys, field, "중복 파티션입니다.")
        partition_keys.add(partition_key)
        for key in ("producer_release_id", "observation_id", "run_id"):
            _text(part[key], field, nonblank=True)
        _text(part["origin_digest"], field, nullable=True, pattern=r"[0-9a-f]{64}")
        current = part["producer_release_id"] == page["provenance"]["release_id"]
        _require(
            (part["origin_digest"] is None) == current,
            f"{field}.origin_digest",
            "관측 생산 릴리스와 원본 해시가 맞지 않습니다.",
        )
        _text(part["evidence_digest"], field, pattern=r"[0-9a-f]{64}")
        _timestamp(part["fetched_at"], field)
        prev = part["previous_observation"]
        if prev is not None:
            _obj(prev, field, "observation_id producer_release_id digest")
            _text(prev["observation_id"], field, nonblank=True)
            _text(prev["producer_release_id"], field, nonblank=True)
            _text(prev["digest"], field, pattern=r"[0-9a-f]{64}")
            _require(
                prev["observation_id"] != part["observation_id"],
                field,
                "이전 관측 ID가 현재 관측 ID와 같습니다.",
            )
        key = (part["observation_id"], part["service_id"], part["lawd_code"])
        index.setdefault(key, {})[part["deal_ymd"]] = part
    return index


def _row_partitions(page, rows, index):
    if page["coverage"]["query"]["scope"] == "snapshot-present-records":
        return [{} for row in rows]
    summary = page["partition_provenance_summary"]
    truncated = summary["truncated"]
    field = "partition_provenance"
    _require(
        (bool(rows) == bool(summary["total"])) and summary["total"] <= len(rows),
        field,
        "후보 행 수와 파티션 수가 맞지 않습니다.",
    )
    # An ACTIVE snapshot has at most one current observation per service/district/month.
    owners = {
        (service, code, month): observation
        for (observation, service, code), parts in index.items()
        for month in parts
    }
    dated_contributors = set()
    dated_owners = dict(owners)
    undated_counts = {}
    missing_keys = set()
    result = []
    for row in rows:
        observation, service, code = (
            row["observation_id"],
            _SERVICES[row["transaction_type"]],
            row["lawd_code"],
        )
        matches = index.get((observation, service, code), {})
        if row["contract_date"] is None:
            key = (observation, service, code)
            undated_counts[key] = undated_counts.get(key, 0) + 1
            part = (
                next(iter(matches.values()))
                if len(matches) == 1 and not truncated
                else {}
            )
        else:
            month = row["contract_date"][:7].replace("-", "")
            owner = dated_owners.setdefault((service, code, month), observation)
            _require(
                owner == observation, field, "파티션과 후보의 관측 ID가 맞지 않습니다."
            )
            part = matches.get(month, {})
            key = (observation, service, code, month)
            (dated_contributors if part else missing_keys).add(key)
        result.append(part)
    # Each listed partition without a dated match needs a distinct undated row.
    for (service, code, month), observation in owners.items():
        group = (observation, service, code)
        if (*group, month) not in dated_contributors:
            _require(
                undated_counts.get(group, 0) > 0,
                field,
                "어느 후보와도 맞지 않는 파티션입니다.",
            )
            undated_counts[group] -= 1
    # An undated row can share a missing partition with a dated row from the same observation.
    dated_missing = {key[:3] for key in missing_keys}
    needed = len(missing_keys) + sum(
        count > 0 and group not in index and group not in dated_missing
        for group, count in undated_counts.items()
    )
    capacity = len(missing_keys) + sum(undated_counts.values())
    _require(
        needed <= summary["total"] - len(owners) <= capacity,
        field,
        "후보 행과 파티션 출처가 맞지 않습니다.",
    )
    return result


@cache
def _extra_fields(transaction_type):
    return (
        ServiceRegistry.load().get(_SERVICES[transaction_type]).normalized_extra_fields
    )


def _rows(rows):
    ids = {}
    omitted_extra = False
    for i, row in enumerate(rows):
        field = f"data.rows[{i}]"
        _obj(row, field, _ROW_FIELDS)
        _enum(row["asset_type"], f"{field}.asset_type", ("apartment",))
        _enum(row["transaction_type"], f"{field}.transaction_type", _SERVICES)
        _enum(row["lawd_code"], f"{field}.lawd_code", _SEOUL)
        _enum(row["area_type"], f"{field}.area_type", ("exclusive",))
        _enum(
            row["address_visibility"],
            f"{field}.address_visibility",
            ("partial", "full", "none"),
        )
        _enum(
            row["match_status"],
            f"{field}.match_status",
            ("exact", "candidate", "unresolved"),
        )
        for name in _TEXT_REQUIRED:
            _text(row[name], f"{field}.{name}", nonblank=True)
        for name in _TEXT_NULLABLE:
            _text(row[name], f"{field}.{name}", nullable=True)
        for name in _INT_NULLABLE:
            if row[name] is not None:
                _integer(row[name], f"{field}.{name}", None if name == "floor" else 0)
        _text(
            row["area_m2"],
            f"{field}.area_m2",
            nullable=True,
            pattern=r"[0-9]{1,8}(?:\.[0-9]{1,4})?",
        )
        for name in ("contract_date", "cancellation_date"):
            _date(row[name], f"{field}.{name}")
        for name in ("first_seen_at", "last_seen_at"):
            _timestamp(row[name], f"{field}.{name}")
        extra = row["extra"]
        _require(isinstance(extra, dict), f"{field}.extra", "객체여야 합니다.")
        allowed = _extra_fields(row["transaction_type"])
        for name, value in extra.items():
            if name in allowed:
                _text(value, f"{field}.extra", nullable=True)
            else:
                omitted_extra = True
        refs = ids.setdefault(row["record_version_id"], set())
        ref = row["source_payload_ref"]
        owner, _, locator = ref.partition("#")
        _require(
            owner == row["observation_id"]
            and re.fullmatch(r"page=[1-9][0-9]*&item=[1-9][0-9]*", locator),
            f"{field}.source_payload_ref",
            "원자료 참조가 후보의 관측 ID 또는 참조 형식과 맞지 않습니다.",
        )
        _require(
            ref not in refs,
            f"{field}.source_payload_ref",
            "레코드 ID와 원자료 참조가 모두 중복됩니다.",
        )
        refs.add(ref)
    return ids, omitted_extra


def _page(page):
    _obj(page, "조회 결과", _TOP)
    _enum(page["schema_version"], "schema_version", (_SCHEMA,))
    _enum(page["status"], "status", ("ok", "no_data"))
    _require(page["legal_verified"] is False, "legal_verified", "거짓이어야 합니다.")
    _text(page["request_id"], "request_id", nonblank=True)
    _timestamp(page["observed_at"], "observed_at")
    _text(page["next_cursor"], "next_cursor", nullable=True, nonblank=True)
    data = page["data"]
    _obj(data, "data", "rows total")
    rows = _list(data["rows"], "data.rows")
    _integer(data["total"], "data.total", len(rows))
    _require(
        len(rows) <= 1000
        and (page["status"] == "no_data") == (data["total"] == 0)
        and (page["next_cursor"] is None or 0 < len(rows) < data["total"]),
        "data",
        "조회 상태 또는 페이지 건수가 맞지 않습니다.",
    )
    provenance = page["provenance"]
    _obj(provenance, "provenance", "release_id manifest_sha256 hugging_face_revisions")
    _text(provenance["release_id"], "provenance.release_id", nonblank=True)
    _text(
        provenance["manifest_sha256"],
        "provenance.manifest_sha256",
        pattern=r"[0-9a-f]{64}",
    )
    _refs(provenance["hugging_face_revisions"], "provenance.hugging_face_revisions")
    _refs(page["snapshot_refs"], "snapshot_refs")
    _require(
        page["snapshot_refs"] == provenance["hugging_face_revisions"],
        "snapshot_refs",
        "조회 판본과 맞지 않습니다.",
    )
    _obj(page["excluded"], "excluded", "count reason")
    _integer(page["excluded"]["count"], "excluded.count", 0)
    _require(
        page["excluded"]["reason"]
        == ("cancelled" if page["excluded"]["count"] else None),
        "excluded.reason",
        "취소 제외 건수와 맞지 않습니다.",
    )
    v = page["verification"]
    _obj(
        v,
        "verification",
        "complete hashes_verified rows_verified scope archive_checked files_checked",
    )
    for key in ("complete", "hashes_verified", "rows_verified"):
        _require(
            v[key] is True, f"verification.{key}", "검증을 마친 조회 응답이어야 합니다."
        )
    _boolean(v["archive_checked"], "verification.archive_checked")
    _text(v["scope"], "verification.scope", nonblank=True)
    _integer(v["files_checked"], "verification.files_checked", 0)
    for name in ("warnings", "limitations", "unresolved_gaps"):
        _texts(page[name], name)
    _coverage(page["coverage"])
    ids, omitted_extra = _rows(rows)
    return ids, _row_partitions(page, rows, _partitions(page)), omitted_extra


def _decisions(values, ids):
    decisions = {}
    for i, item in enumerate(_list(values, "판단 목록")):
        field = f"판단[{i}]"
        _obj(
            item, field, "record_version_id decision reason", "notes source_payload_ref"
        )
        row_id = item["record_version_id"]
        _text(row_id, f"{field}.record_version_id", nonblank=True)
        _require(
            row_id in ids,
            f"{field}.record_version_id",
            "이 조회 페이지에 없는 레코드 ID입니다.",
        )
        refs = ids[row_id]
        if "source_payload_ref" in item:
            ref = item["source_payload_ref"]
            _text(ref, f"{field}.source_payload_ref", nonblank=True)
            _require(
                ref in refs,
                f"{field}.source_payload_ref",
                "레코드 ID에 해당하는 원자료 참조가 아닙니다.",
            )
        else:
            _require(
                len(refs) == 1,
                f"{field}.source_payload_ref",
                "같은 레코드 ID가 여러 행에 있습니다. 원자료 참조를 입력하세요.",
            )
            ref = next(iter(refs))
        key = (row_id, ref)
        _require(key not in decisions, f"{field}.record_version_id", "중복 판단입니다.")
        _enum(item["decision"], f"{field}.decision", ("채택", "배제", "보류"))
        _text(item["reason"], f"{field}.reason", nonblank=True)
        if "notes" in item:
            _text(item["notes"], f"{field}.notes")
        decisions[key] = (item["decision"], item["reason"], item.get("notes", ""))
    return decisions


def _pairs(pairs):
    result = {}
    for key, value in pairs:
        _require(key not in result, "JSON", "중복 키가 있습니다.")
        result[key] = value
    return result


def _invalid_constant(_):
    raise ComparisonError("JSON: NaN 및 Infinity는 허용되지 않습니다.")


def load_json(path, label):
    """Read explicitly supplied UTF-8 JSON (BOM permitted)."""
    try:
        with path.open(encoding="utf-8-sig") as stream:
            return json.load(
                stream, object_pairs_hook=_pairs, parse_constant=_invalid_constant
            )
    except ComparisonError as exc:
        raise ComparisonError(f"{label}: {exc}") from None
    except (OSError, ValueError, RecursionError):
        raise ComparisonError(f"{label}: UTF-8 JSON 파일을 읽을 수 없습니다.") from None


def _cells(page, decisions, partitions, snapshot):
    for row, part in zip(page["data"]["rows"], partitions, strict=True):
        provenance = {
            "context": {
                "provider": "국토교통부 / 공공데이터포털",
                "service": _SERVICES[row["transaction_type"]],
            },
            "row": row,
            "part": part,
            "previous": part.get("previous_observation") or {},
            "snapshot": snapshot,
        }
        row_id = row["record_version_id"]
        key = (row_id, row["source_payload_ref"])
        yield (
            row_id,
            "매매" if row["transaction_type"] == "sale" else "전월세",
            row["lawd_code"],
            row["building_name"],
            row["address_original"],
            {"partial": "일부", "full": "전체", "none": "없음"}[
                row["address_visibility"]
            ],
            row["contract_date"],
            row["area_m2"],
            row["floor"],
            row["build_year"],
            row["price_krw"],
            row["deposit_krw"],
            row["monthly_rent_krw"],
            row["source_price"],
            row["source_price_unit"],
            row["cancellation_status"],
            row["cancellation_date"],
            *(provenance[source].get(name) for _, source, name in _PROVENANCE_FIELDS),
            *decisions.get(key, ("미결정", "", "")),
        )


def _details(page, snapshot, omitted_extra):
    rows = len(page["data"]["rows"])
    total = page["data"]["total"]
    yield "조회 행수", f"{rows}행 (전체 일치 {total}건)"
    if page["next_cursor"] is not None or rows < total:
        yield (
            "페이지 범위",
            "이 표는 조회 결과 일부만 포함합니다. 처음 또는 다음 페이지와 조회 원본을 확인하세요.",
        )
    yield "요청 ID", page["request_id"]
    yield "조회 응답 시각", page["observed_at"]
    yield "취소 제외 건수", str(page["excluded"]["count"])
    for label, source, name in _PROVENANCE_FIELDS:
        if source == "snapshot":
            yield label, snapshot[name] or "미제공"
    summary = page["partition_provenance_summary"]
    if summary.get("truncated"):
        yield (
            "수집 출처",
            "수집 출처가 일부만 제공됐습니다. 빈 수집 시각은 미확인입니다.",
        )
    elif not summary:
        yield (
            "수집 출처",
            "이 응답에는 수집 시각과 수집 실행 ID가 없습니다. 관측 시각은 수집·공표 시각을 대신하지 않습니다.",
        )
    yield (
        "조회 범위 확인",
        (
            "get_data_coverage는 현재 ACTIVE 스냅샷을 읽습니다. 응답의 provenance.manifest_sha256이 "
            "저장한 조회 응답과 같은지 먼저 확인하세요. 다르면 수록 범위를 이 표에 적용하지 마세요."
        ),
    )
    if omitted_extra:
        yield "조회 경고", "원자료 확장 필드 일부 생략"
    for key, label in (("release", "릴리스 범위"), ("query", "응답의 조회 범위")):
        yield (
            label,
            json.dumps(page["coverage"][key], ensure_ascii=False, sort_keys=True),
        )
    for key, label in (
        ("warnings", "조회 경고"),
        ("limitations", "조회 한계"),
        ("unresolved_gaps", "미해결 공백"),
    ):
        for message in page[key]:
            yield label, message
    for caveat in _CAVEATS:
        yield "유의사항", caveat


def _markdown(value, *, table=False):
    if value is None or value == "":
        return ""
    if type(value) is int:
        return str(value)
    # Code spans prevent inline interpretation, including links. Escape pipes for the table parser.
    text = re.sub(r"\r\n|[\r\n  ]", " ", str(value))
    if table:
        text = text.replace("|", r"\|")
    fence = "`" * (1 + max(map(len, re.findall(r"`+", text)), default=0))
    if text.startswith(("`", " ")) or text.endswith(("`", " ")):
        if text.strip(
            " "
        ):  # CommonMark preserves a span consisting entirely of spaces.
            text = f" {text} "
    return f"{fence}{text}{fence}"


def _csv_cell(value):
    if isinstance(value, str) and (
        value.startswith(("\t", "\r", "\n"))
        or value.lstrip().startswith(("=", "+", "-", "@", "＝", "＋", "－", "＠"))
    ):
        return "'" + value
    return value


_COMPACT_COLUMNS = (
    "단지명",
    "제공 주소",
    "계약일",
    "전용면적(㎡)",
    "층",
    "건축연도",
    "거래금액(원)",
    "보증금(원)",
    "월세(원)",
    "취소 표시(원자료)",
    "취소일",
    "사용자 판단",
    "사유",
    "메모",
)
_ROW_DETAILS = (
    "레코드 ID",
    "거래 유형",
    "자치구 코드",
    "주소 공개 범위",
    "원자료 금액",
    "원자료 단위",
    *(label for label, source, _ in _PROVENANCE_FIELDS if source != "snapshot"),
)


def _markdown_table(columns, rows):
    yield "| " + " | ".join(columns) + " |"
    yield "| " + " | ".join(["---"] * len(columns)) + " |"
    for row in rows:
        yield "| " + " | ".join(_markdown(value, table=True) for value in row) + " |"


def _compact_markdown(cells, ids):
    keys, records = [], []
    for values in cells:
        row = dict(zip(_COLUMNS, values, strict=True))
        records.append(row)
        row_id = row["레코드 ID"]
        ref = row["원자료 참조"]
        item_ref = re.search(r"#(page=[0-9]+&item=[0-9]+)\Z", ref)
        suffix = item_ref[1] if item_ref else ref
        keys.append(row_id[:12] + (f" / {suffix}" if len(ids[row_id]) > 1 else ""))
    yield from _markdown_table(
        ("순번", "키", *_COMPACT_COLUMNS),
        (
            (n, key, *(row[name] for name in _COMPACT_COLUMNS))
            for n, (key, row) in enumerate(zip(keys, records, strict=True), start=1)
        ),
    )
    if records:
        yield ""
        yield "## 후보별 출처 상세"
    for n, (key, row) in enumerate(zip(keys, records, strict=True), start=1):
        yield ""
        yield f"### {n}. {_markdown(key)}"
        for label in _ROW_DETAILS:
            if row[label] is not None:
                yield f"- **{label}**: {_markdown(row[label])}"
        if row["수집 상태"] is None:
            yield "- **수집 정보**: 미확인"


def render_comparison(
    page, decisions, *, output_format="markdown", detail="compact"
) -> str:
    """Render a validated search_transactions envelope without ranking or inference."""
    _enum(output_format, "형식", ("markdown", "csv"))
    _enum(detail, "상세 수준", ("compact", "full"))
    ids, partitions, omitted_extra = _page(page)
    choices = _decisions(decisions, ids)
    snapshot = {
        **page["provenance"],
        "revisions": "; ".join(
            f"{ref['repo_id']}@{ref['commit_sha']}" for ref in page["snapshot_refs"]
        ),
    }
    cells = _cells(page, choices, partitions, snapshot)
    details = _details(page, snapshot, omitted_extra)
    if output_format == "csv":
        stream = StringIO(newline="")
        output = csv.writer(stream)
        output.writerow(("구분", "조회 항목", "조회 내용", *_COLUMNS))
        for label, message in details:
            output.writerow(
                ("조회 정보", label, _csv_cell(message), *([""] * len(_COLUMNS)))
            )
        for row in cells:
            output.writerow(("후보", "", "", *map(_csv_cell, row)))
        return stream.getvalue()
    lines = ["# 서울 아파트 거래사례 비교표", ""]
    lines.extend(f"- **{label}**: {_markdown(message)}" for label, message in details)
    lines.append("")
    lines.extend(
        _markdown_table(_COLUMNS, cells)
        if detail == "full"
        else _compact_markdown(cells, ids)
    )
    return "\n".join(lines) + "\n"
