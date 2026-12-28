# SPDX-License-Identifier: AGPL-3.0-only
"""Build nationwide apartment monthly summaries from an anonymous, pinned HF snapshot."""

from __future__ import annotations

from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import csv
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_HALF_EVEN, localcontext
import contextlib
import hashlib
from functools import lru_cache
from hashlib import file_digest
import json
import os
from pathlib import Path
import re
import tempfile
import threading
import time
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlsplit
from urllib.request import HTTPRedirectHandler, ProxyHandler, build_opener

import pyarrow.parquet as pq

from ..dataset_card import (
    LICENSE_METADATA,
    LICENSE_SCOPE,
    MOLIT_TERMS,
    UNOFFICIAL_EN,
    UNOFFICIAL_KO,
)
from .common import (
    CARD_EDITIONS,
    ISSUES_URL,
    UnsupportedReleaseSchema,
    card_front_matter,
    checked_path,
    full_sha,
    read_existing_card,
    verify_tree,
)

_REGIONAL_EDITION = {**CARD_EDITIONS[0], "regional_scope": True}
_NATIONAL_EDITION = {**_REGIONAL_EDITION, "nationwide": True}
MARKET_CARD_EDITIONS = (
    {**_NATIONAL_EDITION, "publication_scope": True, "safe_ranges": True},
    {**_NATIONAL_EDITION, "publication_scope": True},
    _NATIONAL_EDITION,
    _REGIONAL_EDITION,
    *CARD_EDITIONS,
)
MARKET_CARD_EDITIONS = (
    {**MARKET_CARD_EDITIONS[0], "guide": True},
    *MARKET_CARD_EDITIONS,
)

REPO = "https://huggingface.co/datasets/kapanet-dev/kapa-market-data"
DISTRICTS = dict(
    zip(
        "11110 11140 11170 11200 11215 11230 11260 11290 11305 11320 11350 11380 11410 11440 11470 11500 11530 11545 11560 11590 11620 11650 11680 11710 11740".split(),
        "종로구 중구 용산구 성동구 광진구 동대문구 중랑구 성북구 강북구 도봉구 노원구 은평구 서대문구 마포구 양천구 강서구 구로구 금천구 영등포구 동작구 관악구 서초구 강남구 송파구 강동구".split(),
        strict=True,
    )
)
COVERAGE = ("declared", "observed", "zero", "not_collected")
COMMON = ("year_month", "lawd_code", "gu_name")
SALE = COMMON + (
    "sale_count",
    "cancelled_count",
    "price_q1_manwon",
    "price_median_manwon",
    "price_q3_manwon",
    "price_mean_manwon",
    "price_per_m2_median_manwon",
)
RENT = COMMON + (
    "jeonse_count",
    "wolse_count",
    "jeonse_deposit_median_manwon",
    "wolse_deposit_median_manwon",
    "wolse_monthly_rent_median_manwon",
)
COV_COLS = COMMON + ("sale_status", "rent_status")
ROW_COLS = (
    "contract_date",
    "lawd_code",
    "asset_type",
    "transaction_type",
    "observation_id",
)
KRW = Decimal(10_000)
SIX = Decimal("0.000001")


def require(test, message):
    if not test:
        raise ValueError(message)


class PublicRedirects(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        dest = urlsplit(newurl)
        host = dest.hostname or ""
        require(
            dest.scheme == "https"
            and dest.username is None
            and dest.password is None
            and dest.port in (None, 443)
            and (
                host == "huggingface.co"
                or host.endswith((".cdn.hf.co", ".huggingface.co", ".xethub.hf.co"))
            ),
            "Unexpected HF download redirect",
        )
        return super().redirect_request(req, fp, code, msg, headers, newurl)


def download(url, target=None, expected_hash=None):
    """GET only; no HF client, local token, netrc, cookies, or ambient proxy."""
    for attempt in range(5):
        try:
            with build_opener(ProxyHandler({}), PublicRedirects()).open(
                url, timeout=45
            ) as response:
                if target is None:
                    data = response.read(32 * 1024 * 1024 + 1)
                    require(len(data) <= 32 * 1024 * 1024, "Oversized HF metadata")
                    if expected_hash is not None:
                        require(
                            hashlib.sha256(data).hexdigest() == expected_hash,
                            "Metadata SHA-256 mismatch",
                        )
                    return data
                digest = hashlib.sha256()
                with target.open("wb") as out:
                    while chunk := response.read(256 * 1024):
                        digest.update(chunk)
                        out.write(chunk)
                require(digest.hexdigest() == expected_hash, "Parquet SHA-256 mismatch")
                return None
        except HTTPError as exc:
            status = exc.code
            retry_after = exc.headers.get("Retry-After", "") if exc.headers else ""
            exc.close()
            if status not in {408, 429, 500, 502, 503, 504} or attempt == 4:
                raise ValueError(f"HF GET failed: HTTP {status} ({url})") from None
            pause = (
                min(60, int(retry_after))
                if retry_after.isascii() and retry_after.isdigit()
                else 2**attempt
            )
        except (URLError, TimeoutError, ConnectionError):
            if attempt == 4:
                raise ValueError(f"HF GET failed after retries ({url})") from None
            pause = 2**attempt
        time.sleep(pause)
    raise RuntimeError("Unreachable retry state")


class DownloadCache:
    """Content-addressed store of verified source Parquet bytes for interrupted or repeated builds.

    Files live at ``<root>/sha256/<aa>/<sha256>.parquet`` where the SHA-256 is the digest the
    pinned release manifest records for that path. Bytes enter only after ``download`` verified
    them, via fsync and an atomic rename; every reuse re-hashes the file, and a mismatch is deleted
    and downloaded again. Revision and path select *which* bytes to fetch on a miss, but do not
    change what the bytes are, so the same verified file is shared across builds, verifies and
    later revisions. One build process per cache root at a time.
    """

    def __init__(self, root):
        self.root = checked_path(Path(root))
        self._guard = threading.Lock()
        self._locks = {}
        self.downloads = 0

    @classmethod
    def under(cls, cache_dir):
        """The runtime's ``<data_root>/cache`` convention: one subtree per source repository."""
        return cls(
            Path(cache_dir) / "stats-market" / "--".join(REPO.rsplit("/", 2)[1:])
        )

    def _lock(self, expected):
        with self._guard:
            return self._locks.setdefault(expected, threading.Lock())

    def path(self, expected):
        require(
            isinstance(expected, str) and re.fullmatch(r"[0-9a-f]{64}", expected),
            "Invalid cache digest",
        )
        return checked_path(self.root / "sha256" / expected[:2] / f"{expected}.parquet")

    def get(self, sha, path, expected):
        target = self.path(expected)
        with self._lock(expected):
            if target.is_file() and not target.is_symlink():
                with target.open("rb") as stream:
                    if file_digest(stream, "sha256").hexdigest() == expected:
                        return target
                target.unlink()  # Damaged or truncated by hand: fetch the pinned bytes again.
            target.parent.mkdir(parents=True, exist_ok=True)
            for stale in target.parent.glob(f".{expected}.*.partial"):
                with contextlib.suppress(OSError):
                    stale.unlink()  # Left by a killed download of the same digest.
            fd, temp = tempfile.mkstemp(
                prefix=f".{expected}.", suffix=".partial", dir=target.parent
            )
            os.close(fd)
            temp = Path(temp)
            try:
                self.downloads += 1
                download(resolve_url(sha, path), temp, expected)
                with temp.open("rb+") as stream:
                    os.fsync(stream.fileno())
                os.replace(temp, target)
            except BaseException:
                with contextlib.suppress(OSError):
                    temp.unlink()
                raise
            return target


def metadata(payload):
    def pairs(values):
        result = dict(values)
        require(len(result) == len(values), "Duplicate JSON key")
        return result

    return json.loads(payload, object_pairs_hook=pairs)


def resolve_url(sha, path):
    return f"{REPO}/resolve/{sha}/{quote(path, safe='/')}"


@lru_cache(maxsize=1)
def district_names():
    from ..accumulation import lawd_reference

    codes, *_ = lawd_reference(True)
    names = {item["code"]: item["name"] for item in codes}
    require(
        len(names) == len(codes) and DISTRICTS.keys() <= names.keys(),
        "Invalid region registry",
    )
    return {**names, **DISTRICTS}


def key(record):
    month, district, service = (
        record["deal_ymd"],
        record["lawd_code"],
        record["service_id"],
    )
    require(
        isinstance(month, str)
        and re.fullmatch(r"[0-9]{6}", month)
        and 2006 <= int(month[:4]) <= 9999
        and 1 <= int(month[4:]) <= 12,
        "Invalid coverage month",
    )
    require(district in district_names(), "Unknown RTMS district")
    require(
        service in ("molit-apartment-sale", "molit-apartment-rent"),
        "Unexpected service",
    )
    return month, district, service.rsplit("-", 1)[1]


def load_selection(sha):
    sha = full_sha(sha)
    root = metadata(download(resolve_url(sha, "manifests/release.json")))
    if root.get("schema_version") != "kapa-runtime-release/2":
        raise UnsupportedReleaseSchema("unsupported_release_schema")
    require(
        root.get("data_schema_version") == "kapa-runtime-data/2",
        "Unsupported data schema",
    )
    require(
        isinstance(root.get("release_id"), str)
        and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}", root["release_id"]),
        "Invalid source release ID",
    )
    selected, seen_paths, observations = {}, set(), set()
    global_cov = {name: set() for name in COVERAGE}
    owned_pairs = set()

    def block(manifest):
        coverage = manifest["coverage"]
        cov = {name: {key(raw) for raw in coverage[name]} for name in COVERAGE}
        require(
            all(len(cov[name]) == len(coverage[name]) for name in COVERAGE),
            "Duplicate coverage key",
        )
        require(
            cov["zero"] <= cov["observed"] <= cov["declared"]
            and cov["not_collected"] == cov["declared"] - cov["observed"]
            and coverage["complete"] is (not cov["not_collected"]),
            "Coverage sets disagree",
        )
        pairs = {k[:2] for k in cov["declared"]}
        require(owned_pairs.isdisjoint(pairs), "Coverage blocks overlap")
        owned_pairs.update(pairs)
        local = {}
        for part in manifest["selected_partitions"]:
            k = key(part)
            month, district, kind = k
            rows, observation = part["rows"], part["observation_id"]
            require(
                isinstance(observation, str)
                and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,127}", observation),
                "Invalid observation ID",
            )
            require(
                type(rows) is int
                and rows >= 0
                and part["status"] == ("success" if rows else "zero")
                and part["schema"] == "kapa-runtime-data/2",
                f"Invalid partition metadata: {k}",
            )
            require(k not in local, f"Duplicate current partition: {k}")
            require(
                observation not in observations, "Observation reused across partitions"
            )
            observations.add(observation)
            suffix = (
                f"asset_type=apartment/transaction_type={kind}/lawd_code={district}/"
                f"contract_year={month[:4]}/contract_month={month[4:]}/part-[0-9]{{5}}\\.parquet"
            )
            for file in part["files"]:
                path = file["path"]
                require(
                    re.fullmatch(
                        f"data/(?:observations/{re.escape(observation)}/)?{suffix}",
                        path,
                    )
                    and path not in seen_paths,
                    f"Unexpected or duplicate selected path: {k}",
                )
                require(
                    type(file["rows"]) is int
                    and file["rows"] >= 0
                    and re.fullmatch(r"[0-9a-f]{64}", file["sha256"]),
                    f"Invalid file metadata: {path}",
                )
                seen_paths.add(path)
            require(
                part["files"] and sum(f["rows"] for f in part["files"]) == rows,
                f"Partition/file row counts disagree: {k}",
            )
            local[k] = part
        require(
            local.keys() == cov["observed"]
            and cov["zero"] == {k for k, p in local.items() if not p["rows"]},
            "Selected partitions disagree with observed/zero coverage",
        )
        selected.update(local)
        for name in COVERAGE:
            global_cov[name].update(cov[name])
        return len(local) + sum(map(len, cov.values()))

    block(root)
    for ref in root["coverage_shards"]:
        digest = ref["sha256"]
        require(
            re.fullmatch(r"[0-9a-f]{64}", digest)
            and ref["path"] == f"manifests/coverage/{digest}.json",
            "Invalid coverage shard reference",
        )
        shard = metadata(download(resolve_url(sha, ref["path"]), expected_hash=digest))
        require(
            shard["schema_version"] == "kapa-runtime-coverage/1",
            "Unsupported coverage shard",
        )
        require(block(shard) == ref["entries"], "Coverage shard count mismatch")
    require(global_cov["declared"], "Release has no declared coverage")
    return root["release_id"], selected, global_cov


def display_key(month, district):
    return f"{month[:4]}-{month[4:]}", district, district_names()[district]


def is_cancelled(status, date):
    return date is not None or (
        status is not None and status.strip().upper() not in {"", "N", "0"}
    )


def quantile(values, quartile):
    """Type-7 quantile, exact Decimal interpolation of a sorted input."""
    if not values:
        return None
    index, fraction = divmod((len(values) - 1) * quartile, 4)
    if not fraction:
        return values[index]
    return (values[index] * (4 - fraction) + values[index + 1] * fraction) / 4


def render_decimal(value):
    return (
        ""
        if value is None
        else format(value.quantize(SIX, rounding=ROUND_HALF_EVEN), "f")
    )


def partition_stats(sha, k, partition, tmp, cache=None):
    month, district, kind = k
    is_sale = kind == "sale"
    metrics = (
        (
            "price_krw",
            "area_m2",
            "area_type",
            "cancellation_status",
            "cancellation_date",
        )
        if is_sale
        else ("deposit_krw", "monthly_rent_krw")
    )
    from ..storage.parquet import SCHEMAS

    cols = ROW_COLS + ("source_price_unit",) + metrics
    primary, secondary, tertiary = [], [], []
    counts, audit = Counter(), []
    with localcontext() as ctx:
        ctx.prec = 40
        for file in sorted(partition["files"], key=lambda f: f["path"]):
            path = file["path"]
            if cache is None:
                source = tmp
                download(resolve_url(sha, path), tmp, file["sha256"])
            else:
                source = cache.get(sha, path, file["sha256"])
            file_counts = Counter()
            with pq.ParquetFile(source) as parquet:
                require(
                    parquet.metadata.num_rows == file["rows"],
                    f"Parquet footer row mismatch: {path}",
                )
                require(
                    parquet.schema_arrow.equals(
                        SCHEMAS["kapa-runtime-data/2"], check_metadata=True
                    ),
                    f"Unexpected v2 source schema: {path}",
                )
                for batch in parquet.iter_batches(
                    batch_size=4096, columns=cols, use_threads=False
                ):
                    for row in batch.to_pylist():
                        require(
                            row["source_price_unit"] == "10k-KRW",
                            f"Unexpected source price unit: {path}",
                        )
                        date = row["contract_date"]
                        require(
                            date is not None
                            and (date.year * 100 + date.month) == int(month)
                            and row["lawd_code"] == district
                            and row["transaction_type"] == kind
                            and row["asset_type"] == "apartment"
                            and row["observation_id"] == partition["observation_id"],
                            f"Row key mismatch: {path}",
                        )
                        file_counts["rows"] += 1
                        if is_sale:
                            if is_cancelled(
                                row["cancellation_status"], row["cancellation_date"]
                            ):
                                file_counts["cancelled"] += 1
                                continue
                            price, area = row["price_krw"], row["area_m2"]
                            if price is not None and price > 0:
                                primary.append(Decimal(price) / KRW)
                                if (
                                    area is not None
                                    and area.is_finite()
                                    and area > 0
                                    and row["area_type"] == "exclusive"
                                ):
                                    secondary.append(primary[-1] / area)
                                else:
                                    file_counts["invalid_unit_price_area"] += 1
                            else:
                                file_counts["invalid_sale_price"] += 1
                        else:
                            monthly, deposit = (
                                row["monthly_rent_krw"],
                                row["deposit_krw"],
                            )
                            require(
                                type(monthly) is int and monthly >= 0,
                                f"Missing/negative monthly rent; cannot classify: {path}",
                            )
                            file_counts["wolse" if monthly else "jeonse"] += 1
                            if monthly:
                                tertiary.append(Decimal(monthly) / KRW)
                            if deposit is not None and deposit >= 0:
                                (secondary if monthly else primary).append(
                                    Decimal(deposit) / KRW
                                )
                            else:
                                file_counts["invalid_deposit"] += 1
            if cache is None:
                tmp.unlink()
            require(
                file_counts["rows"] == file["rows"],
                f"Decoded file row mismatch: {path}",
            )
            counts.update(file_counts)
            audit.append({"path": path, "sha256": file["sha256"], **dict(file_counts)})
        require(
            counts["rows"] == partition["rows"], f"Decoded partition row mismatch: {k}"
        )
        primary.sort()
        secondary.sort()
        if is_sale:
            count = counts["rows"] - counts["cancelled"]
            require(
                len(primary) + counts["invalid_sale_price"] == count
                and len(secondary) + counts["invalid_unit_price_area"] == len(primary),
                f"Sale sample accounting: {k}",
            )
            stats = (
                count,
                counts["cancelled"],
                quantile(primary, 1),
                quantile(primary, 2),
                quantile(primary, 3),
                sum(primary) / len(primary) if primary else None,
                quantile(secondary, 2),
            )
        else:
            tertiary.sort()
            require(
                counts["jeonse"] + counts["wolse"] == counts["rows"]
                and len(tertiary) == counts["wolse"]
                and len(primary) + len(secondary) + counts["invalid_deposit"]
                == counts["rows"],
                f"Rent sample accounting: {k}",
            )
            stats = (
                counts["jeonse"],
                counts["wolse"],
                quantile(primary, 2),
                quantile(secondary, 2),
                quantile(tertiary, 2),
            )
        summary = display_key(month, district) + tuple(
            v if isinstance(v, int) else render_decimal(v) for v in stats
        )
    return summary, counts, audit


def national_summary(cov):
    declared = cov["declared"]
    if all(d in DISTRICTS for _, d, _ in declared):
        return None
    return {
        "registry_size": len(district_names()),
        "declared_regions": len({d for _, d, _ in declared}),
        "observed_regions": {
            kind: len({d for _, d, k in cov["observed"] if k == kind})
            for kind in ("sale", "rent")
        },
    }


def national_card(sha, release, cov, counts, end, revision=None):
    info = national_summary(cov)
    citation = full_sha(revision) if revision is not None else "main"
    observed = info["observed_regions"]
    source = f"https://huggingface.co/datasets/kapanet-dev/kapa-market-data/tree/{full_sha(sha)}"
    text = f"""---
language: [ko]
{LICENSE_METADATA}
configs:
- config_name: sale
  data_files: monthly_gu_sale.csv
- config_name: rent
  data_files: monthly_gu_rent.csv
- config_name: coverage
  data_files: coverage.csv
---
# 전국 아파트 매매·전월세 월별 실거래 요약

{UNOFFICIAL_KO}

{UNOFFICIAL_EN}

국토교통부 실거래가 [원본 판본]({source})의 계약월·시군구별 집계다.
전국 {info["registry_size"]}개 대상 지역 중 원본에 명시된 지역은 {info["declared_regions"]}개다.
빈 응답을 포함해 매매 {observed["sale"]}개, 임대 {observed["rent"]}개 지역에서 한 달 이상 응답을 확인했다.
모든 지역의 모든 달을 수집했다는 의미는 아니다.

각 구성은 train 단일 split이다. 월별 거래 수준을 비교할 때 아래 구성을 선택한다.

- sale · monthly_gu_sale.csv · {counts["monthly_gu_sale.csv"]:,}행. 매매 건수와 해제 건수, 거래가격 사분위수·평균(만원), 면적당 중위가격(만원/㎡).
- rent · monthly_gu_rent.csv · {counts["monthly_gu_rent.csv"]:,}행. 전세·월세 건수, 보증금과 월세 중위값(만원).
- coverage · coverage.csv · {counts["coverage.csv"]:,}행. 2006-01부터 {end}까지 현재 기준표로 구성한 조회 범위다. 과거 행정구역의 존속을 보장하지 않는다.

예를 들어 coverage.csv에서 year_month와 5자리 lawd_code로 조회하고 sale_status가 observed인 행만 같은 키의 매매 통계와 연결한다.
gu_name은 표시명이다. zero는 수집 결과 0건, not_collected는 명시된 미수집, not_in_manifest는 원본에 없는 범위다.
누락은 0건으로 보정하지 않는다. 구성 변화와 취소·정정 신고로 월별 통계는 바뀔 수 있다.
원본 갱신 시 변경 구간을 재집계한다. [통계 데이터 판본](https://huggingface.co/datasets/kapanet-dev/kapa-market-stats/tree/{citation})을 인용할 때는 조회한 커밋 SHA와 조회일, provenance.json의 source_revision을 함께 기록한다. main은 변경될 수 있다.

## 라이선스

{LICENSE_SCOPE}
{MOLIT_TERMS}
"""
    return text.replace("\n", "\r\n").encode("utf-8")


def coverage_rows(cov):
    districts = (
        DISTRICTS
        if all(k[1] in DISTRICTS for k in cov["declared"])
        else district_names()
    )
    last = max(k[0] for k in cov["declared"])
    end = int(last[:4]) * 12 + int(last[4:]) - 1
    for index in range(2006 * 12, end + 1):
        year, month0 = divmod(index, 12)
        month = f"{year:04d}{month0 + 1:02d}"
        for district in sorted(districts):
            statuses = []
            for kind in ("sale", "rent"):
                k = (month, district, kind)
                statuses.append(
                    next(
                        (
                            n
                            for n in ("zero", "observed", "not_collected")
                            if k in cov[n]
                        ),
                        "not_in_manifest",
                    )
                )
            yield (*display_key(month, district), *statuses)


def write_csv(path, header, rows):
    count = 0
    with path.open("w", encoding="utf-8", newline="") as out:
        writer = csv.writer(out, lineterminator="\n")
        writer.writerow(header)
        for row in rows:
            writer.writerow(row)
            count += 1
    return count


def build(
    sha, output, workers, card_data_revision=None, cache=None, *, regional_scope=True
):
    return _build(
        sha,
        output,
        workers,
        card_data_revision,
        cache=cache,
        regional_scope=regional_scope,
    )


def _build(
    sha,
    output,
    workers,
    card_data_revision,
    *,
    original_card=None,
    cache=None,
    regional_scope=True,
    prepare=None,
):
    sha = full_sha(sha)
    require(type(workers) is int and 1 <= workers <= 8, "Expected 1..8 workers")
    output = checked_path(output)
    require(not output.exists(), "Expected a new output directory")
    output.parent.mkdir(parents=True, exist_ok=True)
    release, selected, cov = load_selection(sha)
    calculate = partition_stats if prepare is None else prepare(selected)
    # New output only: validate all data before promoting a same-volume staging directory.
    with tempfile.TemporaryDirectory(prefix=".hf-stats-", dir=output.parent) as work:
        stage = Path(work)
        ready = stage / "result"
        ready.mkdir()
        keys = sorted(selected)
        summaries, totals = (
            {"sale": [], "rent": []},
            {"sale": Counter(), "rent": Counter()},
        )
        audits = []
        downloads = [stage / f"download-{i}" for i in range(workers)]
        for directory in downloads:
            directory.mkdir()
        with ThreadPoolExecutor(max_workers=workers) as pool:
            for offset in range(0, len(keys), workers):
                block = keys[offset : offset + workers]
                tasks = [
                    pool.submit(
                        calculate,
                        sha,
                        k,
                        selected[k],
                        downloads[i] / "raw.parquet",
                        cache,
                    )
                    for i, k in enumerate(block)
                ]
                for k, task in zip(block, tasks, strict=True):
                    summary, count, audit = task.result()
                    kind = k[2]
                    summaries[kind].append(summary)
                    totals[kind].update(count)
                    audits.extend(audit)
        s, r = totals["sale"], totals["rent"]
        sale_rows, rent_rows = summaries["sale"], summaries["rent"]
        require(
            sum(row[3] for row in sale_rows) == s["rows"] - s["cancelled"]
            and sum(row[4] for row in sale_rows) == s["cancelled"],
            "Aggregated sale counts do not reconcile",
        )
        require(
            sum(row[3] + row[4] for row in rent_rows) == r["rows"],
            "Aggregated rent counts do not reconcile",
        )
        table_counts = {
            "monthly_gu_sale.csv": write_csv(
                ready / "monthly_gu_sale.csv", SALE, sale_rows
            ),
            "monthly_gu_rent.csv": write_csv(
                ready / "monthly_gu_rent.csv", RENT, rent_rows
            ),
            "coverage.csv": write_csv(
                ready / "coverage.csv", COV_COLS, coverage_rows(cov)
            ),
        }
        last = max(m for m, d, k in cov["declared"])
        args = sha, release, selected, sale_rows, table_counts, f"{last[:4]}-{last[4:]}"
        editions = MARKET_CARD_EDITIONS if regional_scope else CARD_EDITIONS
        summary = national_summary(cov)
        card = (
            national_card(sha, release, cov, table_counts, args[-1], card_data_revision)
            if summary
            else readme_bytes(*args, card_data_revision, **editions[0])
        )
        if not summary and original_card is not None and card != original_card:
            for edition in editions[1:]:
                candidate = readme_bytes(*args, card_data_revision, **edition)
                if candidate == original_card:
                    card = candidate
                    break
        (ready / "README.md").write_bytes(card)
        report = {
            **({"regional_coverage": summary} if summary else {}),
            "source_revision": sha,
            "source_release": release,
            "output_csv_rows": table_counts,
            "coverage_service_cells": {
                **{n: len(cov[n]) for n in COVERAGE},
                "not_in_manifest": table_counts["coverage.csv"] * 2
                - len(cov["declared"]),
            },
            "source_sale": {
                **dict(s),
                "non_cancelled": s["rows"] - s["cancelled"],
                "cancelled": s["cancelled"],
            },
            "source_rent": {**dict(r), "jeonse": r["jeonse"], "wolse": r["wolse"]},
            "checks_passed": [
                "manifest coverage and unique selection",
                "all input SHA-256 values",
                "manifest/footer/decoded row counts",
                "source row partition keys",
                "sale and rent sample accounting",
                "output transaction count reconciliation",
            ],
            "files": sorted(audits, key=lambda f: f["path"]),
        }
        with (ready / "provenance.json").open(
            "w", encoding="utf-8", newline="\n"
        ) as out:
            json.dump(report, out, ensure_ascii=False, sort_keys=True, indent=2)
            out.write("\n")
        ready.rename(output)
    return report


# Peer comparisons cite immutable editions, not the current head. October district
# projection from kapa-market-data@efa902db5ef6b3f2adc6377d97b1a011aeca7188.
REFERENCE_OCT_DISTRICTS = "11110 11140 11170 11200 11215 11230 11260 11290 11305 11320 11350 11380 11410 11440 11470 11500 11530 11545 11560 11590 11620".split()


def month_ranges(pairs):
    """Run-length encode counts, never bridging an unobserved month."""
    counts = Counter(month for month, _ in pairs)
    runs = []
    previous = None
    for month, count in sorted(counts.items()):
        index = int(month[:4]) * 12 + int(month[4:])
        display = f"{month[:4]}-{month[4:]}"
        if runs and index == previous + 1 and count == runs[-1][2]:
            runs[-1] = (runs[-1][0], display, count)
        else:
            runs.append((display, display, count))
        previous = index
    return [(a if a == b else f"{a}~{b}", n) for a, b, n in runs]


def scope_text(pairs):
    runs = month_ranges(pairs)
    scope = "과 ".join(f"{period}({n}개 구)" for period, n in runs)
    comparison = ", ".join(
        f"**{period}은 {n}개 구만**" if n < len(DISTRICTS) else f"{period}은 {n}개 구"
        for period, n in runs
    )
    return scope or "관측 없음", comparison or "관측 없음"


def market_example(sha, revision, citation, selected, sale_rows, *, namespace):
    # Prefer a non-provisional month and Gangnam if there is a usable median.
    latest = max((k[0] for k in selected), default=None)
    candidates = [
        r for r in sale_rows if r[SALE.index("price_median_manwon")] not in (None, "")
    ]
    if not candidates:
        return "매매 중위가를 인용할 수 있는 관측 표본이 없다.\n\n## 실무에서 인용할 때\n\n> 수치 예시 없음.\n"
    row = max(
        candidates,
        key=lambda r: (r[0].replace("-", "") != latest, r[1] == "11680", r[0], r[1]),
    )
    ym, district, gu = row[:3]
    fetched = selected[ym.replace("-", ""), district, "sale"].get("fetched_at")
    collection, collection_zone = "미상", ""
    if fetched:
        instant = datetime.fromisoformat(fetched.replace("Z", "+00:00"))
        require(instant.utcoffset() is not None, "Collection timestamp lacks timezone")
        collection = instant.astimezone(timezone(timedelta(hours=9))).date().isoformat()
        collection_zone = "KST, "
    return f"""**pandas가 있는 경우** — {gu}의 {ym[:4]}년 {int(ym[5:])}월 매매 중위가를 읽되, 관측되지 않은 구·월을 0으로 채우지 않는다.

```python
import pandas as pd

rev = "{revision}"
base = f"https://huggingface.co/datasets/{namespace}/kapa-market-stats/resolve/{{rev}}/"
keys = ["year_month", "lawd_code", "gu_name"]
sale = pd.read_csv(base + "monthly_gu_sale.csv", dtype={{"lawd_code": str}})
coverage = pd.read_csv(base + "coverage.csv", dtype={{"lawd_code": str}})
rows = coverage.merge(sale, on=keys, how="left", validate="one_to_one")
print(rows.loc[(rows.year_month == "{ym}") & (rows.lawd_code == "{district}"),
               ["gu_name", "sale_status", "sale_count", "price_median_manwon"]])
```

## 실무에서 인용할 때

> **인용 예:** 국토교통부 실거래가 공개시스템 · `{namespace}/kapa-market-stats` {citation} · `monthly_gu_sale.csv`(`sale`), `coverage.csv` · 서울 {gu} 아파트, {ym} 계약, 비해제 매매 중위가(만원). 이 구·월 매매 원자료 수집일: {collection}({collection_zone}[원본 매니페스트](https://huggingface.co/datasets/{namespace}/kapa-market-data/resolve/{sha}/manifests/release.json)의 `fetched_at`). 조회일: {{직접 읽은 날짜, KST}}.
"""


def readme(
    sha,
    release,
    selected,
    sale_rows,
    table_counts,
    coverage_end,
    card_data_revision=None,
    *,
    namespace="kapanet-dev",
    legacy_license=False,
    license_scope=LICENSE_SCOPE,
    enriched=False,
    guide=False,
    regional_scope=False,
    nationwide=False,
    publication_scope=False,
    safe_ranges=False,
):
    revision = (
        full_sha(card_data_revision) if card_data_revision is not None else "main"
    )
    hint = "인용할 때 HF 커밋 SHA를 함께 기록한다."
    link_label = "같은 판의" if card_data_revision else "최신판"
    citation_hint = (
        "수치를 인용할 때는 고정 링크를 사용한다." if card_data_revision else hint
    )
    citation = f"@ `{revision}`" if card_data_revision else f"({hint})"
    sale_pairs, rent_pairs = (
        {(m, d) for m, d, k in selected if k == kind} for kind in ("sale", "rent")
    )
    require(
        all(d in DISTRICTS for _, d in sale_pairs | rent_pairs),
        "National card required",
    )
    if sale_pairs == rent_pairs:
        scope, comparison = scope_text(sale_pairs)
        first = min((m for m, d in sale_pairs), default=None)
        limit_note = (
            f"{first[:4]}-{first[4:]}의 {sum(m == first for m, d in sale_pairs)}개 구는"
            if first
            else "표에 표시한 관측 범위는"
        )
    else:
        sale, rent = scope_text(sale_pairs), scope_text(rent_pairs)
        scope, comparison = (f"매매: {a}; 전월세: {b}" for a, b in zip(sale, rent))
        limit_note = "서비스별 관측 구는"
    sale_count, rent_count, coverage_count = (
        table_counts[f]
        for f in ("monthly_gu_sale.csv", "monthly_gu_rent.csv", "coverage.csv")
    )
    example = market_example(
        sha, revision, citation, selected, sale_rows, namespace=namespace
    )
    license_field = "" if legacy_license else f"{LICENSE_METADATA}\n"
    notice = "" if legacy_license else f"{UNOFFICIAL_KO}\n\n{UNOFFICIAL_EN}\n\n"
    license_section = (
        "" if legacy_license else f"## 라이선스\n\n{license_scope}\n{MOLIT_TERMS}\n\n"
    )
    if enriched and legacy_license:
        raise ValueError("The enriched card needs the current license text")
    text = f"""---
language: [ko]
{license_field}configs:
- config_name: sale
  data_files: monthly_gu_sale.csv
- config_name: rent
  data_files: monthly_gu_rent.csv
- config_name: coverage
  data_files: coverage.csv
---
# 서울 아파트 매매·전월세 월별 실거래 요약

{notice}데이터셋 ID: `{namespace}/kapa-market-stats`

이 판의 실제 관측 범위: 계약 연월 {scope}. `monthly_gu_sale.csv` {sale_count:,}행, `monthly_gu_rent.csv` {rent_count:,}행, `coverage.csv` {coverage_count:,}행(2006-01~{coverage_end} × {len(DISTRICTS)}개 구).

## 세 데이터 비교

| 자료 | 한 행 · 지역 | 단위 | 이 판의 수록 기간과 한계 | 갱신 방식 |
|---|---|---|---|---|
| [개별 거래 · kapa-market-data](https://huggingface.co/datasets/{namespace}/kapa-market-data/tree/efa902db5ef6b3f2adc6377d97b1a011aeca7188) | 서울 아파트 매매·전월세 신고 1건(매매 해제 포함) | 거래금액·보증금: 원, 월세액: 원/월, 면적: ㎡ | `daily-20261203-2006`: 계약월 2025-10~2026-12. 2025-10은 {len(REFERENCE_OCT_DISTRICTS)}개 구, 최신 월은 잠정 | 수집한 관측을 누적하고 릴리스마다 선택분 갱신 |
| [구·월 요약 · kapa-market-stats](https://huggingface.co/datasets/{namespace}/kapa-market-stats/tree/{revision}) | 서울 자치구 × 계약월(매매·전월세 별도 표) | 건, 만원, 만원/㎡, 만원/월 | 원본 `{release}`: {comparison}. 최신 월은 잠정이며 **0건 ≠ 거래 없음** | 고정한 원본 판본에서 재집계할 때 수동 갱신 |
| [주간 지수 · rone-stats](https://huggingface.co/datasets/{namespace}/rone-stats/tree/3367094df62f291dda0cbdf717e7343d1c0621cb) | 전국 또는 서울 × 조사 주차(매매·전세 별도 표) | 아파트 가격지수(2026-07-06=100) | 2025년 50주~2026년 49주(52주). **토지 지가변동률이 아니므로 시점수정에 대체 금지** | 한국부동산원 주간 공표값을 수동 갱신 |

## 범위와 해석의 한계

- **거래를 비교할 때는 먼저 판본을 맞춘다.** {limit_note} **구·월 요약에 사용한 원본 판본**의 범위다. 원본은 이후에도 누적된다. 원본에서 거래를 셀 때는 해당 리비전의 `manifests/release.json`이 선택한 파일만 사용한다. 모든 Parquet를 합치면 과거 관측분이 중복된다. 최신 계약월의 수치는 잠정치로, 추가 신고·해제에 따라 달라질 수 있다.
- **0건이나 빈칸은 ‘거래 없음’의 증거가 아니다.** 구·월 요약에서 행이 없으면 `coverage`의 상태로 미수집과 선언 범위 밖을 구분한다. 수록 기간 밖은 조회 대상이 아니다. 행이 있어도 해제 제외로 비해제 건수가 0일 수 있고, 가격·면적 조건에 맞는 표본이 없으면 지표는 빈칸이다.
- **주간 아파트 가격지수는 토지 지가변동률이 아니다.** 기준시점 2026-07-06의 지수 수준을 100으로 나타낸 값이지, 가격(원)이나 주간 변동률(%)이 아니다. 토지의 시점수정에 이 지수를 대신 쓰지 않는다. 거래 한 건, 구·월 중위가 또는 지역 지수를 개별 물건의 시가로 전용하지 않는다. 이 자료는 법적 정확성이나 가격 판단의 타당성을 보증하지 않는다.

## 설치 없이 읽기

[Dataset Viewer](https://huggingface.co/datasets/{namespace}/kapa-market-stats/viewer/sale/train)에서 `sale`(매매), `rent`(전월세), `coverage`(관측 상태) 중 하나와 `train`을 선택한다. 설치 없이 `year_month`와 `gu_name`으로 같은 구·월을 찾을 수 있다. 예를 들어 매매 중위가를 인용하기 전에 `coverage`에서 같은 구·월의 `sale_status`를 확인한다.

**브라우저에서 {link_label} CSV 받기:** [매매](https://huggingface.co/datasets/{namespace}/kapa-market-stats/resolve/{revision}/monthly_gu_sale.csv?download=true) · [전월세](https://huggingface.co/datasets/{namespace}/kapa-market-stats/resolve/{revision}/monthly_gu_rent.csv?download=true) · [관측 상태](https://huggingface.co/datasets/{namespace}/kapa-market-stats/resolve/{revision}/coverage.csv?download=true). 위 뷰어는 최신판을 표시할 수 있으므로, {citation_hint}

{example}>
> 다른 구·월은 해당 관측의 수집일을 확인한다. 집계일은 `provenance.json`에 없으므로 수집일·조회일로 대신 쓰지 않는다. 이 자료는 시장 동향을 설명하는 참고 통계다. 법적 검증을 대신하지 않으며, 이것만으로 개별 물건의 가액을 결론 내리지 않는다.

{license_section}## 출처

- 국토교통부 [실거래가 공개시스템](https://rt.molit.go.kr/) · 공공데이터포털 [아파트 매매 실거래가 자료 (15126469)](https://www.data.go.kr/data/15126469/openapi.do) · [아파트 전월세 실거래가 자료 (15126474)](https://www.data.go.kr/data/15126474/openapi.do)
- [원 데이터셋 {namespace}/kapa-market-data](https://huggingface.co/datasets/{namespace}/kapa-market-data/tree/{sha}), HF 커밋 `{sha}`, 릴리스 `{release}`.
- [릴리스 매니페스트](https://huggingface.co/datasets/{namespace}/kapa-market-data/resolve/{sha}/manifests/release.json)의 `selected_partitions[].files[]`에 있는 현재 선택분만 사용했다. 과거 리비전·비선택 관측을 합치거나 거래 행을 추가로 중복 제거하지 않았다.

## 계산 기준

- 서울 25개 구의 **계약 연월**과 5자리 시군구 코드로 집계했다.
- 매매 해제: 해제일이 있거나, 해제 상태를 공백 제거·대문자화한 값이 비어 있지 않고 `N`, `0`도 아니면 해제다. `cancelled_count`에만 세고 나머지 매매 통계에서는 제외했다. 해제 건수도 원계약 월 기준이다.
- 매매 거래금액은 양수인 `price_krw`만 사용한다. 전용면적당 중위가는 각 거래의 금액을 전용면적(`area_type=exclusive`, 양수인 `area_m2`)으로 나눈 값의 중위수다. 면적 누락·비양수·비전용은 이 지표에서만 제외한다. 금액·면적 지표에서 빠진 비해제 행도 `sale_count`에는 포함한다.
- 전월세: `monthly_rent_krw`가 0이면 전세, 양수면 월세다. 누락·음수 월세액은 전세로 바꾸지 않고 생성을 중단한다. 보증금은 유형별로 집계하며 누락·음수 값은 보증금 중위수에만 포함하지 않는다. 월세 중위수는 월세 행만 사용한다(전세의 0을 섞지 않음). 신규·갱신은 구분하지 않는다.
- 금액은 원본 원 단위 값을 10,000으로 나눈 만원이다. 사분위수와 중위수는 정렬된 값의 `(n-1)×p` 위치를 선형보간한다(`p` = 0.25, 0.50, 0.75). 평균은 산술평균이다. 수치 지표는 소수점 6자리까지 반올림하며 정확히 중간이면 짝수 방향으로 반올림한다. 적격 표본이 없으면 값은 빈칸이다.

## 열과 단위

| 파일 | 열 | 의미·단위 |
|---|---|---|
| 세 CSV 공통 | `year_month`, `lawd_code`, `gu_name` | 계약 연월 `YYYY-MM`, 5자리 시군구 코드, 구 이름 |
| `monthly_gu_sale.csv` | `sale_count`, `cancelled_count` | 비해제 매매와 해제 매매 건수(건) |
| 〃 | `price_q1_manwon`, `price_median_manwon`, `price_q3_manwon`, `price_mean_manwon` | 거래금액 1사분위·중위·3사분위·평균(만원) |
| 〃 | `price_per_m2_median_manwon` | 거래별 전용면적당 가격의 중위수(만원/㎡) |
| `monthly_gu_rent.csv` | `jeonse_count`, `wolse_count` | 전세·월세 건수(건) |
| 〃 | `jeonse_deposit_median_manwon`, `wolse_deposit_median_manwon` | 유형별 보증금 중위수(만원) |
| 〃 | `wolse_monthly_rent_median_manwon` | 월세 거래의 월세액 중위수(만원/월) |
| `coverage.csv` | `sale_status`, `rent_status` | 각 서비스의 관측 상태(아래 참조) |

같은 서비스 내에서 **연월 → 시군구 코드**로 오름차순 정렬했다. `provenance.json`은 원본 파일별 SHA-256·행 수와 검증 결과를 기록한다.

## 커버리지 주의

`coverage.csv`는 2006-01부터 매니페스트의 마지막 선언 월까지 25개 구를 표시한다. 매매·전월세 통계 CSV는 해당 서비스의 관측분만 담고, 미수집은 행을 만들지 않는다.

- `observed`: 매니페스트에서 수집했고 원천 행이 있다. 매매가 모두 해제된 경우 `sale_count`는 0이어도 `observed`다.
- `zero`: 매니페스트에서 수집했으나 원천 행이 0건이다. 통계 CSV에는 건수 0과 빈 수치 지표가 기록된다.
- `not_collected`: 매니페스트의 선언 범위에 속하나 미수집이다.
- `not_in_manifest`: 해당 구·월·서비스가 이 리비전의 선언 범위에 없다. 수집 또는 거래 0건의 근거가 아니다.

아직 누적 중인 데이터다. 이 파일을 서울 전체 기간의 전수 통계로 해석하지 않는다. 구·월마다 수집 시점이 다를 수 있고, 최신 월은 신고·해제 반영에 따라 바뀔 수 있다.
"""
    if enriched:
        text = enrich_card(
            text,
            sha,
            release,
            selected,
            table_counts,
            coverage_end,
            revision,
            comparison,
            card_data_revision is not None,
            namespace,
        )
    if regional_scope:
        text = _once(
            text,
            "## 범위와 해석의 한계\n\n",
            "## 범위와 해석의 한계\n\n" + MARKET_REGIONAL_SCOPE,
        )
        text = text.replace(
            "서울 아파트 매매·전월세 월별 실거래 요약",
            "아파트 매매·전월세 월별 실거래 요약",
        )
    if nationwide:
        text = _once(
            text, "서울 아파트 시장의 구·월 단위 흐름", "아파트 시장의 지역·월별 흐름"
        )
        scope = MARKET_REGIONAL_SCOPE.replace("17개 시도", "해당 시점의 시도")
        text = _once(text, MARKET_REGIONAL_SCOPE, scope + NATIONAL_RONE_SCOPE)
    if publication_scope:
        text = _once(
            text,
            "이 통계들은 별도 데이터셋 `rone-stats`에서 제공하는 항목이다. 판을 갱신할 때마다 `metadata/tables.json`에서 수록 표를 확인하고",
            "R-ONE 원천에 있는 월간 아파트 가격지수 3종과 지가변동률이 모두 Hugging Face에 공개되는 것은 아니다. "
            "`rone-stats`에서 조회할 판의 같은 커밋에 있는 `metadata/tables.json`의 수록 표와 "
            "`manifests/release.json`의 `files[]`에 기록된 데이터 파일을 대조해 실제 공개 여부를 확인한다. "
            "판을 갱신할 때마다",
        )
    if guide:
        text = text.replace(
            "서울 아파트 매매·전월세 신고 1건", "아파트 매매·전월세 신고 1건"
        )
        text += (
            "\n## HF에서 표 선택하기\n\n"
            "subset(config)은 표 이름입니다. `sale`은 매매, `rent`는 전월세 월별 요약이고 `coverage`는 수집 상태표입니다. 거래량을 비교하기 전에 같은 지역·월의 수집 상태를 확인하세요. "
            "각 표의 `train`은 전체 공개 행을 담은 단일 split이며 학습·평가 구분이 없습니다. "
            "예를 들어 Viewer에서 `sale` → `train`을 선택하세요.\n\n"
            "개별 거래 원자료의 전국 수집은 목표입니다. 매매와 임대차 각각 해당 원본 판의 "
            "지역·계약월 선택 내역을 확인하세요.\n"
        )
    return render_month_ranges(text) if safe_ranges else text


def render_month_ranges(text):
    """Keep paired month separators from opening Markdown strikethrough on HF."""
    return re.sub(r"(?<=[0-9]{4}-[0-9]{2})~(?=[0-9]{4}-[0-9]{2})", "–", text)


NATIONAL_RONE_SCOPE = """- **전국 아파트 매매·전세·월세 가격지수**는 R-ONE 월간 표(각각 `A_2024_00045`, `A_2024_00050`, `A_2024_00055`)에서 확인한다. 주간 매매·전세 표와 구분한다. 지역은 `cls_id`와 `cls_fullnm`으로 식별한다.
- **전국 월간 지가변동률**은 지역별(`land_region`)에서 `cls_id`·`cls_fullnm`을, 용도지역별(`land_zoning`)과 이용상황별(`land_use`)에서 지역 `grp_id`·`grp_fullnm`과 세부 분류 `cls_id`·`cls_fullnm`을 함께 확인한다.
- 이 통계들은 별도 데이터셋 `rone-stats`에서 제공하는 항목이다. 판을 갱신할 때마다 `metadata/tables.json`에서 수록 표를 확인하고 월별(`period_raw`)로 전국 집계·해당 시점의 시도·하위 지역과 분류의 누락을 원표와 대조한다. 모든 시점의 전국 수록을 보장하지 않는다.

"""


def _once(text, old, new):
    require(text.count(old) == 1, "Card template anchor missing or repeated")
    return text.replace(old, new)


def _block(text, start, end, new):
    """Replace ``start`` up to (not including) ``end``; both anchors must be unique."""
    require(
        text.count(start) == 1 and text.count(end) == 1,
        "Card template anchor missing or repeated",
    )
    a, b = text.index(start), text.index(end)
    require(a < b, "Card template anchors out of order")
    return text[:a] + new + text[b:]


def _fill(template, **values):
    for name, value in values.items():
        template = template.replace(f"@{name}@", value)
    require("@" not in template.replace("@ `", ""), "Unfilled card placeholder")
    return template


MARKET_AUDIENCE = """## 대상과 용도

- **대상:** 서울 아파트 시장의 구·월 단위 흐름을 빠르게 확인하려는 감정평가 실무자, 감정평가사 수험생, 연구자.
- **쓰기 좋은 곳:** 감정평가서·의견서의 시장 동향 설명(거래량·중위가 추이), 사례를 고르기 전 구·월별 거래 밀도 확인, 개별 거래 자료(`kapa-market-data`)를 읽기 전의 개관.
- **쓰지 않을 곳:** 개별 물건의 가액 결론, 거래사례비교법의 사례 대용, 토지의 시점수정(지가변동률은 `rone-stats`), 법령·실무기준 적용의 근거. 비공식 파생 통계이며 법적 검증을 대신하지 않는다.

## 데이터 비교

이 카드는 다른 데이터셋의 판을 고정하지 않는다. 아래 원본 행은 이 판을 만들 때 실제로 읽은 원본 매니페스트에서 생성했고, 나머지는 각 카드로 안내한다.

| 자료 | 한 행 · 지역 | 단위 | 이 판과의 관계 | 갱신 방식 |
|---|---|---|---|---|
| [개별 거래 · kapa-market-data](https://huggingface.co/datasets/@NS@/kapa-market-data/tree/@SHA@) | 서울 아파트 매매·전월세 신고 1건(매매 해제 포함) | 거래금액·보증금: 원, 월세액: 원/월, 면적: ㎡ | **이 요약의 원본 판** `@RELEASE@`(커밋 `@SHORT@`): 매니페스트가 선택한 계약월 @SOURCE_SCOPE@. 원본은 이후 릴리스에서 계속 누적되므로 최신 범위는 [그 카드](https://huggingface.co/datasets/@NS@/kapa-market-data)에서 확인 | 수집한 관측을 누적하고 릴리스마다 선택분 갱신 |
| [구·월 요약 · kapa-market-stats](https://huggingface.co/datasets/@NS@/kapa-market-stats/tree/@REVISION@) (이 데이터셋) | 서울 자치구 × 계약월(매매·전월세 별도 표) | 건, 만원, 만원/㎡, 만원/월 | 원본 `@RELEASE@`: @COMPARISON@. 최신 월(@END@)은 잠정이며 **0건 ≠ 거래 없음** | 고정한 원본 판본에서 재집계할 때 수동 갱신 |
| [주간 아파트 지수 · rone-stats](https://huggingface.co/datasets/@NS@/rone-stats) (`sale`·`jeonse`) | 전국 또는 서울 × 조사 주차 | 아파트 가격지수(기준시점 = 100, 기준은 그 판의 `base_period`) | 수록 주차·기준시점은 [rone-stats 카드](https://huggingface.co/datasets/@NS@/rone-stats)와 그 판의 `manifests/release.json`에서 확인. **토지 지가변동률이 아니므로 시점수정에 대체 금지** | 한국부동산원 주간 공표값을 수동 갱신 |
| [월간 지가변동률 · rone-stats](https://huggingface.co/datasets/@NS@/rone-stats/viewer/land_zoning/train) (`land_region`·`land_zoning`·`land_use`) | 지역 × 월, 지역 × 용도지역 또는 이용상황 × 월 | % (전월 대비 변동률, 지수 아님) | 토지 시점수정에 쓰는 자료. 수록 기간은 rone-stats 카드에서 확인 | 한국부동산원 월간 공표값을 수동 갱신 |

"""

MARKET_INDEX_BULLET = (
    "- **주간 아파트 가격지수는 토지 지가변동률이 아니다.** `rone-stats`의 `sale`·`jeonse`는 기준시점을 100으로 둔 "
    "지수 수준이지, 가격(원)이나 주간 변동률(%)이 아니다. 토지의 시점수정에 이 지수나 이 요약의 중위가 변화를 "
    "대신 쓰지 않는다. 거래 한 건, 구·월 중위가 또는 지역 지수를 개별 물건의 시가로 전용하지 않는다. "
    "이 자료는 법적 정확성이나 가격 판단의 타당성을 보증하지 않는다."
)

MARKET_REGIONAL_SCOPE = """- **전국 수집 목표**는 지역별로 공표되는 모든 대상 데이터셋에서 각 시점의 원천이 공표하는 전국 전 지역과 세부 분류다. 전국 집계, 17개 시도, 원천에 있는 시군구·하위 지역을 포함한다. 첫 수집 지역은 서울이었다.
- **이 판의 실거래 요약**은 서울 자치구만 수록한다. 전국 집계나 부산 등 다른 지역의 매매·전월세 요약은 이 판에서 조회할 수 없다. 자치구와 계약월별 관측 여부는 `coverage.csv`에서 확인한다.

"""

MARKET_DUCKDB = """**DuckDB가 있는 경우** — 강남구(`11680`)의 관측 상태와 매매 요약을 함께 읽는다(https 읽기는 `httpfs` 확장을 쓴다).

```sql
SELECT c.year_month, c.gu_name, c.sale_status, s.sale_count, s.price_median_manwon
FROM read_csv('@BASE@coverage.csv', types = {'year_month': 'VARCHAR', 'lawd_code': 'VARCHAR'}) AS c
LEFT JOIN read_csv('@BASE@monthly_gu_sale.csv', types = {'year_month': 'VARCHAR', 'lawd_code': 'VARCHAR'}) AS s
  USING (year_month, lawd_code, gu_name)
WHERE c.lawd_code = '11680' AND c.sale_status <> 'not_in_manifest'
ORDER BY c.year_month;
```

"""

MARKET_TIME_ADJUSTMENT = """>
> **시점수정은 이 자료로 하지 않는다.** 공시지가기준법의 시점수정은 「감정평가에 관한 규칙」 제14조 제2항 제2호에 따라 지가변동률을 적용한다. 비교표준지가 있는 시·군·구의 같은 용도지역 지가변동률은 [`rone-stats`의 `land_zoning`](https://huggingface.co/datasets/@NS@/rone-stats/viewer/land_zoning/train)에 있다. 이 요약의 중위가 변화나 주간 아파트 지수로 대신하지 않으며, 적용 전에 기준시점에 적용되는 조문과 감정평가 실무기준 원문을 확인한다.
"""

MARKET_TAIL = r"""
## 무결성 확인(해시)

게시된 파일이 그대로인지, 집계에 쓴 원본이 고정 판과 같은지 확인한다. `rev`에는 아래 `인용`의 커밋 SHA를 넣는다.

1. **이 데이터셋의 파일:** CSV·`provenance.json`·`README.md`는 일반 Git 파일이다. HF 트리 API가 주는 `blob_id`(Git blob SHA-1)와 내려받은 바이트의 Git blob 해시를 대조한다(`git hash-object --no-filters <파일>`과 같다). LFS/Xet 파일이면 `lfs.sha256`과 SHA-256을 대조한다.
2. **원본 거래 파일:** `provenance.json`의 `source_revision`(이 판은 `@SHA@`)과 `files[].sha256`을 `@NS@/kapa-market-data`의 LFS/Xet SHA-256 메타데이터와 대조한다. 원본 Parquet를 내려받지 않아도 된다.
3. **재현:** [kapa_runtime](https://github.com/kapanet-dev/kapa_runtime)의 `kapa-runtime stats market-verify --revision @SHA@ --output-dir <받은 디렉터리>`는 같은 원본에서 다시 집계해 모든 파일을 바이트 단위로 비교한다. 카드에 데이터 커밋이 고정된 판이면 `--card-data-revision <그 데이터 커밋>`을 붙인다([docs/STATS.md](https://github.com/kapanet-dev/kapa_runtime/blob/main/docs/STATS.md)).

```python
import hashlib, json
from huggingface_hub import HfApi, hf_hub_download
from huggingface_hub.hf_api import RepoFile

api, rev = HfApi(), "@REV_HINT@"
stats, source = "@NS@/kapa-market-stats", "@NS@/kapa-market-data"

def read(repo, path, revision):
    with open(hf_hub_download(repo, path, repo_type="dataset", revision=revision), "rb") as f:
        return f.read()

for info in api.list_repo_tree(stats, revision=rev, repo_type="dataset", expand=True):
    if isinstance(info, RepoFile):
        data = read(stats, info.path, rev)
        if info.lfs is not None:
            assert hashlib.sha256(data).hexdigest() == info.lfs.sha256, info.path
        else:
            assert hashlib.sha1(b"blob %d\0" % len(data) + data).hexdigest() == info.blob_id, info.path

prov = json.loads(read(stats, "provenance.json", rev))
want = {f["path"]: f["sha256"] for f in prov["files"]}
paths = sorted(want)
for i in range(0, len(paths), 100):
    for info in api.get_paths_info(source, paths[i:i + 100], repo_type="dataset", revision=prov["source_revision"]):
        got = info.lfs.sha256 if info.lfs is not None else hashlib.sha256(
            read(source, info.path, prov["source_revision"])).hexdigest()
        assert got == want[info.path], info.path
print("ok:", len(want), "source files")
```

## 인용

> KAPANET-DEV. *서울 아파트 매매·전월세 월별 실거래 요약*(`@NS@/kapa-market-stats`, 비공식 파생 통계). Hugging Face 데이터셋, 리비전 `@REV_HINT@`. 원본: `@NS@/kapa-market-data` 릴리스 `@RELEASE@`(커밋 `@SHA@`), 국토교통부 실거래가 공개시스템. https://huggingface.co/datasets/@NS@/kapa-market-stats/tree/@REV_HINT@ · 조회일: {직접 읽은 날짜, KST}.

- 리비전은 `main`이 아닌 40자리 커밋 SHA로 적는다. @REV_NOTE@
- 같은 SHA를 `revision=`으로 주면(`hf_hub_download`, `datasets.load_dataset(..., revision=...)`, 위 `resolve/<SHA>/` 링크) 같은 바이트를 다시 얻는다.
- 수치를 인용할 때는 위 `실무에서 인용할 때`처럼 파일·구·월·단위·관측 상태와 수집일을 함께 적는다.

## 관련 데이터셋

- [`@NS@/kapa-market-data`](https://huggingface.co/datasets/@NS@/kapa-market-data) — 이 요약의 원본인 개별 거래(신고 1건 = 1행). 이 판이 읽은 원본은 커밋 `@SHA@`, 릴리스 `@RELEASE@`다.
- [`@NS@/rone-stats`](https://huggingface.co/datasets/@NS@/rone-stats) — 한국부동산원 R-ONE 주간 아파트 가격지수와 월간 지가변동률(`land_zoning` 등) 등 공표 통계의 형식 변환본. 수록 범위는 그 카드에서 확인한다.

## 갱신 주기

- 자동·예약 갱신은 없다. 원본 `kapa-market-data`의 새 릴리스를 고정해 다시 집계할 때만 새 판을 게시하며, 정해진 다음 갱신일은 없다.
- 이 판의 마지막 선언 계약월은 @END@이고 잠정이다. 다음 판에서 같은 구·월의 수치가 바뀔 수 있으므로 커밋 SHA를 함께 인용한다.
- 새 판은 데이터셋 페이지의 커밋 이력(*Files and versions → History*)에서 확인한다.

## 문의·오류 신고

수치·카드 문구·출처 표시의 오류는 [kapa_runtime 이슈](@ISSUES@)에 데이터셋 ID, 커밋 SHA, 파일과 구·월을 적어 알려 준다. 원천 실거래 신고 내용의 정정은 국토교통부 실거래가 공개시스템에 문의한다. 이 프로젝트는 한국산업인력공단(Q-Net)·국토교통부·한국감정평가사협회와 무관하다.
"""


def enrich_card(
    text,
    sha,
    release,
    selected,
    table_counts,
    coverage_end,
    revision,
    comparison,
    pinned,
    namespace,
):
    """The enriched edition: peer facts only from this build's inputs (the pinned source manifest)."""
    pairs = {(m, d) for m, d, _ in selected}
    source_scope = scope_text(pairs)[0]
    rev_hint = revision if pinned else "<커밋 SHA>"
    rev_note = (
        f"이 카드의 링크는 데이터 커밋 `{revision}`에 고정돼 있다(카드만 고친 다음 커밋도 같은 데이터다)."
        if pinned
        else f"SHA는 데이터셋 페이지의 *Files and versions → History*에서 고르거나 "
        f'`HfApi().dataset_info("{namespace}/kapa-market-stats").sha`로 확인한다.'
    )
    values = dict(
        NS=namespace,
        SHA=sha,
        SHORT=sha[:12],
        RELEASE=release,
        SOURCE_SCOPE=source_scope,
        REVISION=revision,
        COMPARISON=comparison,
        END=coverage_end,
        REV_HINT=rev_hint,
        REV_NOTE=rev_note,
        ISSUES=ISSUES_URL,
        BASE=f"https://huggingface.co/datasets/{namespace}/kapa-market-stats/resolve/{revision}/",
    )
    files = (
        ("sale", "monthly_gu_sale.csv"),
        ("rent", "monthly_gu_rent.csv"),
        ("coverage", "coverage.csv"),
    )
    configs = "".join(
        f"- config_name: {name}\n"
        + ("  default: true\n" if name == "sale" else "")
        + f"  data_files:\n  - split: train\n    path: {path}\n"
        for name, path in files
    )
    front = (
        "---\nlanguage: [ko]\n"
        + LICENSE_METADATA
        + "\n"
        + card_front_matter(
            "서울 아파트 매매·전월세 월별 실거래 요약 (비공식)",
            sum(table_counts.values()),
        )
        + "configs:\n"
        + configs
        + "---\n"
    )
    text = _block(
        text,
        "---\nlanguage: [ko]\n",
        "# 서울 아파트 매매·전월세 월별 실거래 요약\n",
        front,
    )
    text = _block(
        text,
        "## 세 데이터 비교\n",
        "## 범위와 해석의 한계\n",
        _fill(MARKET_AUDIENCE, **values),
    )
    old_bullet = next(
        line
        for line in text.splitlines()
        if line.startswith("- **주간 아파트 가격지수는 토지 지가변동률이 아니다.**")
    )
    text = _once(text, old_bullet + "\n", MARKET_INDEX_BULLET + "\n")
    text = _once(
        text,
        "## 실무에서 인용할 때\n",
        _fill(MARKET_DUCKDB, **values) + "## 실무에서 인용할 때\n",
    )
    text = _once(
        text,
        "이것만으로 개별 물건의 가액을 결론 내리지 않는다.\n",
        "이것만으로 개별 물건의 가액을 결론 내리지 않는다.\n"
        + _fill(MARKET_TIME_ADJUSTMENT, **values),
    )
    return text + _fill(MARKET_TAIL, **values)


def readme_bytes(*args, **kwargs):
    return readme(*args, **kwargs).replace("\n", "\r\n").encode("utf-8")


def verify(sha, output, workers=1, card_data_revision=None, cache=None):
    """Rebuild from the same pinned inputs; never modify the supplied tree."""
    output = checked_path(output)
    require(output.is_dir(), "Expected an existing output directory")
    with tempfile.TemporaryDirectory(
        prefix=".market-verify-", dir=output.parent
    ) as temp:
        expected = Path(temp) / "complete"
        report = _build(
            sha,
            expected,
            workers,
            card_data_revision,
            original_card=read_existing_card(output),
            cache=cache,
        )
        verify_tree(expected, output)
    return report
