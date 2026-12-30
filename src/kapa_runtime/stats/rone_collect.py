# SPDX-License-Identifier: AGPL-3.0-only
"""Bounded R-ONE phase-1 collector. Only the operator may run it with a key."""

from __future__ import annotations

from datetime import date, timedelta, timezone
import hashlib
import json
import re
import shutil
import time
from urllib.error import HTTPError
from urllib.parse import quote, quote_plus, unquote, unquote_plus, urlencode
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener

from kapa_runtime.credentials import Secret, redact as runtime_redact

from ..releases.snapshot import _install_directory
from .common import atomic_write, checked_path

API = "https://www.reb.or.kr/r-one/openapi/"
META, DATA = "SttsApiTbl", "SttsApiTblData"
TABLES = {"T244183132827305": "매매가격지수", "T247713133046872": "전세가격지수"}
REGIONS = ("전국", "서울")
PAGE_SIZE = 100
WEEK_COUNT = 52
MIN_CALLS, MAX_CALLS = 8, 20
KST = timezone(timedelta(hours=9))


class Invalid(ValueError):
    pass


class StaleCheckpoint(Invalid):
    """A journaled page is missing or no longer matches its recorded digest."""


class PageInstability(Invalid):
    """Rows repeated across the pages of one request: with a fixed total, another row is missing."""


class CapReached(Invalid):
    """This run's call budget cannot cover the next request; nothing unvalidated was journaled."""


def require(ok, message):
    if not ok:
        raise Invalid(message)


def week_date(week):
    require(
        isinstance(week, str) and re.fullmatch(r"[0-9]{6}", week), "Expected ISO YYYYWW"
    )
    try:
        return date.fromisocalendar(int(week[:4]), int(week[4:]), 1)
    except ValueError:
        raise Invalid("Invalid ISO week") from None


def week_code(day):
    year, week, _ = day.isocalendar()
    return f"{year:04d}{week:02d}"


def window(end):
    last = week_date(end)
    return [week_code(last - timedelta(weeks=i)) for i in reversed(range(WEEK_COUNT))]


def validate_end(end, now):
    weeks = window(end)
    # Thursday is the normal release day, not proof of release (operator confirms it).
    require(
        week_date(end) + timedelta(days=3) <= now.astimezone(KST).date(),
        "End week is not yet eligible for its usual publication day",
    )
    return weeks


def unique_pairs(pairs):
    result = dict(pairs)
    require(len(result) == len(pairs), "Duplicate JSON object key")
    return result


class NumberToken(str):
    """A non-int JSON number with its original spelling."""


def json_doc(text):
    def exact_int(token):
        # JSON integers round-trip exactly as int, except the valid token -0.
        return NumberToken(token) if token == "-0" else int(token)

    def invalid_constant(_):
        raise Invalid("Non-finite JSON token")

    try:
        return json.loads(
            text,
            parse_float=NumberToken,
            parse_int=exact_int,
            parse_constant=invalid_constant,
            object_pairs_hook=unique_pairs,
        )
    except (ValueError, RecursionError) as exc:
        if isinstance(exc, Invalid):
            raise
        raise Invalid("Invalid response JSON") from None


def json_bytes(value):
    return (
        json.dumps(value, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    ).encode("utf-8")


def digest(data):
    return hashlib.sha256(data).hexdigest()


def parse_response(text, service):
    doc = json_doc(text)
    require(
        isinstance(doc, dict) and isinstance(doc.get(service), list),
        "R-ONE returned unexpected envelope or non-success RESULT",
    )
    blocks = doc[service]
    require(
        all(isinstance(block, dict) for block in blocks), "Invalid R-ONE response block"
    )
    heads = [block["head"] for block in blocks if "head" in block]
    require(
        len(heads) == 1
        and isinstance(heads[0], list)
        and all(isinstance(entry, dict) for entry in heads[0]),
        "Invalid R-ONE response head",
    )
    results = [entry["RESULT"] for entry in heads[0] if "RESULT" in entry]
    require(
        len(results) == 1
        and isinstance(results[0], dict)
        and results[0].get("CODE") == "INFO-000"
        and "RESULT" not in doc
        and all("RESULT" not in block for block in blocks),
        "R-ONE RESULT was not INFO-000",
    )
    counts = [
        entry["list_total_count"] for entry in heads[0] if "list_total_count" in entry
    ]
    require(
        len(counts) == 1 and type(counts[0]) is int and counts[0] > 0,
        "R-ONE missing or invalid list_total_count",
    )
    rows = [block["row"] for block in blocks if "row" in block]
    require(
        len(rows) == 1
        and isinstance(rows[0], list)
        and all(isinstance(row, dict) for row in rows[0]),
        "Invalid R-ONE row block",
    )
    return counts[0], rows[0]


def validate_meta(meta, table):
    name = meta.get("STATBL_NM")
    valid_names = (f"(주) {TABLES[table]}", f"주간아파트동향 {TABLES[table]}(지역별)")
    require(
        meta.get("STATBL_ID") == table
        and meta.get("DTACYCLE_CD") == "WK"
        and meta.get("TOP_ORG_NM") == "한국부동산원"
        and meta.get("OPEN_STATE") == "Y"
        and type(name) is str
        and len(name) <= 64
        and name.strip(" ") in valid_names,
        f"Unexpected table metadata for {table}",
    )
    require(
        type(meta.get("STAT_ID")) is str
        and re.fullmatch(r"[A-Za-z0-9_]{1,40}", meta["STAT_ID"]),
        "Invalid source STAT_ID",
    )


def safe_id(value):
    require(
        type(value) in (int, str) and re.fullmatch(r"[0-9]{1,20}", str(value)),
        "Invalid source ID",
    )
    return str(value)


def row_identity(row, table, periods):
    require(
        row.get("STATBL_ID") == table
        and row.get("DTACYCLE_CD") == "WK"
        and row.get("WRTTIME_IDTFR_ID") in periods,
        "R-ONE row outside requested table/cycle/week",
    )
    require(row.get("GRP_ID") is None, "Unexpected group dimension")
    return (
        safe_id(row.get("ITM_ID")),
        safe_id(row.get("CLS_ID")),
        row["WRTTIME_IDTFR_ID"],
    )


def discover(rows, table, end):
    regional = {region: {} for region in REGIONS}
    seen = set()
    for row in rows:
        identity = row_identity(row, table, [end])
        require(identity not in seen, "Duplicate classification discovery row")
        seen.add(identity)
        item, cls, _ = identity
        name, full = row.get("CLS_NM"), row.get("CLS_FULLNM")
        for region in REGIONS:
            accepted = {region, "서울특별시"} if region == "서울" else {region}
            # A Seoul descendant (서울>...) is not the Seoul aggregate.
            root_names = accepted | (
                {f"전국>{v}" for v in accepted} if region == "서울" else set()
            )
            if (
                type(name) is str
                and type(full) is str
                and len(name) <= 20
                and len(full) <= 30
                and name.strip(" ") in accepted
                and full.strip(" ") in root_names
            ):
                if row.get("ITM_NM") == row.get("ITM_FULLNM") == "지수":
                    regional[region][(item, cls)] = row
    require(
        all(len(found) == 1 for found in regional.values()),
        "Cannot uniquely identify nationwide/Seoul index rows",
    )
    (item1, cls1), (item2, cls2) = [next(iter(regional[r])) for r in REGIONS]
    require(item1 == item2 and cls1 != cls2, "Inconsistent discovered ID mapping")
    require(
        table != next(iter(TABLES)) or item1 == "10001",
        "Sales index ID disagrees with probe",
    )
    return item1, {
        r: {"cls_id": cls, "cls_nm": row["CLS_NM"], "cls_fullnm": row["CLS_FULLNM"]}
        for r, found in regional.items()
        for (_, cls), row in found.items()
    }


def base_reference(value):
    match = re.fullmatch(
        r" *기준시점 *: *([0-9]{4})\.([0-9]{1,2})\.([0-9]{1,2})\.? *= *([0-9]{1,20}(?:\.[0-9]{1,20})?) *",
        value if type(value) is str and len(value) <= 100 else "",
    )
    require(match is not None, "Missing or unrecognized table basis")
    try:
        base = date(*(int(v) for v in match.groups()[:3])).isoformat()
    except ValueError:
        raise Invalid("Invalid table basis date") from None
    require(
        any(c in "123456789" for c in match[4]),
        "Invalid non-positive table basis value",
    )
    return base, match[4]


def meta_params(table):
    return {"STATBL_ID": table, "pSize": 5}


def data_params(table, first, last, *, item=None, cls=None):
    params = {
        "STATBL_ID": table,
        "DTACYCLE_CD": "WK",
        "START_WRTTIME": first,
        "END_WRTTIME": last,
        "pSize": PAGE_SIZE,
    }
    if item is not None:
        params.update(ITM_ID=item, CLS_ID=cls)
    return params


REQUEST_PARAMS = {
    META: ("STATBL_ID", "pSize"),
    DATA: (
        "STATBL_ID",
        "DTACYCLE_CD",
        "START_WRTTIME",
        "END_WRTTIME",
        "ITM_ID",
        "CLS_ID",
        "pSize",
    ),
}


def request_receipt(service, params, refs, row_count):
    """Describe the accepted projections using only the source request allowlist."""
    size = params["pSize"]
    return {
        "service": service,
        "total_rows": row_count,
        "params": {
            field: params[field] for field in REQUEST_PARAMS[service] if field in params
        },
        "pages": [
            {
                "pIndex": index,
                "name": ref["name"],
                "sha256": ref["sha256"],
                "rows": min(size, row_count - (index - 1) * size),
            }
            for index, ref in enumerate(refs, 1)
        ],
    }


def verify_data_index(receipts, prefix, params, refs, names, minimum=1):
    """Check v2 pagination against the recorded total without opening data files.

    Iteration verifies the actual bytes, projection, source total and row identities.
    """
    require(isinstance(refs, list) and bool(refs), "Missing raw page list")
    for page, ref in enumerate(refs, 1):
        name = f"{prefix}-{page:03d}.json"
        require(
            isinstance(ref, dict) and ref.get("name") == name and name not in names,
            "Invalid or repeated raw filename",
        )
        names.add(name)
    if receipts is None:
        return
    receipt = receipts.get(prefix) if isinstance(receipts, dict) else None
    total = receipt.get("total_rows") if isinstance(receipt, dict) else None
    size = params["pSize"]
    require(
        type(total) is int
        and total >= minimum
        and (len(refs) - 1) * size < total <= len(refs) * size
        and all(
            set(ref) == {"name", "sha256"}
            and type(ref["sha256"]) is str
            and re.fullmatch(r"[0-9a-f]{64}", ref["sha256"])
            for ref in refs
        ),
        "R-ONE request evidence disagrees with page references or total",
    )
    # Reconstructing every page length also binds their sum to the recorded total.
    verify_receipt(receipts, prefix, request_receipt(DATA, params, refs, total))


def snapshot_receipts(snapshot, expected):
    """Return a v2 receipt inventory or no evidence for a v1 snapshot."""
    receipts = snapshot.get("requests")
    if snapshot["schema_version"] == 1:
        require("requests" not in snapshot, "Unexpected evidence in legacy snapshot")
        return None
    require(
        isinstance(receipts, dict) and receipts.keys() == expected,
        "R-ONE request evidence disagrees with snapshot inventory",
    )
    return receipts


def verify_receipt(receipts, prefix, expected):
    if receipts is not None:
        require(
            isinstance(receipts, dict)
            and json_bytes(receipts.get(prefix)) == json_bytes(expected),
            "R-ONE request evidence disagrees with snapshot pages or scope",
        )


def url(service, params, page, key):
    return f"{API}{service}.do?" + urlencode(
        {"KEY": key, "Type": "json", **params, "pIndex": page}, safe="*"
    )


def plan(end):
    start = window(end)[0]
    yield from (url(META, meta_params(t), 1, "***") for t in TABLES)
    for table in TABLES:
        yield url(DATA, data_params(table, end, end), 1, "***")
        for region in ("NATIONWIDE", "SEOUL"):
            yield url(
                DATA,
                data_params(table, start, end, item="INDEX_ID", cls=f"{region}_ID"),
                1,
                "***",
            )


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def http_get(request_url):
    # No redirects, ambient proxies, retries, or user-provided network destinations.
    with build_opener(ProxyHandler({}), NoRedirect()).open(
        request_url, timeout=30
    ) as response:
        require(response.status == 200, "R-ONE returned a non-200 HTTP status")
        limit = 2 * 1024 * 1024
        body = response.read(limit + 1)
        require(len(body) <= limit, "R-ONE response exceeds size limit")
        return body.decode("utf-8-sig")


def http_post_form(request_url, form):
    """Keyless form POST to a fixed R-ONE portal endpoint (classification lists only)."""
    request = Request(request_url, urlencode(form).encode("ascii"), method="POST")
    with build_opener(ProxyHandler({}), NoRedirect()).open(
        request, timeout=30
    ) as response:
        require(response.status == 200, "R-ONE returned a non-200 HTTP status")
        limit = 8 * 1024 * 1024
        body = response.read(limit + 1)
        require(len(body) <= limit, "R-ONE response exceeds size limit")
        return body.decode("utf-8-sig")


STRING_TOKEN = re.compile(r'"(?:[^"\\]|\\.)*"')
NUMBER = re.compile(r"[+-]?[0-9]+(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?")
MISSING = {
    "": "empty_source_value",
    "-": "source_dash",
    "…": "source_ellipsis",
    "...": "source_ellipsis",
    "미공표": "not_published",
}


def key_patterns(key):
    codecs = (quote, quote_plus)
    once = {encode(key, safe="") for encode in codecs}
    twice = {encode(value, safe="") for value in once for encode in codecs}
    patterns = []
    for form in sorted(once | twice, key=lambda s: (-len(s), s)):
        # Case-fold only the hex digits in encoded octets (even when % became %25).
        atoms = re.findall(r"%25[0-9A-Fa-f]{2}|%[0-9A-Fa-f]{2}|[\s\S]", form)
        patterns.append(
            "".join(
                f"(?i:{part})" if len(part) > 1 else re.escape(part) for part in atoms
            )
        )
    return re.compile("|".join([*patterns, re.escape(key)]))


def reject_residual(value, pattern):
    # Check the original and every decoded layer, including mixed +/% encodings.
    # A decoding chain that is still changing at the limit is not trusted.
    pending, checked = {value}, set()
    for _ in range(10):
        require(
            all(pattern.search(v) is None for v in pending),
            "Residual credential in R-ONE response",
        )
        checked.update(pending)
        pending = {
            decode(v) for v in pending for decode in (unquote, unquote_plus)
        } - checked
        require(len(pending) <= 16, "R-ONE response exceeded credential decoding limit")
        if not pending:
            return
    raise Invalid("R-ONE response exceeded credential decoding limit")


def redact(text, key):
    pattern = key_patterns(key)

    def string_token(match):
        token = match[0]
        try:
            value = json.loads(token)
        except ValueError:
            return token  # The envelope parser rejects malformed JSON separately.
        clean = pattern.sub("***", value)
        reject_residual(clean, pattern)
        return token if clean == value else json.dumps(clean, ensure_ascii=False)

    # Work on decoded JSON strings first to avoid invalidating JSON escapes.
    clean = pattern.sub("***", STRING_TOKEN.sub(string_token, text))
    reject_residual(clean, pattern)
    return clean


def private_payload(service, count, rows, table):
    """Store the response's validated data fields only; no arbitrary echo fields."""
    if table not in TABLES:
        from .rone_land import (
            LAND_TABLES,
            land_payload,
        )  # Monthly tables validate their own shapes.

        if table in LAND_TABLES:
            return land_payload(service, count, rows, table)
        from .rone_tables import (
            table_payload,
        )  # Spec-driven price/volume tables (frozen targets B/D).

        return table_payload(service, count, rows, table)
    if service == META:
        fields = (
            "STATBL_ID",
            "STATBL_NM",
            "DTACYCLE_CD",
            "TOP_ORG_NM",
            "OPEN_STATE",
            "STAT_ID",
            "RPSTUI_NM",
        )
        for row in rows:
            validate_meta(row, table)
            base_reference(row.get("RPSTUI_NM"))
    else:
        fields = (
            "STATBL_ID",
            "DTACYCLE_CD",
            "WRTTIME_IDTFR_ID",
            "WRTTIME_DESC",
            "GRP_ID",
            "CLS_ID",
            "CLS_NM",
            "CLS_FULLNM",
            "ITM_ID",
            "ITM_NM",
            "ITM_FULLNM",
            "UI_NM",
            "DTA_VAL",
        )
        for row in rows:
            week = row.get("WRTTIME_IDTFR_ID")
            row_identity(row, table, [week])
            week_date(week)
            require(
                type(row.get("WRTTIME_DESC")) is str
                and re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", row["WRTTIME_DESC"]),
                "Invalid source date label",
            )
            for name in ("CLS_NM", "CLS_FULLNM", "ITM_NM", "ITM_FULLNM", "UI_NM"):
                value = row.get(name)
                require(
                    type(value) is str
                    and re.fullmatch(r"[가-힣A-Za-z0-9 .>·,()%~/_+\-]{1,100}", value),
                    "Invalid source classification, item, or unit label",
                )
            require("DTA_VAL" in row, "Missing DTA_VAL field")
            value = row["DTA_VAL"]
            require(
                value is None
                or (type(value) is str and value in MISSING)
                or (
                    type(value) in (int, str, NumberToken)
                    and len(str(value)) <= 128
                    and NUMBER.fullmatch(str(value))
                ),
                "Invalid raw source value",
            )

    return encode_payload(service, count, rows, fields)


def encode_payload(service, count, rows, fields, percent_fields=("UI_NM",)):
    """The canonical private projection: only ``fields``, original number spellings, fixed envelope."""
    columns = [
        (field, json.encoder.encode_basestring(field) + ":", field in percent_fields)
        for field in fields
    ]
    encode = json.JSONEncoder(ensure_ascii=False, allow_nan=False).encode
    items = []
    for row in rows:
        cells = []
        for field, key, allows_percent in columns:
            value = row.get(field)
            if isinstance(value, str):
                require(
                    "\\u" not in value.lower()
                    and ("%" not in value or (allows_percent and value == "%")),
                    "Unexpected encoding marker in R-ONE projected field",
                )
                token = (
                    value
                    if type(value) is NumberToken
                    else json.encoder.encode_basestring(value)
                )
            elif value is None:
                token = "null"
            elif type(value) is int:
                token = str(value)
            else:
                token = encode(value)
            cells.append(key + token)
        items.append("{" + ",".join(cells) + "}")
    return (
        f'{{"{service}":[{{"head":[{{"list_total_count":{count}}},{{"RESULT":{{"CODE":"INFO-000"}}}}]}},'
        '{"row":[' + ",".join(items) + "]}]}\n"
    )


def validate_cap(cap, bounds=(MIN_CALLS, MAX_CALLS)):
    low, high = bounds
    require(
        type(cap) is int and low <= cap <= high,
        f"--max-calls must be an integer from {low} through {high}",
    )


class Collector:
    def __init__(
        self,
        key: Secret,
        cap,
        get=http_get,
        *,
        clock=time.monotonic,
        pause=time.sleep,
        cap_bounds=(MIN_CALLS, MAX_CALLS),
        post=http_post_form,
    ):
        self.cap_bounds = cap_bounds
        self.post = post
        validate_cap(cap, cap_bounds)
        value = key.reveal()
        require(
            value.isascii()
            and value.isprintable()
            and not any(c.isspace() for c in value)
            and len(value) <= 1024
            and "*" not in value,
            "Invalid R-ONE credential",
        )
        self.key = key
        self.cap = cap
        self.get = get
        self.clock, self.pause = clock, pause
        self.call_count, self.last_finished = 0, None

    def fetch(self, stage, filename, service, params, page, *, previous=None):
        text = self._call(
            lambda: self.get(url(service, params, page, self.key.reveal()))
        )
        clean = redact(text, self.key.reveal())
        count, rows = parse_response(clean, service)
        projected = private_payload(service, count, rows, params["STATBL_ID"])
        require(
            runtime_redact(projected, [self.key]) == projected
            and redact(projected, self.key.reveal()) == projected,
            "Residual credential in R-ONE projection",
        )
        payload = projected.encode("utf-8")
        ref = {"name": filename, "sha256": digest(payload)}
        path = stage / filename
        if ref == previous:
            # Compare the actual bytes. A matching journal reference alone can't repair a stale page.
            path = checked_path(path)
            try:
                if path.is_file() and path.read_bytes() == payload:
                    return count, rows, ref
            except OSError:
                pass
        atomic_write(path, payload)
        return count, rows, ref

    def fetch_form(self, request_url, form):
        """One keyless form request under the same cap, pacing and error rules; returns redacted text."""
        return redact(
            self._call(lambda: self.post(request_url, form)), self.key.reveal()
        )

    def _call(self, request):
        validate_cap(self.cap, self.cap_bounds)
        if self.call_count >= self.cap:
            raise CapReached("R-ONE call cap reached")
        if self.last_finished is not None:
            while (delay := 1.0 - (self.clock() - self.last_finished)) > 0:
                self.pause(delay)
        self.call_count += 1
        failure = None
        try:
            text = request()
        except HTTPError as exc:
            failure = "R-ONE HTTP error"
            exc.close()
        except Exception:
            failure = "R-ONE request or response decode failed"
        finally:
            self.last_finished = self.clock()
        if failure:
            raise Invalid(failure)
        return text

    def pages(
        self,
        stage,
        prefix,
        service,
        params,
        *,
        expected=None,
        one_page=False,
        identity=None,
        replay=None,
        previous=None,
    ):
        """Fetch a paginated unit, or with ``replay`` re-validate its journaled pages without any call."""
        page, total = 1, None
        refs, rows, seen = [], [], set()
        while True:
            name = f"{prefix}-{page:03d}.json"
            if replay is None:
                old_ref = (
                    previous[page - 1]
                    if isinstance(previous, list) and page <= len(previous)
                    else None
                )
                count, batch, ref = self.fetch(
                    stage, name, service, params, page, previous=old_ref
                )
            else:
                require(
                    isinstance(replay, list) and page <= len(replay),
                    "Journaled unit has too few pages",
                )
                count, batch, ref = load_page(
                    stage, name, replay[page - 1], service, params["STATBL_ID"]
                )
            total = page_count(
                count, len(batch), params["pSize"], len(rows), total, expected
            )
            remain = total - len(rows) - len(batch)
            require(
                not one_page or not remain,
                "Metadata endpoint returned more than one page",
            )
            if (
                replay is None
                and (remain + params["pSize"] - 1) // params["pSize"]
                > self.cap - self.call_count
            ):
                raise CapReached("Cannot finish pagination within R-ONE call cap")
            if identity:
                for row in batch:
                    key = identity(row)
                    if key in seen:
                        raise PageInstability("Duplicate row across R-ONE pages")
                    seen.add(key)
            refs.append(ref)
            rows.extend(batch)
            if len(rows) == total:
                require(
                    replay is None or len(replay) == len(refs),
                    "Journaled unit has extra pages",
                )
                return refs, rows
            page += 1


def load_page(stage, name, ref, service, table):
    """Reload one checkpointed page; it must hash-match and round-trip the exact projection."""
    require(
        isinstance(ref, dict)
        and ref.get("name") == name
        and type(ref.get("sha256")) is str,
        "Invalid journaled page reference",
    )
    path = checked_path(stage / name)
    try:
        payload = (
            path.read_bytes() if path.is_file() and not path.is_symlink() else None
        )
    except OSError:
        payload = None
    if payload is None or digest(payload) != ref["sha256"]:
        raise StaleCheckpoint("Checkpointed R-ONE page is missing or changed")
    count, rows = parse_response(payload.decode("utf-8"), service)
    require(
        private_payload(service, count, rows, table).encode("utf-8") == payload,
        "Checkpointed R-ONE page is not an exact projection",
    )
    return count, rows, {"name": name, "sha256": ref["sha256"]}


def page_count(count, length, size, so_far, total, expected=None):
    require(
        total is None or count == total,
        "R-ONE list_total_count changed during pagination",
    )
    require(
        expected is None or count == expected, "R-ONE total differs from expected scope"
    )
    require(
        0 < length == min(size, count - so_far), "Incomplete or oversized R-ONE page"
    )
    return count


def scoped_identity(row, table, weeks, item, cls):
    identity = row_identity(row, table, weeks)
    require(
        identity[:2] == (item, cls),
        "R-ONE item or region filter did not match confirmed IDs",
    )
    return identity


JOURNAL_SCHEMA = "rone-collect-journal/1"


# R-ONE pagination is occasionally unstable on multi-page requests: a row repeats on a later page
# (so, with list_total_count fixed, another row is missing). Such a unit is never deduplicated or
# accepted; all its pages are discarded and the whole unit is fetched again, a bounded number of times.
PAGE_ATTEMPTS = 3
RETRY_PAUSE_SECONDS = 5.0


def fetch_consistent(client, stage, prefix, service, params, budget=0, **checks):
    """Fetch a whole unit until one attempt is internally consistent; every call counts toward the cap."""
    for attempt in range(1, PAGE_ATTEMPTS + 1):
        if attempt > 1:
            if budget > client.cap - client.call_count:
                raise CapReached(
                    "R-ONE call cap reached before re-fetching an unstable unit"
                )
            client.pause(
                RETRY_PAUSE_SECONDS
            )  # On top of the usual 1 s spacing between calls.
        try:
            # Pages of a failed attempt are overwritten by the next attempt or removed at completion;
            # nothing from it is journaled.
            return client.pages(stage, prefix, service, params, **checks)
        except PageInstability:
            if attempt == PAGE_ATTEMPTS:
                raise PageInstability(
                    f"Duplicate row across R-ONE pages of {prefix} in {PAGE_ATTEMPTS} consecutive fetches; "
                    "the unit was not journaled, rerun to retry it"
                ) from None


def journal_unit(
    journal,
    journal_path,
    client,
    stage,
    prefix,
    service,
    params,
    check=lambda rows: None,
    *,
    live=False,
    invalidates=(),
    budget=0,
    receipts=None,
    **checks,
):
    """Return (refs, rows, check(rows)); journal the unit only once ``check`` accepted it.

    ``budget`` is the number of calls a live fetch is expected to need; if this run cannot
    afford it, stop with ``CapReached`` before calling instead of abandoning a half-fetched unit.
    """
    request = {"service": service, "params": params}
    entry = journal["units"].get(prefix)
    previous = entry.get("pages") if isinstance(entry, dict) else None
    if not live and isinstance(previous, list) and entry.get("request") == request:
        try:
            refs, rows = client.pages(
                stage, prefix, service, params, replay=previous, **checks
            )
            result = check(rows)
            if receipts is not None:
                receipts[prefix] = request_receipt(service, params, refs, len(rows))
            return refs, rows, result
        except Invalid:
            pass  # Missing, changed or no longer acceptable: fetch the unit again.
    if budget > client.cap - client.call_count:
        raise CapReached("R-ONE call cap reached before the next request unit")
    # The superseded entry stays until replaced: its digest no longer matches a rewritten page,
    # and a kill mid-refetch must still let the next run see what dependents were built on.
    refs, rows = fetch_consistent(
        client, stage, prefix, service, params, budget, previous=previous, **checks
    )
    result = check(
        rows
    )  # Raises before journaling: a rejected response is never replayed.
    if receipts is not None:
        receipts[prefix] = request_receipt(service, params, refs, len(rows))
    updated = {"request": request, "pages": refs}
    if updated == entry:
        return (
            refs,
            rows,
            result,
        )  # Live refresh or repair left the checkpoint unchanged.
    if isinstance(entry, dict) and previous != refs:
        # Dependents were derived from the superseded response; drop them in the same write.
        for name in invalidates:
            journal["units"].pop(name, None)
    journal["units"][prefix] = updated
    atomic_write(journal_path, json_bytes(journal))
    return refs, rows, result


def resume_scope(end):
    """Everything that determines the requests and bytes; the per-run call cap is a budget, not scope."""
    return {
        "schema": JOURNAL_SCHEMA,
        "end_week": end,
        "tables": list(TABLES),
        "regions": list(REGIONS),
        "page_size": PAGE_SIZE,
        "week_count": WEEK_COUNT,
        "api": API,
    }


def partial_dir(raw_dir):
    return checked_path(raw_dir.parent / f".{raw_dir.name}.partial")


def open_journal(work, end, observed, scope=None):
    """Start a new journal or reopen one whose scope is identical; anything else stops."""
    scope = resume_scope(end) if scope is None else scope
    journal_path, pages = work / "journal.json", work / "pages"
    if work.exists():
        require(
            work.is_dir() and not work.is_symlink(),
            "Resume work path is not a directory",
        )
        if journal_path.is_file():
            try:
                journal = json_doc(journal_path.read_bytes().decode("utf-8"))
            except (OSError, UnicodeDecodeError):
                raise Invalid("Unreadable R-ONE resume journal") from None
            require(
                isinstance(journal, dict) and journal.get("scope") == scope,
                "R-ONE resume parameters differ from the interrupted run; refusing to mix snapshots",
            )
            require(
                isinstance(journal.get("units"), dict)
                and type(journal.get("observed_at")) is str,
                "Invalid R-ONE resume journal",
            )
            require(
                pages.is_dir() and not pages.is_symlink(),
                "R-ONE resume journal has no page directory",
            )
            return journal
        # Killed before the first journal write: only an empty pages/ and orphan journal
        # temporaries (atomic_write's ".journal.json.*.tmp") may exist; clear them and start fresh.
        orphans = []
        for entry in work.iterdir():
            if entry.name == "pages" and entry.is_dir() and not entry.is_symlink():
                require(
                    not any(entry.iterdir()),
                    "Unrecognized files in R-ONE resume directory",
                )
            else:
                require(
                    re.fullmatch(r"\.journal\.json\..+\.tmp", entry.name) is not None
                    and entry.is_file()
                    and not entry.is_symlink(),
                    "Unrecognized files in R-ONE resume directory",
                )
                orphans.append(entry)
        for entry in orphans:
            entry.unlink()
    else:
        work.mkdir()
    pages.mkdir(exist_ok=True)
    journal = {
        "scope": scope,
        "observed_at": observed.astimezone(timezone.utc).isoformat(timespec="seconds"),
        "units": {},
    }
    atomic_write(journal_path, json_bytes(journal))
    return journal


def collect(raw_dir, end, client, observed):
    """Collect into ``raw_dir``; an interrupted run resumes from ``.<raw_dir>.partial`` with the same end week.

    Each completed request unit (metadata, discovery or one regional series) is journaled with its
    page digests only after its pages are atomically written *and* its semantic checks pass, so a
    rejected response is never replayed. A resumed run re-validates journaled units offline and calls
    the API only for the remaining units, except that each table with remaining units first re-fetches
    its metadata: if the table definition or basis changed, that table's checkpoints are discarded and
    the table is collected again so old and new bases never mix. The finished snapshot is
    byte-identical to an uninterrupted run started at the first run's observation time.
    """
    weeks = validate_end(end, observed)
    validate_cap(client.cap)
    raw_dir = checked_path(raw_dir)
    require(not raw_dir.exists(), "Raw target must be new")
    raw_dir.parent.mkdir(parents=True, exist_ok=True)
    work = partial_dir(raw_dir)
    journal = open_journal(work, end, observed)
    journal_path, stage = work / "journal.json", work / "pages"
    suffixes = (
        "meta",
        "discovery",
        *(f"series{i}" for i in range(1, len(REGIONS) + 1)),
    )
    resumed = bool(journal["units"])
    incomplete = {
        table
        for table in TABLES
        if any(f"{table}-{s}" not in journal["units"] for s in suffixes)
    }

    requests = {}

    def unit(prefix, service, params, check=lambda rows: None, **options):
        return journal_unit(
            journal,
            journal_path,
            client,
            stage,
            prefix,
            service,
            params,
            check,
            receipts=requests,
            **options,
        )

    def check_meta(table):
        def check(rows):
            validate_meta(rows[0], table)
            base_reference(rows[0].get("RPSTUI_NM"))

        return check

    snapshots = {}
    for table in TABLES:
        # On resume, a table with remaining live requests re-reads its current definition first;
        # if it was rebased or redefined since the interruption, the table's snapshot restarts.
        refs, _, _ = unit(
            f"{table}-meta",
            META,
            meta_params(table),
            check_meta(table),
            live=resumed and table in incomplete,
            invalidates=[f"{table}-{suffix}" for suffix in suffixes[1:]],
            expected=1,
            one_page=True,
        )
        snapshots[table] = {"meta": refs}
    for table, snapshot in snapshots.items():
        refs, _, (item, regions) = unit(
            f"{table}-discovery",
            DATA,
            data_params(table, end, end),
            lambda rows: discover(rows, table, end),
            identity=lambda row: row_identity(row, table, [end]),
        )
        snapshot.update(discovery=refs, series={})
        for index, region in enumerate(REGIONS, 1):
            cls = regions[region]["cls_id"]
            refs, _, _ = unit(
                f"{table}-series{index}",
                DATA,
                data_params(table, weeks[0], end, item=item, cls=cls),
                expected=WEEK_COUNT,
                identity=lambda row: scoped_identity(row, table, weeks, item, cls),
            )
            snapshot["series"][region] = refs
    manifest = json_bytes(
        {
            "schema_version": 2,
            "end_week": end,
            "requests": requests,
            "observed_at": journal["observed_at"],
            "tables": snapshots,
        }
    )
    manifest_text = manifest.decode("utf-8")
    require(
        runtime_redact(manifest_text, [client.key]) == manifest_text
        and redact(manifest_text, client.key.reveal()) == manifest_text,
        "Residual credential in snapshot index",
    )
    atomic_write(stage / "snapshot.json", manifest)
    # Drop superseded pages and orphan temporaries so the tree equals an uninterrupted run.
    wanted = {"snapshot.json"} | {
        ref["name"]
        for snapshot in snapshots.values()
        for refs in (
            snapshot["meta"],
            snapshot["discovery"],
            *snapshot["series"].values(),
        )
        for ref in refs
    }
    for path in stage.iterdir():
        if path.name not in wanted:
            require(
                path.is_file() and not path.is_symlink(),
                "Unexpected entry in R-ONE page directory",
            )
            path.unlink()
    _install_directory(stage, raw_dir, replace=False)
    shutil.rmtree(work)
    return client.call_count
