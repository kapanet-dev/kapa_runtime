# SPDX-License-Identifier: AGPL-3.0-only
"""Pure daily pair planning; estimates only, never a quota reservation or executor.

A coverage entry means both services were completely observed (including zero).
Dates passed as dates are already Asia/Seoul calendar dates; aware datetimes are
converted. Service starts are provisional, not assertions about API availability.
"""

from __future__ import annotations

import calendar
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import date, datetime, timedelta
import re
from zoneinfo import ZoneInfo

Pair = tuple[str, str]


def _month(value: str) -> int:
    if not isinstance(value, str) or not re.fullmatch(r"[0-9]{6}", value):
        raise ValueError("month must be YYYYMM")
    year, month = int(value[:4]), int(value[4:])
    if not 1 <= year <= 9999 or not 1 <= month <= 12:
        raise ValueError("invalid month")
    return year * 12 + month - 1


def _ym(month: int) -> str:
    year, zero_month = divmod(month, 12)
    return f"{year:04d}{zero_month + 1:02d}"


def _day(value: date | datetime) -> date:
    if isinstance(value, datetime):
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("datetime must be timezone-aware")
        return value.astimezone(ZoneInfo("Asia/Seoul")).date()
    if not isinstance(value, date):
        raise ValueError("expected calendar date")
    return value


@dataclass(frozen=True)
class ServiceRange:
    start: str
    end: str | None = None  # None means the current Seoul month, inclusive.


@dataclass(frozen=True)
class Budget:
    sale_requests: int = 9_000
    rent_requests: int = 9_000
    requests_per_pair: int = 150  # 50 pages, three attempts per page per service.
    sale_requests_per_pair: int = 0  # Zero retains the symmetric default.
    rent_requests_per_pair: int = 0
    audit_percent: int = 5
    batch_cap: int = 60

    def __post_init__(self) -> None:
        values = vars(self)
        if any(type(value) is not int or value < 0 for value in values.values()):
            raise ValueError("budget values must be nonnegative integers")
        if not 3 <= self.requests_per_pair <= 150 or self.requests_per_pair % 3:
            raise ValueError("pair reservation must be 3..150 in page units of three")
        for amount in (self.sale_requests_per_pair, self.rent_requests_per_pair):
            if amount and (not 3 <= amount <= 150 or amount % 3):
                raise ValueError(
                    "pair reservation must be 3..150 in page units of three"
                )
        if self.batch_cap > 60:
            raise ValueError("batch cap cannot exceed 60")
        if self.audit_percent > 100:
            raise ValueError("audit percent cannot exceed 100")

    @property
    def pair_capacity(self) -> int:
        return min(
            self.batch_cap,
            self.sale_requests
            // (self.sale_requests_per_pair or self.requests_per_pair),
            self.rent_requests
            // (self.rent_requests_per_pair or self.requests_per_pair),
        )

    def lane_capacity(self, percent: int) -> int:
        return min(
            self.pair_capacity,
            self.sale_requests
            * percent
            // (100 * (self.sale_requests_per_pair or self.requests_per_pair)),
            self.rent_requests
            * percent
            // (100 * (self.rent_requests_per_pair or self.requests_per_pair)),
        )


@dataclass(frozen=True)
class PlannedPair:
    lawd_code: str
    deal_ymd: str
    lane: str

    @property
    def pair(self) -> Pair:
        return self.lawd_code, self.deal_ymd


@dataclass(frozen=True)
class DailyPlan:
    day: date
    items: tuple[PlannedPair, ...]
    pair_capacity: int
    refresh_due: int
    refresh_share: int
    refresh_sla_shortfall: int
    reserved_requests_per_service: int
    overlap_start: str | None
    overlap_end: str | None
    deferred_pairs: tuple[PlannedPair, ...] = ()


def refresh_due_on(
    ym: str, observed_at: date | datetime | None, today: date | datetime
) -> date | None:
    """Current month daily; prior 1..3 months weekly; prior 4..12 monthly.

    Monthly means the next calendar-month anniversary, clamped to month end.
    Membership in a cadence window is recomputed today, even at year boundaries.
    Missing observations are due only in the current month. Older missing
    observations are backfill. None means no refresh is due on a schedule.
    """
    day = _day(today)
    age = _month(day.strftime("%Y%m")) - _month(ym)
    if age < 0 or age > 12:
        return None
    if observed_at is None:
        return day if age == 0 else None
    observed = _day(observed_at)
    if observed > day:
        raise ValueError("future observation")
    if age == 0:
        return observed + timedelta(days=1)
    if age <= 3:
        return observed + timedelta(days=7)
    month = _month(observed.strftime("%Y%m")) + 1
    year, zero_month = divmod(month, 12)
    return date(
        year,
        zero_month + 1,
        min(observed.day, calendar.monthrange(year, zero_month + 1)[1]),
    )


def plan_day(
    lawd_codes: Iterable[str | Mapping],
    *,
    today: date | datetime,
    coverage: Mapping[Pair, date | datetime],
    sale: ServiceRange = ServiceRange("200601"),
    rent: ServiceRange = ServiceRange("201101"),
    budget: Budget = Budget(),
    legacy_fixed_month: bool = False,
) -> DailyPlan:
    """Return an ordered, duplicate-free plan independent of input iteration order.

    A plan contains either current-month first observations and due refreshes,
    or historical work. Refresh can use the full capacity of both services.
    Current-month first observations go first, then refreshes by earliest due
    date. For the same due date, the latest month goes first.
    Once published coverage has no due refresh work, audit takes up to its
    configured share and historical gaps use the remaining capacity.
    Audit rotates by oldest observation date and skips today's observations.
    Backfill goes newest month first. Seoul breaks ties within a month.
    Callers must supply published coverage and subtract already reserved
    requests from each service's budget before planning the next job.
    Legacy v2 callers can preserve frozen plan fields for a single explicitly
    scoped recent past month with available quota.
    """
    day = _day(today)
    current = _month(day.strftime("%Y%m"))
    codes = set()
    for item in lawd_codes:
        if isinstance(item, str):
            code = item
        else:
            if type(item.get("active")) is not bool:
                raise ValueError("active must be boolean")
            if not item["active"]:
                continue
            code = item["code"]
        if (
            not isinstance(code, str)
            or not re.fullmatch(r"[0-9]{5}", code)
            or code.endswith("000")
        ):
            raise ValueError("expected non-sido five-digit LAWD code")
        codes.add(code)
    ordered_codes = sorted(codes, key=lambda code: (not code.startswith("11"), code))
    observed = {}
    for (code, ym), value in coverage.items():
        _month(ym)
        stamp = _day(value)
        if stamp > day:
            raise ValueError("future observation")
        observed[(code, ym)] = stamp
    start = max(_month(sale.start), _month(rent.start))
    end = min(
        current,
        _month(sale.end) if sale.end else current,
        _month(rent.end) if rent.end else current,
    )
    capacity = budget.pair_capacity
    if start > end:
        return DailyPlan(day, (), capacity, 0, capacity, 0, 0, None, None)
    legacy = (
        legacy_fixed_month and capacity > 0 and current - 12 <= start == end < current
    )
    share = budget.lane_capacity(20) if legacy else capacity
    refresh = []
    for month in range(max(start, current - 12), end + 1):
        ym = _ym(month)
        for code in ordered_codes:
            stamp = observed.get((code, ym))
            due = day if legacy and stamp is None else refresh_due_on(ym, stamp, day)
            if due is not None and due <= day:
                priority = (stamp is not None, due, -month, stamp or date.min)
                refresh.append((priority, (code, ym)))
    # Retain the region order when all refresh priorities match.
    refresh.sort(key=lambda candidate: candidate[0])
    items = [PlannedPair(*pair, "refresh") for _, pair in refresh[:share]]
    if legacy:
        ym = _ym(start)
        selected = {item.lawd_code for item in items}
        missing = [
            code
            for code in ordered_codes
            if code not in selected and (code, ym) not in observed
        ]
        items.extend(
            PlannedPair(code, ym, "backfill")
            for code in missing[: capacity - len(items)]
        )
    elif not refresh and capacity:
        audit = sorted(
            (
                pair
                for pair, stamp in observed.items()
                if pair[0] in codes
                and start <= _month(pair[1]) <= min(end, current - 13)
                and stamp < day
            ),
            key=lambda pair: (
                observed[pair],
                -_month(pair[1]),
                not pair[0].startswith("11"),
                pair[0],
            ),
        )
        items = [
            PlannedPair(*pair, "audit")
            for pair in audit[: budget.lane_capacity(budget.audit_percent)]
        ]
        for month in range(min(end, current - 1), start - 1, -1):
            if len(items) == capacity:
                break
            ym = _ym(month)
            for code in ordered_codes:
                if len(items) == capacity:
                    break
                if (code, ym) not in observed:
                    items.append(PlannedPair(code, ym, "backfill"))
    return DailyPlan(
        day,
        tuple(items),
        capacity,
        len(refresh),
        share,
        max(0, len(refresh) - share),
        len(items) * budget.requests_per_pair,
        _ym(start),
        _ym(end),
    )
