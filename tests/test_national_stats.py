# SPDX-License-Identifier: AGPL-3.0-only
import pytest

from kapa_runtime.accumulation import lawd_reference
from kapa_runtime.stats import market as m


def test_region_selection():
    for item in lawd_reference(True)[0]:
        code = item["code"]
        assert (
            m.key(
                {
                    "deal_ymd": "202611",
                    "lawd_code": code,
                    "service_id": "molit-apartment-sale",
                }
            )[1]
            == code
        )
    with pytest.raises(ValueError):
        m.key(
            {
                "deal_ymd": "202611",
                "lawd_code": "99999",
                "service_id": "molit-apartment-sale",
            }
        )


def test_coverage_scope():
    for code, n in [("11110", 25), ("26110", 256)]:
        k = ("200601", code, "sale")
        cov = {"declared": {k}, "observed": {k}, "zero": set(), "not_collected": set()}
        rows = list(m.coverage_rows(cov))
        assert len(rows) == n
        assert [r[-2:] for r in rows if r[1] == code] == [
            ("observed", "not_in_manifest")
        ]


def test_declared_is_not_observed():
    a = ("202601", "11110", "sale")
    b = ("202601", "26110", "rent")
    cov = {"declared": {a, b}, "observed": {a}, "zero": set(), "not_collected": {b}}
    info = m.national_summary(cov)
    assert info["declared_regions"] == 2
    assert info["observed_regions"] == {"sale": 1, "rent": 0}
    card = m.national_card(
        "a" * 40,
        "release",
        cov,
        dict(
            zip(
                ["monthly_gu_sale.csv", "monthly_gu_rent.csv", "coverage.csv"],
                [1, 0, 256],
            )
        ),
        "2026-01",
    ).decode()
    assert "전국 256개" in card and "임대 0개" in card and "서울 아파트" not in card
    assert m.national_summary({"declared": {a}}) is None
