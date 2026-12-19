# SPDX-License-Identifier: AGPL-3.0-only
"""Offline cases for the output definitions and missing-vs-zero semantics."""

import csv
from datetime import date
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import shutil
import tempfile
import unittest
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq

from kapa_runtime.stats import market as stats
from kapa_runtime.stats.common import CARD_EDITIONS


class Definitions(unittest.TestCase):
    def test_quantiles_and_cancellation(self):
        prices = list(map(Decimal, [100, 200, 300, 500]))
        self.assertEqual(
            [stats.quantile(prices, p) for p in (1, 2, 3)], [175, 250, 350]
        )
        self.assertIsNone(stats.quantile([], 2))
        self.assertTrue(stats.is_cancelled(" O ", None))
        self.assertTrue(stats.is_cancelled(None, date(2026, 2, 1)))
        for value in (None, " ", " N ", "n", "0"):
            self.assertFalse(stats.is_cancelled(value, None))

    def test_coverage_states(self):
        def cell(district, kind):
            return "200601", district, kind

        zero, observed, missing = (
            cell("11110", "sale"),
            cell("11110", "rent"),
            cell("11140", "sale"),
        )
        cov = {
            "declared": {zero, observed, missing},
            "observed": {zero, observed},
            "zero": {zero},
            "not_collected": {missing},
        }
        rows = list(stats.coverage_rows(cov))
        self.assertEqual(len(rows), 25)
        self.assertEqual(rows[0][-2:], ("zero", "observed"))
        self.assertEqual(rows[1][-2:], ("not_collected", "not_in_manifest"))

    def test_manifest_current_only_with_explicit_zero_and_missing(self):
        def coverage_key(kind):
            return dict(
                deal_ymd="200601",
                lawd_code="11110",
                service_id=f"molit-apartment-{kind}",
            )

        sale, rent = coverage_key("sale"), coverage_key("rent")
        current = (
            "data/observations/new/asset_type=apartment/transaction_type=sale/"
            "lawd_code=11110/contract_year=2006/contract_month=01/part-00001.parquet"
        )
        root = {
            "schema_version": "kapa-runtime-release/2",
            "data_schema_version": "kapa-runtime-data/2",
            "release_id": "test",
            "coverage_shards": [],
            "coverage": dict(
                declared=[sale, rent],
                observed=[sale],
                zero=[sale],
                not_collected=[rent],
                complete=False,
            ),
            "selected_partitions": [
                sale
                | dict(
                    rows=0,
                    observation_id="new",
                    status="zero",
                    schema="kapa-runtime-data/2",
                    previous_observation={"observation_id": "old"},
                    files=[dict(path=current, rows=0, sha256="0" * 64)],
                )
            ],
            "files": [dict(path="past-release.parquet", rows=42, sha256="1" * 64)],
        }
        with patch.object(
            stats, "download", return_value=json.dumps(root).encode()
        ) as fetch:
            _, selected, cov = stats.load_selection("0" * 40)
            self.assertEqual(
                [f["path"] for p in selected.values() for f in p["files"]], [current]
            )
            self.assertEqual(
                next(stats.coverage_rows(cov))[-2:], ("zero", "not_collected")
            )
            fetch.assert_called_once()
        reused = root["selected_partitions"][0] | rent
        invalid = root | {"selected_partitions": [*root["selected_partitions"], reused]}
        with patch.object(stats, "download", return_value=json.dumps(invalid).encode()):
            with self.assertRaisesRegex(ValueError, "Observation reused"):
                stats.load_selection("0" * 40)
        root["selected_partitions"] *= 2
        with patch.object(stats, "download", return_value=json.dumps(root).encode()):
            with self.assertRaisesRegex(ValueError, "Duplicate current partition"):
                stats.load_selection("0" * 40)

    def partition(self, kind, records):
        from kapa_runtime.storage.parquet import SCHEMAS

        schema = SCHEMAS["kapa-runtime-data/2"]
        defaults = dict(
            contract_date=date(2006, 1, 9),
            lawd_code="11110",
            asset_type="apartment",
            transaction_type=kind,
            observation_id="test",
            source_price_unit="10k-KRW",
        )
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as work:
            work = Path(work)
            files = []
            for index, source_rows in enumerate(records):
                source = work / f"{index}.parquet"
                pq.write_table(
                    pa.Table.from_pylist(
                        [defaults | row for row in source_rows], schema=schema
                    ),
                    source,
                )
                files.append(
                    dict(
                        path=source.name,
                        rows=len(source_rows),
                        sha256=hashlib.sha256(source.read_bytes()).hexdigest(),
                    )
                )
            part = dict(
                rows=sum(f["rows"] for f in files), observation_id="test", files=files
            )

            def copy(url, target, _digest):
                shutil.copyfile(work / url.rsplit("/", 1)[1], target)

            with patch.object(stats, "download", side_effect=copy):
                return stats.partition_stats(
                    "0" * 40, ("200601", "11110", kind), part, work / "input.parquet"
                )

    def test_missing_or_wrong_source_unit(self):
        for unit in (None, "KRW"):
            with self.assertRaisesRegex(ValueError, "source price unit"):
                self.partition("sale", [[dict(source_price_unit=unit)]])

    def test_sale_multiple_shards_exclusions_and_unit_price(self):
        eligible = dict(area_type="exclusive", area_m2=Decimal(50))
        row, audit, files = self.partition(
            "sale",
            [
                [
                    eligible | dict(price_krw=10_000_000),
                    dict(price_krw=20_000_000),
                    eligible | dict(price_krw=100_000_000, cancellation_status="O"),
                ],
                [eligible | dict(price_krw=30_000_000), dict(price_krw=None)],
            ],
        )
        self.assertEqual(
            row[3:],
            (
                4,
                1,
                "1500.000000",
                "2000.000000",
                "2500.000000",
                "2000.000000",
                "40.000000",
            ),
        )
        self.assertEqual([f["rows"] for f in files], [3, 2])
        self.assertEqual(audit["invalid_sale_price"], 1)
        self.assertEqual(audit["invalid_unit_price_area"], 1)

    def test_rent_excludes_jeonse_from_monthly_rent_stat(self):
        row, audit, _ = self.partition(
            "rent",
            [
                [
                    dict(monthly_rent_krw=0, deposit_krw=50_000_000),
                    dict(monthly_rent_krw=1_000_000, deposit_krw=0),
                    dict(monthly_rent_krw=2_000_000, deposit_krw=10_000_000),
                    dict(monthly_rent_krw=3_000_000, deposit_krw=None),
                ]
            ],
        )
        self.assertEqual(row[3:], (1, 3, "5000.000000", "500.000000", "200.000000"))
        self.assertEqual(audit["invalid_deposit"], 1)
        with self.assertRaisesRegex(ValueError, "cannot classify"):
            self.partition("rent", [[{}]])

    def test_card_tracks_selected_months_and_uses_public_examples(self):
        import ast
        import re

        sha, data_commit = "a" * 40, "b" * 40
        selected = {
            (month, gu, kind): {"fetched_at": "2029-12-31T16:40:00Z"}
            for month, districts in [
                ("202912", ["11680"]),
                ("203001", ["11680"]),
                ("203003", ["11680", "11110"]),
            ]
            for gu in districts
            for kind in ("sale", "rent")
        }
        sales = [
            (*stats.display_key(m, d), 1, 0, "1", "1", "1", "1", "1")
            for m, d, k in selected
            if k == "sale"
        ]
        counts = {
            "monthly_gu_sale.csv": len(sales),
            "monthly_gu_rent.csv": 4,
            "coverage.csv": 7275,
        }
        args = (sha, "release-test", selected, sales, counts, "2030-03")
        for rev in (None, data_commit):
            card = stats.readme(*args, card_data_revision=rev)
            self.assertIn("2029-12~2030-01(1개 구)과 2030-03(2개 구)", card)
            self.assertIn("**2030-03은 2개 구만**", card)
            self.assertIn("2006-01~2030-03 × 25개 구", card)
            self.assertIn("2030-01 계약", card)
            self.assertIn("2030-01-01(KST", card)  # UTC date differs
            self.assertIn("원본 `release-test`", card)
            for warning in (
                "0건 ≠ 거래 없음",
                "토지 지가변동률이 아니므로 시점수정에 대체 금지",
            ):
                self.assertIn(warning, card)
            code = card.split("```python\n")[1].split("```")[0]
            ast.parse(code)
            self.assertIn('rows.year_month == "2030-01"', code)
            self.assertIn('rows.lawd_code == "11680"', code)
            self.assertIn('rev = "' + (rev or "main") + '"', code)
            self.assertIn("https://huggingface.co/datasets/kapanet-dev/", code)
            self.assertNotRegex(code.lower(), r"token|login|credential|authorization")
            self.assertEqual(
                set(re.findall(r"kapa-market-stats/(?:tree|resolve)/([\w-]+)", card)),
                {rev or "main"},
            )
            self.assertEqual("인용할 때 HF 커밋 SHA를 함께 기록" in card, rev is None)
        selected.pop(("203003", "11110", "rent"))
        card = stats.readme(
            sha,
            "other",
            selected,
            sales,
            counts | {"monthly_gu_rent.csv": 3},
            "2030-03",
        )
        self.assertIn("매매: 2029-12~2030-01(1개 구)과 2030-03(2개 구); 전월세:", card)
        self.assertIn("2030-03(1개 구)", card)

    def test_zero_rows(self):
        sale, _, _ = self.partition("sale", [[]])
        rent, _, _ = self.partition("rent", [[]])
        self.assertEqual(sale[3:], (0, 0, "", "", "", "", ""))
        self.assertEqual(rent[3:], (0, 0, "", "", ""))


def test_layout_s_stops_before_shards_or_partition_reads(capsys):
    from kapa_runtime.cli import main

    sha = "1" * 40
    for version in ("kapa-runtime-release/3", "kapa-runtime-release/4", None):
        with patch.object(
            stats,
            "download",
            return_value=json.dumps({"schema_version": version}).encode(),
        ) as fetch:
            with tempfile.TemporaryDirectory(dir=Path(__file__).parent) as work:
                out = Path(work) / "new"
                assert (
                    main(
                        [
                            "stats",
                            "market-build",
                            "--revision",
                            sha,
                            "--output-dir",
                            str(out),
                        ]
                    )
                    == 1
                )
                assert json.loads(capsys.readouterr().out) == {
                    "error_code": "unsupported_release_schema"
                }
                assert not out.exists()
        fetch.assert_called_once_with(stats.resolve_url(sha, "manifests/release.json"))


def test_market_build_verify_and_resume_with_pinned_fake_hub():
    import io
    from kapa_runtime.cli import main
    from kapa_runtime.stats import card_commit
    from unittest.mock import Mock

    sha, data_sha = "a" * 40, "b" * 40
    cell = dict(deal_ymd="200601", lawd_code="11110", service_id="molit-apartment-sale")
    path = (
        "data/observations/new/asset_type=apartment/transaction_type=sale/lawd_code=11110/"
        "contract_year=2006/contract_month=01/part-00001.parquet"
    )
    from kapa_runtime.storage.parquet import SCHEMAS

    schema = SCHEMAS["kapa-runtime-data/2"]
    buf = io.BytesIO()
    pq.write_table(pa.Table.from_pylist([], schema=schema), buf)
    body = buf.getvalue()
    root = dict(
        schema_version="kapa-runtime-release/2",
        data_schema_version="kapa-runtime-data/2",
        release_id="fixture",
        coverage_shards=[],
        coverage=dict(
            declared=[cell],
            observed=[cell],
            zero=[cell],
            not_collected=[],
            complete=True,
        ),
        selected_partitions=[
            cell
            | dict(
                rows=0,
                observation_id="new",
                status="zero",
                schema="kapa-runtime-data/2",
                files=[
                    dict(path=path, rows=0, sha256=hashlib.sha256(body).hexdigest())
                ],
            )
        ],
    )
    blobs = {
        stats.resolve_url(sha, "manifests/release.json"): json.dumps(root).encode(),
        stats.resolve_url(sha, path): body,
    }
    opener = Mock()
    opener.open.side_effect = lambda url, timeout: io.BytesIO(blobs[url])
    with (
        tempfile.TemporaryDirectory(dir=Path(__file__).parent) as work,
        patch.object(stats, "build_opener", return_value=opener),
    ):
        out, pinned = Path(work) / "data", Path(work) / "pinned"
        args = ["--revision", sha, "--output-dir", str(out)]
        assert main(["stats", "market-build", *args]) == 0
        assert "# 아파트 매매·전월세 월별 실거래 요약" in (out / "README.md").read_text(
            encoding="utf-8"
        )
        assert "첫 수집 지역은 서울이었다." in (out / "README.md").read_text(
            encoding="utf-8"
        )
        assert main(["stats", "market-verify", *args, "--workers", "2"]) == 0
        stats.build(sha, pinned, 1, data_sha)
        assert {
            p.name
            for p in out.iterdir()
            if p.read_bytes() != (pinned / p.name).read_bytes()
        } == {"README.md"}
        commit = Mock(return_value="c" * 40)

        def read_at(repo, rev, path):
            assert (repo, rev) == (card_commit.MARKET, data_sha)
            return (out / path).read_bytes()

        assert (
            card_commit.finish_card_commit(
                card_commit.MARKET, data_sha, read_at=read_at, commit=commit
            )
            == "c" * 40
        )
        commit.assert_called_once_with(
            card_commit.MARKET,
            {"README.md": (pinned / "README.md").read_bytes()},
            parent_commit=data_sha,
        )
        assert (
            main(
                [
                    "stats",
                    "market-verify",
                    "--revision",
                    sha,
                    "--output-dir",
                    str(pinned),
                    "--card-data-revision",
                    data_sha,
                ]
            )
            == 0
        )
        historical_release, historical_selected, _ = stats.load_selection(sha)
        counts = json.loads((out / "provenance.json").read_bytes())["output_csv_rows"]
        sale_rows = list(
            csv.reader(
                io.StringIO((out / "monthly_gu_sale.csv").read_bytes().decode("utf-8"))
            )
        )[1:]
        card_args = (
            sha,
            historical_release,
            historical_selected,
            sale_rows,
            counts,
            "2006-01",
        )
        for edition in CARD_EDITIONS:
            historical = stats.readme_bytes(*card_args, **edition)
            (out / "README.md").write_bytes(historical)
            assert main(["stats", "market-verify", *args]) == 0
            assert (out / "README.md").read_bytes() == historical
        (out / "README.md").write_bytes(historical + b" ")
        assert main(["stats", "market-verify", *args]) == 1
        (out / "README.md").write_bytes(historical)
        (out / "monthly_gu_sale.csv").write_bytes(b"changed")
        assert main(["stats", "market-verify", *args]) == 1
        (out / "unexpected").touch()
        assert main(["stats", "market-verify", *args]) == 1
        blobs[stats.resolve_url(sha, path)] = b"corrupt"
        rejected = Path(work) / "rejected"
        assert (
            main(
                [
                    "stats",
                    "market-build",
                    "--revision",
                    sha,
                    "--output-dir",
                    str(rejected),
                ]
            )
            == 1
        )
        assert not rejected.exists()
    with patch.object(stats, "build_opener", side_effect=AssertionError):
        with unittest.TestCase().assertRaises(SystemExit):
            main(
                [
                    "stats",
                    "market-build",
                    "--revision",
                    "main",
                    "--output-dir",
                    "unused",
                ]
            )
