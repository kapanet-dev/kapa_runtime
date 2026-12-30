# SPDX-License-Identifier: AGPL-3.0-only
"""Offline tests. All requests use a probe-derived synthetic transport."""

from contextlib import redirect_stderr, redirect_stdout
from datetime import datetime, timezone
from decimal import Decimal
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.parse import parse_qs, quote, quote_plus, urlsplit

from kapa_runtime.stats import card_commit
from kapa_runtime import cli
from kapa_runtime.credentials import Secret
from kapa_runtime.stats import cli as stats_cli, rone as b, rone_collect as c

SALE, JEONSE = c.TABLES
END = "202649"
NOW = datetime(2026, 12, 6, 4, tzinfo=timezone.utc)
KEY = "fake+private-test-key"
TOKEN = "78.470782991607612345678900E+00"


def page(service, rows, count=None, code="INFO-000", echo=None):
    result = {"CODE": code, "MESSAGE": echo if echo is not None else "fixture"}
    return json.dumps(
        {
            service: [
                {
                    "head": [
                        {"list_total_count": len(rows) if count is None else count},
                        {"RESULT": result},
                    ]
                },
                {"row": rows},
            ]
        },
        ensure_ascii=True,
    ).replace('"TOKEN"', TOKEN)


class FixtureTransport:
    def __init__(self, end=END):
        self.end = end
        # Minimal synthetic responses; no operator probes or raw files are fixtures.
        self.meta = dict(
            STATBL_ID=SALE,
            STATBL_NM="(주) 매매가격지수",
            STAT_ID="S123",
            DTACYCLE_CD="WK",
            TOP_ORG_NM="한국부동산원",
            OPEN_STATE="Y",
            RPSTUI_NM="기준시점 : 2026.07.06 = 100",
        )
        self.data = dict(
            STATBL_ID=SALE,
            DTACYCLE_CD="WK",
            GRP_ID=None,
            ITM_ID=10001,
            ITM_NM="지수",
            ITM_FULLNM="지수",
            UI_NM="지수",
            CLS_ID=1,
            CLS_NM="전국",
            CLS_FULLNM="전국",
            WRTTIME_IDTFR_ID="201219",
            WRTTIME_DESC="2012-05-07",
            DTA_VAL=78,
        )
        self.time = 0.0
        self.calls = []

    def get(self, url):
        parsed = urlsplit(url)
        query = {k: v[0] for k, v in parse_qs(parsed.query).items()}
        if query.pop("KEY") != KEY:
            raise AssertionError("Test request did not use its synthetic key")
        path = parsed.path.rsplit("/", 1)[-1].split(".")[0]
        self.calls.append((self.time, path, query))
        table = query["STATBL_ID"]
        if path == c.META:
            return page(
                path,
                [
                    {
                        **self.meta,
                        "STATBL_ID": table,
                        "STATBL_NM": f"(주) {c.TABLES[table]}",
                        "REQUEST_URL": url,
                        "EXTRA": {"encoded": quote(url, safe="")},
                    }
                ],
                echo=" ".join(
                    (KEY, quote(KEY, safe=""), quote(quote(KEY, safe=""), safe=""))
                ),
            )
        offset = 0 if table == SALE else 20000
        item = 10001 if table == SALE else 10101

        def row(week, cls, name, full, raw="TOKEN"):
            return {
                **self.data,
                "STATBL_ID": table,
                "CLS_ID": cls + offset,
                "CLS_NM": name,
                "CLS_FULLNM": full,
                "ITM_ID": item,
                "WRTTIME_IDTFR_ID": week,
                "WRTTIME_DESC": c.week_date(week).isoformat(),
                "DTA_VAL": raw,
            }

        territories = [(1, "전국", "전국"), (2, "서울", "전국>서울")]
        if "CLS_ID" not in query:
            source = [row(self.end, i, "기타", f"서울>기타{i}") for i in range(3, 104)]
            source.extend(
                row(self.end, *x) for x in territories
            )  # Targets occur past page 1.
            begin = (int(query["pIndex"]) - 1) * c.PAGE_SIZE
            return page(path, source[begin : begin + c.PAGE_SIZE], len(source))
        region = next(x for x in territories if query["CLS_ID"] == str(x[0] + offset))
        assert query["ITM_ID"] == str(item)
        assert (
            query["START_WRTTIME"] == c.window(self.end)[0]
            and query["END_WRTTIME"] == self.end
        )
        values = dict(zip(c.window(END), (None, 0, "미공표")))
        rows = [
            row(week, *region, raw=values.get(week, "TOKEN"))
            for week in c.window(self.end)
        ]
        return page(path, rows[::-1])

    def pause(self, amount):
        self.time += amount

    def collector(self, transport=None, cap=20):
        return c.Collector(
            Secret(KEY),
            cap,
            self.get if transport is None else transport,
            clock=lambda: self.time,
            pause=self.pause,
        )


class TestRone(unittest.TestCase):
    def setUp(self):
        self.fixture = FixtureTransport()
        work = tempfile.TemporaryDirectory(
            prefix=".test-rone-", dir=Path(__file__).parent
        )
        self.addCleanup(work.cleanup)
        self.work = Path(work.name)
        self.raw = self.work / "raw"

    def test_probe_exact_value_and_negative_zero(self):
        payload = page(
            c.DATA, [self.fixture.data | {"DTA_VAL": "TOKEN"}], 169769
        ).replace(TOKEN, "78.4707829916076")
        total, rows = c.parse_response(payload, c.DATA)
        self.assertEqual(total, 169769)
        self.assertEqual(
            b.exact_value(rows[0]["DTA_VAL"]),
            ("78.4707829916076", Decimal("78.4707829916076"), None),
        )
        self.assertEqual(
            b.exact_value(c.json_doc('{"v":-0}')["v"]), ("-0", Decimal("-0"), None)
        )

    def test_no_key_in_files_or_cli(self):
        output = io.StringIO()
        collector_type = c.Collector

        def client(secret, cap):
            return collector_type(
                secret,
                cap,
                self.fixture.get,
                clock=lambda: self.fixture.time,
                pause=self.fixture.pause,
            )

        with (
            patch.object(stats_cli, "datetime") as clock,
            patch.dict("os.environ", {"RONE_API_KEY": KEY}),
            patch.object(c, "Collector", side_effect=client),
            redirect_stdout(output),
            redirect_stderr(output),
        ):
            clock.now.return_value = NOW
            self.assertEqual(
                cli.main(
                    [
                        "stats",
                        "rone-collect",
                        "--end-week",
                        END,
                        "--raw-dir",
                        str(self.raw),
                    ]
                ),
                0,
            )
        self.assertNotIn(KEY, output.getvalue())
        for f in self.raw.iterdir():
            payload = f.read_text(encoding="utf-8")
            self.assertNotIn(KEY, payload)
            self.assertNotIn("fake%2Bprivate-test-key", payload)
            self.assertNotIn("fake%252Bprivate-test-key", payload)
        meta = next(self.raw.glob("*-meta-*.json")).read_text(encoding="utf-8")
        for omitted in ("MESSAGE", "REQUEST_URL", "EXTRA", "STATBL_CMMT"):
            self.assertNotIn(omitted, meta)
        self.assertEqual(c.redact('"fake\\u002bprivate-test-key"', KEY), '"***"')
        self.assertEqual(c.redact('"fake%2bprivate-test-key"', KEY), '"***"')
        self.assertEqual(len(self.fixture.calls), 10)
        times = [x[0] for x in self.fixture.calls]
        self.assertTrue(all(y - x >= 1 for x, y in zip(times, times[1:])))

    def test_plus_space_and_multiple_encoding_forms_masked(self):
        key = "synthetic key+%/"
        encoders = (quote, quote_plus)
        once = {f(key, safe="") for f in encoders}
        for form in {key, *once, *(f(v, safe="") for f in encoders for v in once)}:
            self.assertEqual(c.redact(json.dumps("echo:" + form), key), '"echo:***"')

    def test_residual_encoded_key_stops_without_writing_page(self):
        # Noncanonical percent encoding of an otherwise URL-safe character.
        echo = "%66ake%252bprivate-test-key"
        client = self.fixture.collector(
            lambda url: page(c.META, [self.fixture.meta], echo=echo)
        )
        stage = self.work / "stage"
        stage.mkdir()
        with self.assertRaisesRegex(c.Invalid, "Residual credential") as failure:
            client.fetch(stage, "test.json", c.META, c.meta_params(SALE), 1)
        self.assertNotIn(KEY, str(failure.exception))
        self.assertNotIn(echo, str(failure.exception))
        self.assertEqual(list(stage.iterdir()), [])
        self.assertEqual(client.call_count, 1)

    def test_deeply_encoded_key_in_discovery_stops_before_page_write(self):
        for layers in (3, 5):
            echo = KEY
            for _ in range(layers):
                echo = quote(echo, safe="")
            row = {**self.fixture.data, "CLS_NM": echo}
            client = self.fixture.collector(lambda url: page(c.DATA, [row]))
            with (
                self.subTest(layers=layers),
                self.assertRaisesRegex(c.Invalid, "Residual credential") as failure,
            ):
                client.fetch(
                    self.work,
                    "test.json",
                    c.DATA,
                    c.data_params(SALE, "201219", "201219"),
                    1,
                )
            self.assertNotIn(echo, str(failure.exception))
            self.assertEqual(list(self.work.iterdir()), [])

    def test_unresolved_encoding_at_limit_fails_closed(self):
        echo = "%41"
        for _ in range(10):
            echo = quote(echo, safe="")
        with self.assertRaisesRegex(c.Invalid, "exceeded credential decoding limit"):
            c.redact(json.dumps(echo), KEY)

    def test_projection_denies_markers_except_exact_percent_unit(self):
        row = {**self.fixture.data, "UI_NM": "%"}
        self.assertEqual(
            c.parse_response(c.private_payload(c.DATA, 1, [row], SALE), c.DATA)[1][0][
                "UI_NM"
            ],
            "%",
        )
        for field, value in (
            ("UI_NM", "% change"),
            ("CLS_NM", "지역 %"),
            ("ITM_NM", chr(92) + "u0061"),
        ):
            with self.subTest(field=field), self.assertRaises(c.Invalid):
                c.private_payload(c.DATA, 1, [{**row, field: value}], SALE)

    def test_malformed_stat_id_blocks_collection_and_public_build(self):
        c.collect(self.raw, END, self.fixture.collector(), NOW)
        index = self.raw / "snapshot.json"
        snapshot = json.loads(index.read_bytes())
        ref = snapshot["tables"][SALE]["meta"][0]
        path = self.raw / ref["name"]
        for bad in ("C:/synthetic/private-key-path", {"key": KEY}, 123, "x" * 41):
            with self.subTest(kind=type(bad).__name__):
                row = {**self.fixture.meta, "STAT_ID": bad}
                payload = page(c.META, [row]).encode("utf-8")
                path.write_bytes(payload)
                ref["sha256"] = c.digest(payload)
                index.write_bytes(c.json_bytes(snapshot))
                with self.assertRaisesRegex(c.Invalid, "Invalid source STAT_ID"):
                    b.build(self.raw, self.work / "release")
                self.assertFalse((self.work / "release").exists())
                client = self.fixture.collector(lambda url: payload.decode("utf-8"))
                with self.assertRaisesRegex(c.Invalid, "Invalid source STAT_ID"):
                    c.collect(self.work / "invalid-raw", END, client, NOW)
                self.assertEqual(client.call_count, 1)
                self.assertFalse((self.work / "invalid-raw").exists())

    def test_cap_above_20_fails_before_key_access_or_request(self):
        with self.assertRaisesRegex(c.Invalid, "from 8 through 20"):
            self.fixture.collector(cap=21)
        client = self.fixture.collector()
        client.cap = 21
        with self.assertRaisesRegex(c.Invalid, "from 8 through 20"):
            client.fetch(self.work, "test.json", c.META, c.meta_params(SALE), 1)
        self.assertEqual(client.call_count, 0)
        error = io.StringIO()
        with (
            patch.object(stats_cli, "load_secret") as key_read,
            redirect_stderr(error),
            self.assertRaises(SystemExit),
        ):
            cli.main(
                [
                    "stats",
                    "rone-collect",
                    "--end-week",
                    END,
                    "--max-calls",
                    "21",
                    "--key-file",
                    "unused",
                ]
            )
        key_read.assert_not_called()
        self.assertEqual(self.fixture.calls, [])

    def test_dry_run_never_reads_key(self):
        output = io.StringIO()
        with (
            patch.object(stats_cli, "datetime") as clock,
            patch.object(stats_cli, "load_secret", side_effect=AssertionError),
            patch.object(c, "Collector", side_effect=AssertionError),
            redirect_stdout(output),
        ):
            clock.now.return_value = NOW
            self.assertEqual(
                cli.main(
                    [
                        "stats",
                        "rone-collect",
                        "--end-week",
                        END,
                        "--dry-run",
                        "--key-file",
                        "unused",
                    ]
                ),
                0,
            )
        lines = json.loads(output.getvalue())["plan"]
        self.assertEqual(len(lines), 8)
        self.assertTrue(all("KEY=***" in line for line in lines))

    def test_short_page_stops_before_more_calls(self):
        def short(url):
            payload = self.fixture.get(url)
            _, batch = (
                c.parse_response(payload, c.DATA)
                if "SttsApiTblData.do" in url
                else (None, None)
            )
            return page(c.DATA, batch[:-1], 103) if batch is not None else payload

        with self.assertRaisesRegex(c.Invalid, "Incomplete or oversized"):
            c.collect(self.raw, END, self.fixture.collector(short), NOW)
        self.assertEqual(len(self.fixture.calls), 3)
        self.assertFalse(self.raw.exists())

    def test_changed_total_stops(self):
        def changed(url):
            payload = self.fixture.get(url)
            if "SttsApiTblData.do" in url and "pIndex=2" in url:
                _, rows = c.parse_response(payload, c.DATA)
                return page(c.DATA, rows, 104)
            return payload

        with self.assertRaisesRegex(c.Invalid, "list_total_count changed"):
            c.collect(self.raw, END, self.fixture.collector(changed), NOW)
        self.assertEqual(len(self.fixture.calls), 4)
        self.assertFalse(self.raw.exists())

    def test_result_stops_without_secret(self):
        client = self.fixture.collector(
            lambda url: page(c.META, [{}], code="ERROR-300", echo=KEY)
        )
        with self.assertRaisesRegex(c.Invalid, "RESULT was not INFO-000") as failure:
            c.collect(self.raw, END, client, NOW)
        self.assertNotIn(KEY, str(failure.exception))
        self.assertFalse(self.raw.exists())
        self.assertEqual(client.call_count, 1)

    def test_http_error_has_no_key_or_retry(self):
        def http_error(url):
            raise HTTPError(url, 429, KEY, {}, None)

        client = self.fixture.collector(http_error)
        with self.assertRaisesRegex(c.Invalid, "HTTP error") as failure:
            c.collect(self.raw, END, client, NOW)
        self.assertEqual(client.call_count, 1)
        self.assertNotIn(KEY, str(failure.exception))
        self.assertIsNone(failure.exception.__context__)
        self.assertFalse(self.raw.exists())

    def test_cap_prevents_continuing_full_table(self):
        def oversized(url):
            payload = self.fixture.get(url)
            return (
                payload.replace("103", "169769", 1)
                if "SttsApiTblData.do" in url
                else payload
            )

        with self.assertRaisesRegex(c.Invalid, "call cap"):
            c.collect(self.raw, END, self.fixture.collector(oversized), NOW)
        self.assertEqual(len(self.fixture.calls), 3)
        self.assertFalse(self.raw.exists())

    def test_exact_value_deterministic_release_and_verify(self):
        c.collect(self.raw, END, self.fixture.collector(), NOW)
        first, second = self.work / "release-1", self.work / "release-2"
        count, ext = b.build(self.raw, first)
        self.assertEqual(count, 208)
        self.assertEqual(b.build(self.raw, second), (count, ext))
        self.assertEqual(b.build(self.raw, first, verify=True), (count, ext))
        manifest = json.loads((first / "manifests/release.json").read_bytes())
        self.assertEqual(
            sum(f["rows"] for f in manifest["files"] if f["path"].startswith("data/")),
            208,
        )
        for path in first.rglob("*"):
            if path.is_file():
                self.assertEqual(
                    path.read_bytes(), (second / path.relative_to(first)).read_bytes()
                )
        for file in manifest["files"]:
            self.assertEqual(
                c.digest((first / file["path"]).read_bytes()), file["sha256"]
            )
        raw_page = (self.raw / f"{SALE}-series1-001.json").read_text(encoding="utf-8")
        self.assertIn(f'"DTA_VAL":{TOKEN}', raw_page)
        values = b.load_snapshot(self.raw)[-1][SALE]
        self.assertEqual(values[0]["missing_reason"], "source_null")
        self.assertEqual(values[2]["value"], Decimal(0))
        self.assertEqual(values[4]["missing_reason"], "not_published")
        self.assertEqual(values[-1]["value_raw"], TOKEN)
        self.assertEqual(values[-1]["value"], Decimal(TOKEN))
        import pyarrow.parquet as pq

        self.assertEqual(ext, "parquet")
        records = pq.read_table(first / f"data/{SALE}/current.parquet").to_pylist()
        self.assertEqual(records[-1]["value_raw"], TOKEN)
        self.assertEqual(records[-1]["value"], Decimal(TOKEN))
        (first / "README.md").write_bytes(b"changed")
        with self.assertRaisesRegex(ValueError, "digest/bytes differ"):
            b.build(self.raw, first, verify=True)

    def test_card_tracks_published_weeks_basis_and_read_format(self):
        import ast
        import re

        tables = {
            t: dict(
                source_table_url="https://example.org/" + t,
                source_catalog_url="https://example.org",
                retrieved_on_kst="2030-02-05",
                base_period="2029-01-01",
                base_value="120.50",
            )
            for t in reversed(c.TABLES)
        }
        for ext in ("csv", "parquet"):
            for rev in (None, "b" * 40):
                card = b.card(
                    tables,
                    "test-edition",
                    ["203004", "203005"],
                    ext,
                    card_data_revision=rev,
                )
                for text in (
                    "2030년 4주~2030년 5주(2주)",
                    "203004~203005 2주",
                    "2029-01-01=120.5",
                    "조사기준일 2030-01-28",
                    "수집일 2030-02-05(KST",
                    "릴리스 `test-edition`",
                    "토지 지가변동률이 아니므로 시점수정에 대체 금지",
                    "0건 ≠ 거래 없음",
                ):
                    self.assertIn(text, card)
                self.assertIn(
                    f"path: data/{SALE}/current.{ext}",
                    card.split("- config_name: jeonse")[0],
                )
                code = card.split("```python\n")[1].split("```")[0]
                ast.parse(code)
                self.assertIn('sale.period_raw == "203005"', code)
                self.assertIn('sale.cls_nm == "서울"', code)
                self.assertIn('"value_raw"', code)
                self.assertIn("pd.read_" + ext, code)
                self.assertIn('rev = "' + (rev or "main") + '"', code)
                self.assertIn("https://huggingface.co/datasets/kapanet-dev/", code)
                self.assertNotRegex(
                    code.lower(), r"token|login|credential|authorization"
                )
                self.assertEqual(
                    set(re.findall(r"rone-stats/(?:tree|resolve)/([\w-]+)", card)),
                    {rev or "main"},
                )
                self.assertEqual(
                    "인용할 때 HF 커밋 SHA를 함께 기록" in card, rev is None
                )

    def test_pinning_changes_only_card_and_manifest_hash(self):
        c.collect(self.raw, END, self.fixture.collector(), NOW)
        plain, pinned = self.work / "plain", self.work / "pinned"
        rev = "e" * 40
        b.build(self.raw, plain)
        b.build(self.raw, pinned, card_data_revision=rev)
        b.build(self.raw, pinned, card_data_revision=rev, verify=True)
        changed = {
            p.relative_to(plain).as_posix()
            for p in plain.rglob("*")
            if p.is_file()
            and p.read_bytes() != (pinned / p.relative_to(plain)).read_bytes()
        }
        self.assertEqual(changed, {"README.md", "manifests/release.json"})
        manifests = []
        for folder in (plain, pinned):
            manifest = json.loads((folder / "manifests/release.json").read_bytes())
            (entry,) = (f for f in manifest["files"] if f["path"] == "README.md")
            self.assertEqual(
                entry.pop("sha256"), c.digest((folder / "README.md").read_bytes())
            )
            manifests.append(manifest)
        self.assertEqual(*manifests)

    def test_iso_53_to_01_window_and_revision(self):
        previous = FixtureTransport("202053")
        latest = FixtureTransport("202101")
        old = self.work / "previous"
        c.collect(old, previous.end, previous.collector(), NOW)
        original = {p.name: p.read_bytes() for p in old.iterdir()}

        def revised(url):
            payload = latest.get(url)
            query = parse_qs(urlsplit(url).query)
            if query.get("STATBL_ID") == [SALE] and query.get("CLS_ID") == ["1"]:
                _, rows = c.parse_response(payload, c.DATA)
                for row in rows:
                    if row["WRTTIME_IDTFR_ID"] == "202053":
                        row["DTA_VAL"] = "100.01"
                return page(c.DATA, rows)
            return payload

        c.collect(self.raw, latest.end, latest.collector(revised), NOW)
        self.assertEqual(c.window("202101")[-2:], ["202053", "202101"])
        self.assertEqual(c.week_date("202053").isoformat(), "2020-12-28")
        self.assertEqual(c.week_date("202101").isoformat(), "2021-01-04")
        self.assertEqual(
            b.compare_windows(old, self.raw),
            {
                "entered_rows": 4,
                "expired_rows": 4,
                "revised_keys": [(SALE, "WK", "10001", "1", "202053")],
            },
        )
        self.assertEqual({p.name: p.read_bytes() for p in old.iterdir()}, original)
        unit = f"{SALE}-series1"
        old_receipt = json.loads(original["snapshot.json"])["requests"][unit]
        new_receipt = json.loads((self.raw / "snapshot.json").read_bytes())["requests"][
            unit
        ]
        self.assertNotEqual(
            old_receipt["pages"][0]["sha256"], new_receipt["pages"][0]["sha256"]
        )
        with self.assertRaisesRegex(c.Invalid, "disjoint windows"):
            b.compare_windows(self.raw, old)

    def test_resume_from_data_commit_with_cas_and_without_collector(self):
        c.collect(self.raw, END, self.fixture.collector(), NOW)
        plain, pinned = self.work / "plain", self.work / "pinned"
        sha = "d" * 40
        b.build(self.raw, plain)
        self.assertIn(
            "첫 수집 지역은 서울이었다.",
            (plain / "README.md").read_text(encoding="utf-8"),
        )
        b.build(self.raw, pinned, card_data_revision=sha)
        self.raw.rename(self.work / "private-offline")
        calls = []
        head = "c" * 40  # Another writer advanced between phases.

        def read_at(repo, rev, path):
            self.assertEqual((repo, rev), (card_commit.RONE, sha))
            return (plain / path).read_bytes()

        def commit(repo, files, *, parent_commit):
            calls.append(parent_commit)
            if parent_commit != head:
                raise RuntimeError("parent_commit mismatch")
            self.assertEqual(set(files), {"README.md", "manifests/release.json"})
            for rel, data in files.items():
                self.assertEqual(data, (pinned / rel).read_bytes())
            return "e" * 40

        with patch.object(c, "collect", side_effect=AssertionError):
            with self.assertRaisesRegex(RuntimeError, "parent_commit mismatch"):
                card_commit.finish_card_commit(
                    card_commit.RONE, sha, read_at=read_at, commit=commit
                )
            self.assertEqual(calls, [sha])  # no retry/rebase
            head = sha  # separate scenario: first commit is still head
            self.assertEqual(
                card_commit.finish_card_commit(
                    card_commit.RONE, sha, read_at=read_at, commit=commit
                ),
                "e" * 40,
            )

    def test_recover_pre_rename_data_commit_with_exact_card(self):
        from hashlib import sha256

        c.collect(self.raw, END, self.fixture.collector(), NOW)
        plain, pinned = self.work / "plain", self.work / "pinned"
        sha = "d" * 40
        b.build(self.raw, plain)
        b.build(self.raw, pinned, card_data_revision=sha)
        release_id, _, weeks, tables, _ = b.load_snapshot(self.raw)
        name = "manifests/release.json"
        old = "pacappkor/rone-stats"
        repo = card_commit.RONE

        def legacy_card(revision=None, namespace="pacappkor"):
            return b.card(
                tables,
                release_id,
                weeks,
                "parquet",
                revision,
                namespace=namespace,
                legacy_license=True,
            ).encode("utf-8")

        readme = legacy_card()
        manifest = json.loads((plain / name).read_bytes())
        readme_entry = next(f for f in manifest["files"] if f["path"] == "README.md")
        for namespace in ("kapanet-dev", "pacappkor"):
            with self.subTest(namespace=namespace):
                original = legacy_card(namespace=namespace)
                manifest["dataset"] = f"{namespace}/rone-stats"
                readme_entry["sha256"] = sha256(original).hexdigest()
                (plain / "README.md").write_bytes(original)
                (plain / name).write_bytes(c.json_bytes(manifest))
                b.build(self.raw, plain, verify=True)
                (plain / "README.md").write_bytes(original + b" ")
                with self.assertRaisesRegex(
                    ValueError, "Public file digest/bytes differ"
                ):
                    b.build(self.raw, plain, verify=True)
        self.raw.rename(self.work / "private-offline")
        calls = []

        def read_at(target, revision, path):
            self.assertEqual((target, revision), (repo, sha))
            if path == name:
                return c.json_bytes(manifest)
            if path == "README.md":
                return readme
            return (plain / path).read_bytes()

        def commit(target, files, *, parent_commit):
            self.assertEqual((target, parent_commit), (repo, sha))
            pinned_readme = legacy_card(sha)
            self.assertEqual(files["README.md"], pinned_readme)
            expected = json.loads((pinned / name).read_bytes()) | {"dataset": old}
            next(f for f in expected["files"] if f["path"] == "README.md")["sha256"] = (
                sha256(pinned_readme).hexdigest()
            )
            self.assertEqual(files[name], c.json_bytes(expected))
            calls.append(parent_commit)
            return "e" * 40

        with patch.object(c, "collect", side_effect=AssertionError):
            self.assertEqual(
                card_commit.finish_card_commit(
                    repo, sha, read_at=read_at, commit=commit
                ),
                "e" * 40,
            )
            readme += b"\n"
            with self.assertRaisesRegex(
                ValueError, "not_the_expected_first_commit_card"
            ):
                card_commit.finish_card_commit(
                    repo, sha, read_at=read_at, commit=commit
                )
            readme_entry["sha256"] = sha256(readme).hexdigest()
            with self.assertRaisesRegex(ValueError, "card_digest_mismatch"):
                card_commit.finish_card_commit(
                    repo, sha, read_at=read_at, commit=commit
                )
        self.assertEqual(calls, [sha])

    def test_verify_accepts_kapa_wording_edition(self):
        from hashlib import sha256
        from kapa_runtime.dataset_card import LICENSE_SCOPE_KAPA

        c.collect(self.raw, END, self.fixture.collector(), NOW)
        plain = self.work / "plain"
        b.build(self.raw, plain)
        self.assertIn(
            "KAPANET-DEV의 ", (plain / "README.md").read_text(encoding="utf-8")
        )
        release_id, _, weeks, tables, _ = b.load_snapshot(self.raw)
        original = b.card(
            tables, release_id, weeks, "parquet", license_scope=LICENSE_SCOPE_KAPA
        ).encode("utf-8")
        name = "manifests/release.json"
        manifest = json.loads((plain / name).read_bytes())
        next(f for f in manifest["files"] if f["path"] == "README.md")["sha256"] = (
            sha256(original).hexdigest()
        )
        (plain / "README.md").write_bytes(original)
        (plain / name).write_bytes(c.json_bytes(manifest))
        b.build(self.raw, plain, verify=True)
        (plain / "README.md").write_bytes(original + b" ")
        with self.assertRaisesRegex(ValueError, "Public file digest/bytes differ"):
            b.build(self.raw, plain, verify=True)

    def test_cli_build_then_verify_offline(self):
        c.collect(self.raw, END, self.fixture.collector(), NOW)
        args = [
            "--raw-dir",
            str(self.raw),
            "--output-dir",
            str(self.work / "public"),
            "--card-data-revision",
            "f" * 40,
        ]
        for step in ("rone-build", "rone-verify"):
            out = io.StringIO()
            with (
                redirect_stdout(out),
                patch.object(stats_cli, "load_secret", side_effect=AssertionError),
            ):
                self.assertEqual(cli.main(["stats", step, *args]), 0)
            self.assertEqual(
                json.loads(out.getvalue()), {"rows": 208, "format": "parquet"}
            )

    def test_request_evidence_survives_resume_and_matches_uninterrupted_run(self):
        class Interrupted(BaseException):
            pass

        def interrupt(url):
            if len(self.fixture.calls) == 5:
                raise Interrupted()
            return self.fixture.get(url)

        with self.assertRaises(Interrupted):
            c.collect(self.raw, END, self.fixture.collector(interrupt), NOW)
        partial = c.partial_dir(self.raw)
        journal = json.loads((partial / "journal.json").read_bytes())
        c.collect(self.raw, END, FixtureTransport().collector(), NOW)
        self.assertFalse(partial.exists())

        uninterrupted = self.work / "uninterrupted"
        c.collect(uninterrupted, END, FixtureTransport().collector(), NOW)
        self.assertEqual(
            {p.name: p.read_bytes() for p in self.raw.iterdir()},
            {p.name: p.read_bytes() for p in uninterrupted.iterdir()},
        )
        index = (self.raw / "snapshot.json").read_bytes()
        self.assertNotIn(KEY.encode(), index)
        requests = json.loads(index)["requests"]
        for prefix, unit in journal["units"].items():
            receipt = requests[prefix]
            self.assertEqual(receipt["params"], unit["request"]["params"])
            self.assertEqual(receipt["service"], unit["request"]["service"])
            for page_ref, ref in zip(receipt["pages"], unit["pages"], strict=True):
                self.assertEqual(page_ref["sha256"], ref["sha256"])
                self.assertEqual(page_ref["name"], ref["name"])
        b.load_snapshot(self.raw)

    def test_request_evidence_rejects_missing_duplicate_and_changed_receipts(self):
        c.collect(self.raw, END, self.fixture.collector(), NOW)
        path = self.raw / "snapshot.json"
        original = path.read_bytes()
        name = f"{SALE}-discovery"
        for fault in ("missing", "duplicate", "rows", "total", "params"):
            with self.subTest(fault=fault):
                snapshot = json.loads(original)
                receipt = snapshot["requests"][name]
                if fault == "missing":
                    del snapshot["requests"][name]
                elif fault == "duplicate":
                    receipt["pages"][1] = receipt["pages"][0]
                elif fault == "rows":
                    receipt["pages"][0]["rows"] += 1
                elif fault == "total":
                    receipt["total_rows"] += 1
                else:
                    receipt["params"]["KEY"] = KEY
                path.write_bytes(c.json_bytes(snapshot))
                with self.assertRaisesRegex(c.Invalid, "request evidence disagrees"):
                    b.load_snapshot(self.raw)

    def test_rehashed_extra_field_is_rejected_only_for_v2(self):
        c.collect(self.raw, END, self.fixture.collector(), NOW)
        index = self.raw / "snapshot.json"
        snapshot = json.loads(index.read_bytes())
        ref = snapshot["tables"][SALE]["discovery"][0]
        path = self.raw / ref["name"]
        original = path.read_bytes()
        payload = original.replace(b'"row":[{', b'"row":[{"extra":1,', 1)
        self.assertNotEqual(payload, original)
        path.write_bytes(payload)
        ref["sha256"] = c.digest(payload)
        receipt = snapshot["requests"][f"{SALE}-discovery"]
        receipt["pages"][0]["sha256"] = ref["sha256"]
        index.write_bytes(c.json_bytes(snapshot))
        with self.assertRaisesRegex(c.Invalid, "exact projection"):
            b.load_snapshot(self.raw)

        snapshot["schema_version"] = 1
        del snapshot["requests"]
        index.write_bytes(c.json_bytes(snapshot))
        b.load_snapshot(self.raw)

    def test_legacy_snapshot_reads_without_fabricating_evidence(self):
        c.collect(self.raw, END, self.fixture.collector(), NOW)
        path = self.raw / "snapshot.json"
        snapshot = json.loads(path.read_bytes())
        snapshot["schema_version"] = 1
        del snapshot["requests"]
        original = c.json_bytes(snapshot)
        path.write_bytes(original)
        b.load_snapshot(self.raw)
        self.assertEqual(path.read_bytes(), original)
        with self.assertRaisesRegex(c.Invalid, "Raw target must be new"):
            c.collect(self.raw, END, FixtureTransport().collector(), NOW)
        self.assertEqual(path.read_bytes(), original)

    def test_omitted_raw_page_is_rejected(self):
        c.collect(self.raw, END, self.fixture.collector(), NOW)
        path = self.raw / "snapshot.json"
        snapshot = json.loads(path.read_bytes())
        snapshot["tables"][SALE]["discovery"].pop()
        path.write_bytes(c.json_bytes(snapshot))
        with self.assertRaisesRegex(c.Invalid, "Incomplete raw page set"):
            b.build(self.raw, self.work / "release")
        self.assertFalse((self.work / "release").exists())


def test_cli_failure_never_logs_key_or_uses_file_when_env_defined(
    monkeypatch, capsys, caplog
):
    from kapa_runtime.credentials import loader

    args = [
        "stats",
        "rone-collect",
        "--end-week",
        "202053",
        "--raw-dir",
        "unused",
        "--key-file",
        "unused",
    ]
    monkeypatch.setenv("RONE_API_KEY", "")
    with patch.object(loader, "_read_file", side_effect=AssertionError) as read_file:
        assert cli.main(args) == 1
        assert json.loads(capsys.readouterr().out) == {"error_code": "empty"}
        read_file.assert_not_called()
    monkeypatch.setenv("RONE_API_KEY", KEY)
    with patch.object(
        c,
        "collect",
        side_effect=RuntimeError("provider echo " + KEY + quote(KEY, safe="")),
    ):
        assert cli.main(args) == 1
    streams = capsys.readouterr()
    assert json.loads(streams.out) == {"error_code": "stats_operation_failed"}
    assert not streams.err
    assert KEY not in caplog.text and quote(KEY, safe="") not in caplog.text


def test_cli_key_file_only_as_explicit_fallback(monkeypatch):
    from kapa_runtime.credentials import loader

    monkeypatch.delenv("RONE_API_KEY", raising=False)
    path = Path("synthetic-only")
    with (
        patch.object(loader, "_read_file", return_value=(KEY, None)) as read_file,
        patch.object(c, "collect", return_value=8) as collect,
    ):
        assert (
            cli.main(
                [
                    "stats",
                    "rone-collect",
                    "--end-week",
                    "202053",
                    "--raw-dir",
                    "unused",
                    "--key-file",
                    str(path),
                ]
            )
            == 0
        )
    read_file.assert_called_once_with(path)
    assert collect.call_args.args[2].key.reveal() == KEY
