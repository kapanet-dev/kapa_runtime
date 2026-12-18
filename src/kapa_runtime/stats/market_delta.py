# SPDX-License-Identifier: AGPL-3.0-only
"""Pinned, offline-from-operations market candidate. No publication or activation."""
import argparse
from collections import Counter
import csv
from hashlib import sha256
import inspect
import io
from pathlib import Path

from . import market as m
from .market import require

BASE = "5c3df314449f7f5edfedba4917cc62747f35c951"
OLD = "9b6d44d4b0ba0e9a83aea4e0f124f40baf8f3cb7"
TARGET = "cd931282fe2edd40e9e7eb374f5614f3d996a554"
DIGESTS = {
    "monthly_gu_sale.csv": "71053e8fb5bee53b6f5f53ef9bb3125ceb14b3feeac0535917f424a9aac490a0",
    "monthly_gu_rent.csv": "374742ef38c82afad62ec6c4e26632c1ae9991d99ea53387b4e9e036a4cc8bdb",
    "coverage.csv": "1dae3659504fc7070dfcb942a08672f088da995709ba5d51a4c4a036670823b0",
    "provenance.json": "9f691c9f34dfd5829c6fb61a43f172c9beedf750b5fac014dc88a777e4aa7016",
}


def check_rules():
    # Fail closed on edits to classification, money math or serialization.
    functions = (m.partition_stats, m.is_cancelled, m.quantile, m.render_decimal, m.write_csv)
    code = "".join(inspect.getsource(f) for f in functions)
    # A matching input digest cannot prove a prior schema or unit check.
    # Reuse requires the original selection and CSV contracts as well.
    selection = ''.join(inspect.getsource(f) for f in (m.key, m.load_selection, m.display_key, m.coverage_rows))
    layout = (m.ROW_COLS, m.SALE, m.RENT, m.COV_COLS, m.COVERAGE, sorted(m.DISTRICTS.items()))
    require(sha256((selection + repr(layout)).encode()).hexdigest() ==
            '3c90fda1c98faabf09c9e48469177d8b4db8564a6cddbbbb09ff0c426a8f5a56',
            'Unreviewed selection or format change; full baseline verification required')
    require(sha256(code.encode()).hexdigest() ==
            "0f4fa52214fd44a69542d6d3ac365b10270167dc25c4c141987d01a9fa2905d2"
            and str(m.KRW) == "10000" and str(m.SIX) == "0.000001", "Unreviewed aggregation rules; full baseline verification required")


def baseline(name):
    url = f"https://huggingface.co/datasets/kapanet-dev/kapa-market-stats/resolve/{BASE}/{name}"
    return m.download(url, expected_hash=DIGESTS[name])


def table(data, header):
    rows = csv.reader(io.StringIO(data.decode("utf-8"), newline=""), strict=True)
    require(tuple(next(rows, ())) == header, "Unexpected CSV header")
    for row in rows:
        require(len(row) == len(header), "Unexpected CSV width")
        yield tuple(row)


def validated_rows(old, cov, release):
    report = m.metadata(baseline("provenance.json"))
    require((report["source_revision"], report["source_release"]) == (OLD, release), "Wrong baseline")
    coverage = list(table(baseline("coverage.csv"), m.COV_COLS))
    require(coverage == list(m.coverage_rows(cov)), "Coverage mismatch")
    audits = {a["path"]: a for a in report["files"]}
    require(len(audits) == len(report["files"]), "Duplicate audit")
    result = {}
    for kind, header in (("sale", m.SALE), ("rent", m.RENT)):
        rows = table(baseline(f"monthly_gu_{kind}.csv"), header)
        for k, row in zip(sorted(k for k in old if k[2] == kind), rows, strict=True):
            require(row[:3] == m.display_key(*k[:2]), "Wrong CSV key")
            file, = old[k]["files"]
            audit = audits.pop(file["path"])
            require((audit["sha256"], audit.get("rows", 0)) == (file["sha256"], file["rows"]),
                    "Audit mismatch")
            counts = Counter({n: v for n, v in audit.items() if n not in ("path", "sha256")})
            pair = ((counts["rows"] - counts["cancelled"], counts["cancelled"]) if kind == "sale"
                    else (counts["jeonse"], counts["wolse"]))
            require(row[3:5] == tuple(map(str, pair)) and sum(pair) == file["rows"], "Classification mismatch")
            result[k] = (row[:3] + pair + row[5:], counts, [audit])
    require(not audits and result.keys() == old.keys(), "Incomplete baseline")
    return result


def plan(old, new):
    require(old.keys() <= new.keys(), "Removed partition")
    require(all(len(p["files"]) == 1 for p in new.values()), "Unexpected partition layout")
    changed = {k for k in new if k not in old or old[k]["files"] != new[k]["files"]}
    require((len(old), len(new), len(changed), sum(new[k]["rows"] for k in changed))
            == (832, 862, 60, 22307), "Unexpected delta budget")
    return changed


def build(output):
    check_rules()
    release, old, cov = m.load_selection(OLD)
    previous = validated_rows(old, cov, release)

    def prepare(selected):
        changed = plan(old, selected)

        def calculate(sha, k, partition, tmp, cache):
            if k in changed:
                return m.partition_stats(sha, k, partition, tmp, cache)
            return previous[k]

        return calculate

    return m._build(TARGET, output, 1, None, prepare=prepare)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", required=True, type=Path)
    print(build(parser.parse_args().output_dir)["output_csv_rows"])
