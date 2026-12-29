# SPDX-License-Identifier: AGPL-3.0-only
"""Opt-in local market builds. Use a private, trusted cache outside the output.

Only reviewed strict readers may populate or consume entries. Checksums detect
corruption, not malicious writers. Never import published summaries as evidence.
"""

import argparse
from collections import Counter
from hashlib import sha256
import inspect
import json
from pathlib import Path
import sys
import warnings

import pyarrow

from . import common, market as m
from ..storage import parquet


def _digest(obj):
    return sha256(inspect.getsource(obj).encode()).hexdigest()


def _strict_reader():
    # Reviewed at a95e965, AST matched aad66c0 after Ruff formatting. Unknown readers still run in full without reuse.
    return (
        _digest(m.load_selection)
        == "0361bbe2069b3517f4206325badba66766673749c9ec441e3c7d7a6ff5ffe9f7"
        and _digest(m.partition_stats)
        == "b4ac506c5484279fba656bdb592351efe7ca1fd2ad692bd7f1145d17b9c3187d"
    )


def _encode(value):
    return json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        allow_nan=False,
        separators=(",", ":"),
    ).encode()


def _rules():
    schema = parquet.SCHEMAS["kapa-runtime-data/2"]
    return sha256(
        _encode(
            [
                "local-market-v1",
                _digest(m),
                _digest(common),
                _digest(parquet),
                _digest(sys.modules[__name__]),
                pyarrow.__version__,
                tuple(sys.version_info),
                schema.serialize().to_pybytes().hex(),
                m.ROW_COLS,
                m.SALE,
                m.RENT,
                m.COV_COLS,
                m.COVERAGE,
                m.district_names(),
                str(m.KRW),
                str(m.SIX),
                *map(
                    _digest, (m.is_cancelled, m.quantile, m.render_decimal, m.write_csv)
                ),
            ]
        )
    ).hexdigest()


def _read(path, identity):
    try:
        with path.open("rb") as stream:
            raw = stream.read(4 * 1024 * 1024 + 1)
        if len(raw) > 4 * 1024 * 1024:
            return None
        entry = m.metadata(raw)
        payload = entry["payload"]
        if (
            payload["identity"] != identity
            or entry["checksum"] != sha256(_encode(payload)).hexdigest()
        ):
            return None
        row, counts, audit = payload["result"]
        return tuple(row), Counter(counts), audit
    except (OSError, ValueError, KeyError, TypeError, RecursionError, OverflowError):
        return None


def _calculator(directory, rules):
    def calculate(sha, key, partition, tmp, cache):
        # Omit the release SHA so unchanged selections survive a new revision.
        identity = sha256(_encode([rules, key, partition])).hexdigest()
        path = common.checked_path(directory / (identity + ".json"))
        hit = _read(path, identity)
        if hit is not None:
            return hit
        result = m.partition_stats(sha, key, partition, tmp, cache)
        payload = {"identity": identity, "result": result}
        common.atomic_write(
            path,
            _encode(
                {"payload": payload, "checksum": sha256(_encode(payload)).hexdigest()}
            ),
        )
        return result

    return calculate


def build(revision, output, cache_dir, *, workers=1, card_data_revision=None):
    """Always select the current manifest. No cache is passed to market.verify."""
    output, directory = map(common.checked_path, (Path(output), Path(cache_dir)))
    m.require(
        not output.is_relative_to(directory) and not directory.is_relative_to(output),
        "Cache and output must be separate",
    )

    def prepare(selected):
        if not _strict_reader():
            warnings.warn(
                "Unrecognized market reader; full calculation without summary cache",
                stacklevel=2,
            )
            return m.partition_stats
        directory.mkdir(parents=True, exist_ok=True)
        return _calculator(directory, _rules())

    return m._build(revision, output, workers, card_data_revision, prepare=prepare)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--revision", required=True)
    parser.add_argument("--output-dir", required=True, type=Path)
    parser.add_argument("--cache-dir", required=True, type=Path)
    parser.add_argument("--workers", type=int, choices=range(1, 9), default=1)
    parser.add_argument("--card-data-revision")
    args = parser.parse_args()
    print(
        build(
            args.revision,
            args.output_dir,
            args.cache_dir,
            workers=args.workers,
            card_data_revision=args.card_data_revision,
        )["output_csv_rows"]
    )
