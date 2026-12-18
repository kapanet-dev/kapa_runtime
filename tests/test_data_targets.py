# SPDX-License-Identifier: AGPL-3.0-only
"""Frozen data-target list and RTMS specifications are documentation; only two services are enabled."""

from collections import Counter
import hashlib
import json
from pathlib import Path

from kapa_runtime.registry import ServiceRegistry

ROOT = Path(__file__).resolve().parents[1]
DOCS = ROOT / "docs/data-targets"
TARGETS_SHA256 = "b71fd9e667b8c02ac7b907ddcdde928694075095ab38a7ecb87a542aa7106a78"
INDEX_SHA256 = "36935d88216c3fe0dfcb6e338683de323ecafe91de59f2a3a938e1cdd8659505"
ENABLED_SPECS = {"molit-apartment-sale": "15126469", "molit-apartment-rent": "15126474"}


def sha256(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def test_frozen_targets_release_is_byte_identical_and_complete():
    path = DOCS / "targets-0.1.0.json"
    assert sha256(path) == TARGETS_SHA256
    targets = json.loads(path.read_bytes())["targets"]
    assert len(targets) == 286
    assert Counter(t["category"] for t in targets) == {
        "A": 13,
        "B": 217,
        "C": 15,
        "D": 21,
        "E": 7,
        "F": 7,
        "G": 6,
    }
    assert Counter(t["status"] for t in targets) == {
        "covered": 20,
        "partial": 2,
        "new": 258,
        "excluded": 6,
    }
    assert len({t["identifier"] for t in targets}) == 286
    assert all(t["sources"] and t["terms_attribution"] for t in targets)


def test_specs_match_index_digests_and_official_sources():
    assert sha256(DOCS / "specs/index.json") == INDEX_SHA256
    index = json.loads((DOCS / "specs/index.json").read_bytes())
    files = sorted(p.name for p in (DOCS / "specs").glob("*.swagger.json"))
    assert files == sorted(f"{key}.swagger.json" for key in index)
    for key, entry in index.items():
        spec = json.loads((DOCS / f"specs/{key}.swagger.json").read_bytes())
        assert sha256(DOCS / f"specs/{key}.swagger.json") == entry["sha256"]
        assert entry["source"] == f"https://www.data.go.kr/data/{key}/openapi.do"
        assert spec["host"] == entry["host"] and spec["swagger"] == "2.0"


def test_enabled_services_match_their_frozen_specs_and_others_stay_disabled():
    index = json.loads((DOCS / "specs/index.json").read_bytes())
    registry = ServiceRegistry.load()
    for service_id, spec_id in ENABLED_SPECS.items():
        spec = registry.get(service_id)
        assert spec.operation_verified
        assert spec.host + spec.path == index[spec_id]["host"] + index[spec_id]["path"]
    for spec in registry.services.values():
        if spec.service_id not in ENABLED_SPECS:
            assert (
                not spec.operation_verified and spec.host is None and spec.path is None
            ), spec.service_id
