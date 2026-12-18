# SPDX-License-Identifier: AGPL-3.0-only
import copy
import hashlib
import json

import pytest

from kapa_runtime.releases.manifest import (
    ManifestError,
    build_manifest,
    dump_manifest,
    dumps_manifest,
    load_manifest,
    loads_manifest,
    manifest_digest,
    same_historical_hf_repo_id,
    validate_manifest,
)


def candidate(state="draft"):
    return build_manifest(
        release_id="r1",
        parser_version="1",
        state=state,
        github_revisions={"owner/code": "a" * 40},
        hugging_face_revisions=[{"repo_id": "owner/data", "commit_sha": "b" * 40}],
        files=[
            {
                "path": "data.json",
                "sha256": hashlib.sha256(b"{}").hexdigest(),
                "rows": 0,
            }
        ],
    )


@pytest.mark.parametrize(
    "repo_name", ["kapa-market-data", "kapa-market-data-staging", "kapa-runtime-state"]
)
def test_historical_hf_namespace_alias_is_narrow(repo_name):
    assert same_historical_hf_repo_id(
        f"kapanet-dev/{repo_name}", f"kapanet-dev/{repo_name}"
    )
    assert not same_historical_hf_repo_id("pacappkor/other", f"kapanet-dev/{repo_name}")
    assert same_historical_hf_repo_id(
        f"pacappkor/{repo_name}", f"kapanet-dev/{repo_name}"
    )
    assert same_historical_hf_repo_id(
        f"kapanet-dev/{repo_name}", f"pacappkor/{repo_name}"
    )
    assert not same_historical_hf_repo_id(f"pacappkor/{repo_name}", "kapanet-dev/other")
    assert not same_historical_hf_repo_id(
        "other/" + repo_name, f"kapanet-dev/{repo_name}"
    )


@pytest.mark.parametrize(
    "name", ["", "a/b", "a b", "a\tb", " a", "a\n", ".", "..", "a\\b", "a:b", "a\0b"]
)
def test_historical_hf_alias_rejects_malformed_names(name):
    assert not same_historical_hf_repo_id(f"pacappkor/{name}", f"kapanet-dev/{name}")


def test_historical_hf_alias_preserves_exact_equality():
    assert same_historical_hf_repo_id(None, None)
    assert same_historical_hf_repo_id(42, 42)
    assert same_historical_hf_repo_id("malformed", "malformed")
    assert not same_historical_hf_repo_id(None, "kapanet-dev/example")


@pytest.mark.parametrize("organization", ["kapanet-dev", "kapanet", "pacappkor"])
def test_workspace_org_ids_round_trip_without_rewriting(organization):
    m = candidate("published")
    m["github_revisions"] = {
        f"{organization}/kapa_runtime": "a" * 40,
        f"{organization}/kapa_mcp": None,
    }
    m["hugging_face_revisions"][0]["repo_id"] = "pacappkor/kapa-market-data"
    text = (
        json.dumps(m, ensure_ascii=False, sort_keys=True, separators=(",", ":")) + "\n"
    )
    loaded = loads_manifest(text)
    assert dumps_manifest(loaded) == text
    assert manifest_digest(loaded) == hashlib.sha256(text.encode("utf-8")).hexdigest()


@pytest.mark.parametrize("sibling", ["kapa_exam", "kapa_edu_1", "kapa_edu_2"])
@pytest.mark.parametrize("organization", ["kapanet-dev", "kapanet", "pacappkor"])
def test_exam_and_legacy_exam_siblings_validate_in_manifests(organization, sibling):
    m = candidate("published")
    m["github_revisions"] = {
        f"{organization}/kapa_runtime": "a" * 40,
        f"{organization}/{sibling}": None,
    }
    text = (
        json.dumps(m, ensure_ascii=False, sort_keys=True, separators=(",", ":")) + "\n"
    )
    assert dumps_manifest(loads_manifest(text)) == text


def test_exam_sibling_noncanonical_name_rejected():
    m = candidate("published")
    m["github_revisions"] = {"kapanet-dev/KAPA_EXAM": None}
    with pytest.raises(ManifestError):
        validate_manifest(m)


@pytest.mark.parametrize(
    "first_org, second_org",
    [
        ("kapanet-dev", "kapanet"),
        ("kapanet-dev", "pacappkor"),
        ("kapanet", "pacappkor"),
    ],
)
@pytest.mark.parametrize(
    "name, sha",
    [
        ("kapa_knowledge", "b" * 40),
        ("kapa_mcp", None),
        ("kapa_skills", "a" * 40),
        ("kapa_runtime", "b" * 40),
    ],
)
def test_mixed_workspace_org_ids_rejected(first_org, second_org, name, sha):
    m = candidate("published")
    m["github_revisions"].update(
        {f"{first_org}/kapa_skills": "a" * 40, f"{second_org}/{name}": sha}
    )
    with pytest.raises(ManifestError, match="Mixed workspace GitHub organizations"):
        validate_manifest(m)


def test_unsupported_org_for_managed_name_rejected():
    m = candidate("published")
    m["github_revisions"]["other/kapa_skills"] = "b" * 40
    with pytest.raises(
        ManifestError, match="Unsupported workspace GitHub organization"
    ):
        validate_manifest(m)


@pytest.mark.parametrize(
    "repo, error",
    [
        ("pacappkor/KAPA_SKILLS", "Noncanonical workspace GitHub repository name"),
        ("kapanet/KAPA_SKILLS", "Noncanonical workspace GitHub repository name"),
        ("kapanet-dev/KAPA_SKILLS", "Noncanonical workspace GitHub repository name"),
        ("PACAPPKOR/kapa_skills", "Noncanonical workspace GitHub organization"),
        ("KAPANET/kapa_skills", "Noncanonical workspace GitHub organization"),
        ("KAPANET-DEV/kapa_skills", "Noncanonical workspace GitHub organization"),
        ("other/KAPA_SKILLS", "Unsupported workspace GitHub organization"),
    ],
)
def test_noncanonical_workspace_org_keys_rejected(repo, error):
    m = candidate("published")
    m["github_revisions"].update({"kapanet-dev/kapa_skills": "a" * 40, repo: "a" * 40})
    with pytest.raises(ManifestError, match=error):
        validate_manifest(m)


@pytest.mark.parametrize(
    "external, managed",
    [
        ("Other/External", "kapanet-dev/kapa_skills"),
        ("PACAPPKOR/external", "kapanet-dev/kapa_skills"),
        ("KAPANET-DEV/external", "kapanet/kapa_runtime"),
        ("PACAPPKOR/external", "pacappkor/kapa_runtime"),
    ],
)
def test_external_github_ids_preserve_case(external, managed):
    m = candidate("published")
    m["github_revisions"] = {external: "a" * 40, managed: "b" * 40}
    text = json.dumps(
        m, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    ) + chr(10)
    assert dumps_manifest(loads_manifest(text)) == text


def test_canonical_round_trip(tmp_path):
    m = candidate("published")
    path = tmp_path / "manifest.json"
    dump_manifest(m, path)
    assert load_manifest(path) == m
    assert dumps_manifest(m) == dumps_manifest(dict(reversed(list(m.items()))))
    assert m["quality"]["legal_verified"] is False


@pytest.mark.parametrize(
    "text", ['{"x": NaN}', '{"x": Infinity}', '{"x": -Infinity}', '{"x":1,"x":2}']
)
def test_strict_json(text):
    with pytest.raises(ManifestError):
        loads_manifest(text)


@pytest.mark.parametrize("revision", [None, "main", "a" * 7, "z" * 40])
@pytest.mark.parametrize("field", ["github", "hf"])
def test_published_revision_must_be_sha(revision, field):
    m = candidate("published")
    if field == "github":
        m["github_revisions"]["owner/code"] = revision
    else:
        m["hugging_face_revisions"][0]["commit_sha"] = revision
    with pytest.raises(ManifestError):
        validate_manifest(m)


@pytest.mark.parametrize(
    "change",
    [
        lambda m: m["quality"].update(legal_verified=True),
        lambda m: m.update(legal_verified=True),
        lambda m: m["files"][0].update(rows=True),
        lambda m: m["files"][0].update(path="../bad"),
        lambda m: m.update(created_at="2026-11-10T12:00:00"),
        lambda m: m["coverage"].update(value=float("nan")),
    ],
)
def test_invalid_contract(change):
    m = candidate()
    change(m)
    with pytest.raises(ManifestError):
        validate_manifest(m)


def test_build_sorts_and_validate_rejects_unsorted():
    m = candidate()
    extra = copy.deepcopy(m["files"][0])
    extra["path"] = "a.json"
    m["files"].append(extra)
    with pytest.raises(ManifestError):
        validate_manifest(m)
    built = build_manifest(release_id="r", parser_version="1", files=m["files"])
    assert [f["path"] for f in built["files"]] == ["a.json", "data.json"]
    # Duplicate keys nested inside a valid manifest are still rejected.
    text = json.dumps(built).replace(
        '"passed": false', '"passed": false, "passed": true'
    )
    with pytest.raises(ManifestError):
        loads_manifest(text)
