# SPDX-License-Identifier: AGPL-3.0-only
"""Optional local / mandatory collector authentication for continuation indexes."""

import hashlib
import hmac
import os
import re

from .releases.manifest import historical_hf_repo_alias

ENV = "KAPA_STATE_AUTH_KEY"
_TRAILER = re.compile(rb',"state_hmac":"([0-9a-f]{64})"\}\Z')


def key(error, *, required=False):
    value = os.environ.get(ENV)
    if value is None:
        if required:
            raise error("state_auth_key_required")
        return None  # Offline legacy transfer mode; never enabled in Actions.
    if not re.fullmatch("[0-9a-f]{64}", value):
        raise error("state_auth_key_invalid")
    return bytes.fromhex(value)


def _mac(payload, secret, repo):
    return (
        hmac.new(
            secret,
            b"kapa-state-index/v1\0" + repo.encode() + b"\0" + payload,
            hashlib.sha256,
        )
        .hexdigest()
        .encode()
    )


def sign(payload, secret, repo):
    if secret is None:
        return payload
    return payload[:-1] + b',"state_hmac":"' + _mac(payload, secret, repo) + b'"}'


def verify(payload, secret, repo, error):
    match = _TRAILER.search(payload)
    if secret is not None and match is not None:
        body = payload[: match.start()] + b"}"
        if hmac.compare_digest(match[1], _mac(body, secret, repo)):
            return body
    if secret is None and match is None:
        return payload
    raise error("state_index_authentication_failed")


def legacy_signing_repo(repo):
    """Authorize only pacappkor -> kapanet-dev, for a valid same-name repo."""
    return (
        historical_hf_repo_alias(repo)
        if isinstance(repo, str) and repo.startswith("kapanet-dev/")
        else None
    )


def verify_migrating(payload, secret, repo, error):
    """Return authenticated bytes and whether this index needs re-signing."""
    legacy = legacy_signing_repo(repo)
    if legacy is not None and secret is None:
        raise error("state_auth_key_required")
    try:
        return verify(payload, secret, repo, error), False
    except error:
        if legacy is None:
            raise
    return verify(payload, secret, legacy, error), True
