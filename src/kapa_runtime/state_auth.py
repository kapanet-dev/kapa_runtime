# SPDX-License-Identifier: AGPL-3.0-only
"""Optional local / mandatory collector authentication for continuation indexes."""
import hashlib
import hmac
import os
import re

ENV = 'KAPA_STATE_AUTH_KEY'
_TRAILER = re.compile(rb',"state_hmac":"([0-9a-f]{64})"\}\Z')


def key(error):
    value = os.environ.get(ENV)
    if value is None:
        return None  # Offline legacy transfer mode; never enabled in Actions.
    if not re.fullmatch('[0-9a-f]{64}', value):
        raise error('state_auth_key_invalid')
    return bytes.fromhex(value)


def _mac(payload, secret, repo):
    return hmac.new(secret, b'kapa-state-index/v1\0' + repo.encode() + b'\0' + payload,
                    hashlib.sha256).hexdigest().encode()


def sign(payload, secret, repo):
    if secret is None:
        return payload
    return payload[:-1] + b',"state_hmac":"' + _mac(payload, secret, repo) + b'"}'


def verify(payload, secret, repo, error, *, historical_repos=()):
    match = _TRAILER.search(payload)
    if secret is not None and match is not None:
        body = payload[:match.start()] + b'}'
        if any(isinstance(candidate, str)
               and hmac.compare_digest(match[1], _mac(body, secret, candidate))
               for candidate in (repo, *historical_repos)):
            return body
    if secret is None and match is None:
        return payload
    raise error('state_index_authentication_failed')
