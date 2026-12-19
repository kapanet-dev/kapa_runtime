# SPDX-License-Identifier: AGPL-3.0-only
"""Emit only the confirmed state head for supervised recovery."""

import json
import re
import sys


def main():
    try:
        receipt = json.load(sys.stdin)
    except ValueError:
        raise SystemExit("Invalid state push response") from None
    if not isinstance(receipt, dict) or receipt.get("state") != "saved":
        raise SystemExit("State save not confirmed")
    head = receipt.get("commit_sha")
    if not isinstance(head, str) or not re.fullmatch("[a-f0-9]{40}", head):
        raise SystemExit("Invalid saved state head")
    print(f"Saved state checkpoint: {head}")


if __name__ == "__main__":
    main()
