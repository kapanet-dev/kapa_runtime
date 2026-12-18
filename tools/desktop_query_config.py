# SPDX-License-Identifier: AGPL-3.0-only
"""Register only the documented local demo server; close Desktop before use."""

import argparse
import json
import os
from pathlib import Path
from tempfile import NamedTemporaryFile


def update(action, path, server, config):
    name = "kapa-data-demo"
    entry = {
        "command": str(server.resolve()),
        "args": [],
        "env": {"KAPA_RUNTIME_CONFIG": str(config.resolve())},
    }
    if action == "add" and not (server.is_file() and config.is_file()):
        raise ValueError("Install the server and create the query config first.")
    data = json.loads(path.read_text(encoding="utf-8-sig")) if path.exists() else {}
    servers = data.setdefault("mcpServers", {})
    if name in servers and servers[name] != entry:
        raise ValueError("Name already in use; configuration not changed.")
    if (name in servers) == (action == "add"):
        return
    if action == "add":
        servers[name] = entry
    else:
        del servers[name]
    path.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=path.parent, delete=False) as temp:
        temp.write(
            (json.dumps(data, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
        )
    try:
        os.replace(temp.name, path)
    finally:
        Path(temp.name).unlink(missing_ok=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["add", "remove"])
    for key in ("path", "server", "config"):
        parser.add_argument(key, type=Path)
    options = parser.parse_args()
    update(**vars(options))
    print("OK: kapa-data-demo", options.action)
