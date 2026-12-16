<!-- SPDX-License-Identifier: AGPL-3.0-only -->

- Public restore and layout S parent baselines try trusted manifests pinned to the exact repository and current head first, followed by manifests pinning the known repository alias to that same head. If neither verifies, the remaining candidates follow the existing history order with the same inventory and byte checks.
