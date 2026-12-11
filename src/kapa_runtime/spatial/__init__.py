# SPDX-License-Identifier: AGPL-3.0-only
"""Local standard-land spatial normalization (disabled; no collector, writer or HF role).

`standard_land` holds the reviewed join, attribute, coverage and QA rules ported
from the P1 representative-point pilot. It uses only the standard library and
pyarrow. Geometry decoding and CRS transforms live in the separate local tool
`tools/build_standard_points.py`, which needs pinned geometry packages outside
the runtime lockfile. Nothing here is wired into the CLI, the state ledger,
snapshots, MCP or Hugging Face publication.
"""
