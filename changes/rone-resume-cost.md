<!-- SPDX-License-Identifier: AGPL-3.0-only -->

R-ONE resume preserves the existing journal format and skips page and journal writes when
refreshed metadata matches the bytes already on disk. Changed metadata still invalidates
dependent units in the same atomic checkpoint. Table collection avoids serializing completed
units to measure progress and reduces the cost of re-encoding verified page projections while
retaining the hash, exact-byte and semantic checks.
