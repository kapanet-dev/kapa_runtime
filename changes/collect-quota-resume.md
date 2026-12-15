<!-- SPDX-License-Identifier: AGPL-3.0-only -->

`collect-batch` resume no longer reserves quota twice for an interrupted (pair, service). Each
reservation row now carries a `consumed_requests` counter committed before every provider request
(including retries). On resume a completed service reserves nothing, and the interrupted service
reuses its same-day unused reservation, topping up only what a full attempt still lacks; a resume
on a later day reserves only the remaining services. Rows written by earlier versions count as
fully consumed. The interrupted service still restarts at page 1: RTMS paging is not stable across
calls, so there is no cross-process page checkpoint.
