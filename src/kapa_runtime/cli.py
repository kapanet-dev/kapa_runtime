# SPDX-License-Identifier: AGPL-3.0-only
"""Administrative commands with a single value-free JSON result envelope."""

from __future__ import annotations

import argparse
from contextlib import redirect_stdout
import json
import logging
import os
import sys
from pathlib import Path

from .config import ConfigurationError, RuntimeSettings
from .credentials import diagnose, load_secret, redact
from .credentials.loader import ENV_NAMES
from . import pipeline
from .releases.hf import PublishError


def _quiet_hub() -> None:
    # Process-local only: never alter the user's global environment or config.
    os.environ["HF_HUB_DISABLE_PROGRESS_BARS"] = "1"
    os.environ["HF_HUB_DISABLE_SYMLINKS_WARNING"] = "1"
    from huggingface_hub import constants
    from huggingface_hub.utils import disable_progress_bars
    from importlib import import_module

    constants.HF_HUB_DISABLE_SYMLINKS_WARNING = True
    constants.HF_HUB_DISABLE_PROGRESS_BARS = True
    # The utility captures this constant at import time; override a preexisting
    # HF_HUB_DISABLE_PROGRESS_BARS=0 for this CLI process as well.
    import_module("huggingface_hub.utils.tqdm").HF_HUB_DISABLE_PROGRESS_BARS = True
    disable_progress_bars()
    # Hub loggers may have inherited a caller's stdout handler. Own this
    # library's CLI handler instead of changing global logging configuration.
    logger = logging.getLogger("huggingface_hub")
    logger.handlers = [logging.StreamHandler(sys.stderr)]
    logger.propagate = False
    for name, child in logging.root.manager.loggerDict.items():
        if name.startswith("huggingface_hub.") and isinstance(child, logging.Logger):
            child.handlers = []
            child.propagate = True


def _comparison_command(args) -> int:
    from .comparables import ComparisonError, load_json, render_comparison

    try:
        table = render_comparison(
            load_json(args["transactions"], "조회 결과"),
            load_json(args["decisions"], "판단 파일"),
            output_format=args["format"],
            detail=args["detail"],
        )
    except ComparisonError as exc:
        print(f"비교표 입력 오류 — {exc}", file=sys.stderr)
        return 2
    try:
        if args["output"] is None:
            reconfigure = getattr(sys.stdout, "reconfigure", None)
            if reconfigure is not None:
                reconfigure(newline="")
            sys.stdout.write(table)
        else:
            encoding = "utf-8-sig" if args["format"] == "csv" else "utf-8"
            # Never overwrite an existing table or a source/decisions file.
            with args["output"].open("x", encoding=encoding, newline="") as stream:
                stream.write(table)
    except FileExistsError:
        print(
            "비교표 출력 오류 — 파일이 이미 있습니다. 다른 이름을 사용하세요.",
            file=sys.stderr,
        )
        return 1
    except OSError:
        print(
            "비교표 출력 오류 — 출력 파일이나 스트림에 쓸 수 없습니다.", file=sys.stderr
        )
        return 1
    return 0


def _time_adjustment_command(args) -> int:
    from .comparables import ComparisonError, load_json
    from .time_adjustment import render_time_adjustment

    try:
        result = render_time_adjustment(
            load_json(args["input"], "시점수정 입력"), output_format=args["format"]
        )
    except ComparisonError as exc:
        print(f"시점수정 입력 오류 — {exc}", file=sys.stderr)
        return 2
    try:
        if args["output"] is None:
            reconfigure = getattr(sys.stdout, "reconfigure", None)
            if reconfigure is not None:
                reconfigure(newline="")
            sys.stdout.write(result.table)
        else:
            encoding = "utf-8-sig" if args["format"] == "csv" else "utf-8"
            with args["output"].open("x", encoding=encoding, newline="") as stream:
                stream.write(result.table)
    except FileExistsError:
        print(
            "시점수정 출력 오류 — 파일이 이미 있습니다. 다른 이름을 사용하세요.",
            file=sys.stderr,
        )
        return 1
    except OSError:
        print(
            "시점수정 출력 오류 — 출력 파일이나 스트림에 쓸 수 없습니다.",
            file=sys.stderr,
        )
        return 1
    return 3 if result.has_holds else 0


def _positive_limit(value):
    limit = int(value)
    if limit <= 0:
        raise argparse.ArgumentTypeError("expected a positive integer")
    return limit


def _budget_seconds(value):
    seconds = _positive_limit(value)
    if seconds > sys.float_info.max:
        raise argparse.ArgumentTypeError("collection budget exceeds timer range")
    return seconds


def main(argv=None) -> int:
    # Real console/redirection streams must not inherit a Windows legacy code
    # page. StringIO/test capture streams already carry Unicode and may lack it.
    reconfigure = getattr(sys.stdout, "reconfigure", None)
    if reconfigure is not None:
        reconfigure(encoding="utf-8")
    parser = argparse.ArgumentParser(prog="kapa-runtime")
    commands = parser.add_subparsers(dest="command", required=True)
    from .stats import cli as stats_cli

    stats_cli.add_commands(commands)
    comparison = commands.add_parser(
        "compare-transactions", help="서울 아파트 거래사례 비교표 작성"
    )
    comparison.add_argument(
        "--transactions", type=Path, required=True, help="search_transactions 응답 JSON"
    )
    comparison.add_argument(
        "--decisions", type=Path, required=True, help="사용자 판단 JSON"
    )
    comparison.add_argument(
        "--format", choices=("markdown", "csv"), default="markdown", help="출력 형식"
    )
    comparison.add_argument(
        "--detail",
        choices=("compact", "full"),
        default="compact",
        help="Markdown 표 상세 수준 (CSV는 항상 전체 열 출력)",
    )
    comparison.add_argument(
        "--output", type=Path, help="새 출력 파일 경로 (생략하면 표준 출력)"
    )
    adjustment = commands.add_parser("time-adjustment", help="시점수정 계산표 작성")
    adjustment.add_argument(
        "--input", type=Path, required=True, help="사건·선택 지수·사례 JSON"
    )
    adjustment.add_argument(
        "--format", choices=("markdown", "csv"), default="markdown", help="출력 형식"
    )
    adjustment.add_argument(
        "--output", type=Path, help="새 출력 파일 경로 (생략하면 표준 출력)"
    )
    for name in (
        "diagnose",
        "collect",
        "build",
        "publish",
        "activate",
        "rollback",
        "query",
        "attest-legacy",
        "plan",
        "collect-batch",
        "publish-batch",
        "bootstrap-cumulative",
        "state",
        "daily-run",
        "clear-stop",
        "migrate-layout-s",
        "retire-layout-s-migration",
        "resume-layout-s-review",
        "withdraw-layout-s",
        "audit-remote",
    ):
        command = commands.add_parser(name)
        command.add_argument("--config", type=Path)
        if name in (
            "migrate-layout-s",
            "retire-layout-s-migration",
            "resume-layout-s-review",
            "withdraw-layout-s",
        ):
            command.add_argument("--release-id", required=True)
            mode = command.add_mutually_exclusive_group()
            mode.add_argument("--apply", action="store_true")
            mode.add_argument("--dry-run", action="store_true", default=True)
        if name == "audit-remote":
            command.add_argument("--repo", required=True)
            command.add_argument("--revision", required=True)
            command.add_argument("--release-id")
            command.add_argument("--restart", action="store_true")
        if name == "state":
            command.add_argument(
                "state_action", choices=("pull", "push", "gc", "verify")
            )
            command.add_argument("--initial", action="store_true")
            command.add_argument(
                "--expected-head", help="Require this exact remote commit on state pull"
            )
            command.add_argument("--repack", action="store_true")
        if name == "daily-run":
            command.add_argument(
                "--checkpoint-publication",
                action="store_true",
                default=argparse.SUPPRESS,
                help="Checkpoint layout S publication intent to private state before commits",
            )
            for option in ("--budget-seconds", "--pair-cap"):
                command.add_argument(
                    option,
                    type=_budget_seconds
                    if option == "--budget-seconds"
                    else _positive_limit,
                    default=argparse.SUPPRESS,
                    help="Positive collection limit checked before starting a pair",
                )
            command.add_argument("--fixture-revision")
        if name in (
            "build",
            "publish",
            "activate",
            "attest-legacy",
            "bootstrap-cumulative",
        ):
            command.add_argument("--release-id", required=True)
        if name == "collect":
            command.add_argument("--service", required=True, choices=pipeline.SERVICES)
            command.add_argument("--lawd-code", required=True)
            command.add_argument("--deal-ymd", required=True)
            command.add_argument("--release-id", required=True)
        if name in ("collect-batch", "publish-batch"):
            command.add_argument("--job-id", required=True)
            command.add_argument("--dry-run", action="store_true")
        if name in ("daily-run", "publish-batch"):
            command.add_argument(
                "--persist-v2-downloads",
                default=argparse.SUPPRESS,
                action="store_true",
                help="Persist verified download receipts for v2 retries (ignored in dry runs and Layout S).",
            )
        if name in ("activate", "rollback"):
            command.add_argument("--cumulative", action="store_true")
        if name == "bootstrap-cumulative":
            command.add_argument("--import-release", action="append", default=[])
            command.add_argument("--dry-run", action="store_true")
        if name == "publish":
            command.add_argument("--dry-run", action="store_true")
        if name == "query":
            command.add_argument("--release-id")
            command.add_argument("--lawd-code", required=True)
            command.add_argument("--limit", type=int, default=100)
            command.add_argument("--cursor")
            for field in (
                "asset_type",
                "transaction_type",
                "contract_date_from",
                "contract_date_to",
                "area_m2_min",
                "area_m2_max",
                "building_name_contains",
            ):
                command.add_argument("--" + field.replace("_", "-"))
            for field in ("price_krw_min", "price_krw_max"):
                command.add_argument("--" + field.replace("_", "-"), type=int)
            command.add_argument("--include-cancelled", action="store_true")
    args = vars(parser.parse_args(argv))
    name = args.pop("command")
    if name == "stats":
        return stats_cli.run(**args)
    if name == "time-adjustment":
        reconfigure_error = getattr(sys.stderr, "reconfigure", None)
        if reconfigure_error is not None:
            reconfigure_error(encoding="utf-8")
        return _time_adjustment_command(args)
    if name == "compare-transactions":
        reconfigure_error = getattr(sys.stderr, "reconfigure", None)
        if reconfigure_error is not None:
            reconfigure_error(encoding="utf-8")
        return _comparison_command(args)
    _quiet_hub()
    config = args.pop("config")
    try:
        settings = RuntimeSettings.load(config)
        if name == "diagnose":
            diagnostics = [
                diagnose(alias, settings)
                for alias in pipeline._secret_aliases(settings, hf=True)
            ]
            output = {"credentials": diagnostics}
            code = 0 if all(d["status"] == "ok" for d in diagnostics) else 1
        else:
            if name == "state":
                from . import state_bundle

                action = args.pop("state_action")
                expected = args.pop("expected_head")
                if expected is not None and action != "pull":
                    raise pipeline.PipelineError("expected_head_only_on_pull")
                initial = args.pop("initial")
                repack = args.pop("repack")
                if action != "push" and initial:
                    raise pipeline.PipelineError("initial_only_on_push")
                if action != "push" and repack:
                    raise pipeline.PipelineError("repack_only_on_push")
                with redirect_stdout(sys.stderr):
                    output = (
                        state_bundle.push(settings, initial=initial, repack=repack)
                        if action == "push"
                        else state_bundle.pull(settings, expected_head=expected)
                        if expected is not None
                        else getattr(state_bundle, action)(settings)
                    )
            elif name in ("daily-run", "clear-stop"):
                from . import daily

                with redirect_stdout(sys.stderr):
                    output = getattr(daily, name.replace("-", "_"))(settings, **args)
            elif name in ("plan", "collect-batch"):
                from . import accumulation

                output = getattr(accumulation, name.replace("-", "_"))(settings, **args)
            elif name == "publish-batch":
                from .releases.batch import publish_batch

                with redirect_stdout(sys.stderr):
                    output = publish_batch(settings, **args)
            elif name == "resume-layout-s-review":
                from .releases.s_recovery import resume_layout_s_review

                with redirect_stdout(sys.stderr):
                    output = resume_layout_s_review(settings, **args)
            elif name == "audit-remote":
                from .releases.audit import audit_remote

                with redirect_stdout(sys.stderr):
                    output = audit_remote(settings, **args)
            elif name == "retire-layout-s-migration":
                from .releases.retire_s import retire_layout_s_migration

                with redirect_stdout(sys.stderr):
                    output = retire_layout_s_migration(settings, **args)
            elif name == "withdraw-layout-s":
                from .releases.withdraw_s import withdraw_layout_s

                with redirect_stdout(sys.stderr):
                    output = withdraw_layout_s(settings, **args)
            elif name == "migrate-layout-s":
                from .releases.migrate_s import migrate_layout_s

                with redirect_stdout(sys.stderr):
                    output = migrate_layout_s(settings, **args)
            elif name == "bootstrap-cumulative":
                from .releases.bootstrap import bootstrap_cumulative

                with redirect_stdout(sys.stderr):
                    output = bootstrap_cumulative(settings, **args)
            elif name == "query":
                controls = {k: args.pop(k) for k in ("release_id", "limit", "cursor")}
                with redirect_stdout(sys.stderr):
                    output = pipeline.query(
                        settings,
                        filters={k: v for k, v in args.items() if v is not None},
                        **controls,
                    )
            else:
                with redirect_stdout(sys.stderr):
                    output = getattr(pipeline, name.replace("-", "_"))(settings, **args)
            if name in ("daily-run", "clear-stop"):
                code = output.get("exit_code", 0)
            elif name == "collect-batch":
                state = output.get("state")
                if state == "paused":
                    code = 3
                elif state in ("validated", "empty") or (
                    args.get("dry_run") and state == "planned"
                ):
                    code = 0
                else:
                    code = 1
            else:
                code = (
                    1
                    if output.get("state")
                    in ("failed", "partial", "quarantined", "blocked")
                    else 0
                )
    except ConfigurationError:
        output, code = {"status": "error", "error_code": "configuration_error"}, 2
    except pipeline.PipelineError as exc:
        output, code = {"status": "error", "error_code": exc.error_code}, 1
        if isinstance(exc, pipeline.AmbiguousRestoreReceipt):
            output["reason"] = "public_restore_receipt_ambiguous"
        if hasattr(exc, "blockers"):
            output["blockers"] = exc.blockers
    except PublishError as exc:
        output, code = (
            {"status": "error", "error_code": "publish_error", "reason": exc.reason},
            1,
        )
    except Exception:
        # Never serialize arbitrary exception text, requests, API bodies or paths.
        output, code = {"status": "error", "error_code": "operation_failed"}, 1
    encoded = json.dumps(output, ensure_ascii=False, default=str)
    if name in ("diagnose", "plan", "collect-batch") and "settings" in locals():
        secrets = []
        for alias in ENV_NAMES:
            try:
                if diagnose(alias, settings)["status"] == "ok":
                    secrets.append(load_secret(alias, settings))
            except Exception:
                # An unavailable optional alias cannot block the command.
                continue
        try:
            encoded = redact(encoded, secrets)
        except Exception:
            # Preserve the command exit code without emitting unchecked data.
            encoded = json.dumps({"status": "redacted"})
    elif "settings" in locals():
        try:
            secrets = []
            for alias in ENV_NAMES:
                if diagnose(alias, settings)["status"] == "ok":
                    secrets.append(load_secret(alias, settings))
            encoded = redact(encoded, secrets)
        except Exception:
            encoded, code = (
                json.dumps(
                    {"status": "error", "error_code": "credential_check_failed"}
                ),
                1,
            )
    print(encoded)
    return code


if __name__ == "__main__":
    raise SystemExit(main())
