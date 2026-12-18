# SPDX-License-Identifier: AGPL-3.0-only
"""CLI boundary: no automatic configuration discovery, publication, or scheduling."""

from datetime import datetime, timezone
import json
from pathlib import Path

from kapa_runtime.config import RuntimeSettings
from kapa_runtime.credentials import CredentialError, load_secret

from .common import UnsupportedReleaseSchema, full_sha


def add_commands(commands):
    stats = commands.add_parser(
        "stats", help="공개 통계 후보 생성·검증 (게시하지 않음)"
    )
    sub = stats.add_subparsers(dest="action", required=True)
    for dataset in ("market", "rone"):
        for step in ("build", "verify"):
            p = sub.add_parser(f"{dataset}-{step}")
            p.add_argument("--output-dir", type=Path, required=True)
            p.add_argument(
                "--card-data-revision", type=full_sha, help="첫 데이터 커밋의 전체 SHA"
            )
            if dataset == "market":
                p.add_argument(
                    "--revision",
                    type=full_sha,
                    required=True,
                    help="활성화가 확인된 원본 전체 SHA",
                )
                p.add_argument("--workers", type=int, choices=range(1, 9), default=1)
                p.add_argument(
                    "--config",
                    type=Path,
                    help="명시한 런타임 설정의 <data_root>/cache에 검증된 원본 Parquet를 보관·재사용",
                )
            else:
                p.add_argument("--raw-dir", type=Path, required=True)
                p.add_argument(
                    "--land-raw-dir",
                    type=Path,
                    help="월간 지가변동률 3종 비공개 스냅샷 (함께 게시할 때)",
                )
                p.add_argument(
                    "--tables-raw-dir",
                    type=Path,
                    help="가격지수·동향·거래량 표(동결 목록 B/D) 비공개 스냅샷 (함께 게시할 때)",
                )
                if step == "verify":
                    p.add_argument(
                        "--previous-raw-dir", type=Path, help="직전 52주 스냅샷과 대조"
                    )
                    p.add_argument(
                        "--previous-land-raw-dir",
                        type=Path,
                        help="직전 지가변동률 스냅샷과 대조",
                    )
                    p.add_argument(
                        "--previous-tables-raw-dir",
                        type=Path,
                        help="직전 가격지수·동향·거래량 스냅샷과 대조",
                    )
    p = sub.add_parser("rone-collect")
    p.add_argument(
        "--end-week", required=True, help="두 표 모두 공표 완료된 ISO YYYYWW"
    )
    p.add_argument("--max-calls", type=int, default=20, choices=range(8, 21))
    p.add_argument(
        "--key-file", type=Path, help="RONE_API_KEY 미설정 시에만 사용할 로컬 파일"
    )
    p.add_argument(
        "--raw-dir",
        type=Path,
        help="새 비공개 디렉터리 (수집 시 필수, 중단 후 같은 값으로 재실행하면 이어서 수집)",
    )
    p.add_argument("--dry-run", action="store_true")
    p = sub.add_parser("rone-tables-collect")
    p.add_argument(
        "--max-calls",
        type=int,
        default=1000,
        choices=range(1, 10001),
        metavar="1..10000",
        help="이번 실행의 호출 상한; 부족하면 완료하지 않고 멈추며 같은 명령으로 이어서 수집",
    )
    p.add_argument(
        "--unit-rows",
        type=int,
        default=5000,
        choices=range(1, 20001),
        metavar="1..20000",
        help="요청 단위 하나의 동결 목록 기준 최대 행 수(기간 묶음 크기); 재개 범위의 일부",
    )
    p.add_argument(
        "--key-file", type=Path, help="RONE_API_KEY 미설정 시에만 사용할 로컬 파일"
    )
    p.add_argument(
        "--raw-dir",
        type=Path,
        help="새 비공개 디렉터리 (수집 시 필수, 같은 값으로 재실행하면 이어서 수집)",
    )
    p.add_argument("--dry-run", action="store_true")
    p = sub.add_parser("rone-land-collect")
    p.add_argument(
        "--end-month",
        required=True,
        help="세 표 모두 공표 완료된 YYYYMM (시작은 동결 목록의 200501)",
    )
    p.add_argument(
        "--max-calls",
        type=int,
        default=500,
        choices=range(1, 5001),
        metavar="1..5000",
        help="이번 실행의 호출 상한; 부족하면 완료하지 않고 멈추며 같은 명령으로 이어서 수집",
    )
    p.add_argument(
        "--key-file", type=Path, help="RONE_API_KEY 미설정 시에만 사용할 로컬 파일"
    )
    p.add_argument(
        "--raw-dir",
        type=Path,
        help="새 비공개 디렉터리 (수집 시 필수, 같은 값으로 재실행하면 이어서 수집)",
    )
    p.add_argument("--dry-run", action="store_true")


def run(action, **args):
    from . import market, rone, rone_collect, rone_land

    try:
        if action == "rone-tables-collect":
            from . import rone_tables

            cap, unit_rows = args["max_calls"], args["unit_rows"]
            now = datetime.now(timezone.utc)
            rone_tables.validate_windows(now)
            rone_collect.validate_cap(
                cap, (rone_tables.MIN_CALLS, rone_tables.MAX_CALLS)
            )
            if args["dry_run"]:
                result = {"plan": rone_tables.plan(unit_rows)}
            else:
                raw = args["raw_dir"]
                if raw is None:
                    raise ValueError("raw_dir_required")
                files = (
                    {"rone": args["key_file"]} if args["key_file"] is not None else {}
                )
                settings = RuntimeSettings(
                    workspace=raw.parent, data_root=raw.parent, credential_files=files
                )
                secret = load_secret("rone", settings)
                client = rone_collect.Collector(
                    secret,
                    cap,
                    cap_bounds=(rone_tables.MIN_CALLS, rone_tables.MAX_CALLS),
                )
                result = rone_tables.collect(raw, client, now, unit_rows=unit_rows)
        elif action == "rone-land-collect":
            end, cap = args["end_month"], args["max_calls"]
            now = datetime.now(timezone.utc)
            rone_land.validate_end_month(end, now)
            rone_collect.validate_cap(cap, (rone_land.MIN_CALLS, rone_land.MAX_CALLS))
            if args["dry_run"]:
                result = {"plan": rone_land.plan(end)}
            else:
                raw = args["raw_dir"]
                if raw is None:
                    raise ValueError("raw_dir_required")
                files = (
                    {"rone": args["key_file"]} if args["key_file"] is not None else {}
                )
                settings = RuntimeSettings(
                    workspace=raw.parent, data_root=raw.parent, credential_files=files
                )
                secret = load_secret("rone", settings)
                client = rone_collect.Collector(
                    secret, cap, cap_bounds=(rone_land.MIN_CALLS, rone_land.MAX_CALLS)
                )
                result = rone_land.collect(raw, end, client, now)
        elif action == "rone-collect":
            end, cap = args["end_week"], args["max_calls"]
            now = datetime.now(timezone.utc)
            rone_collect.validate_end(end, now)
            rone_collect.validate_cap(cap)
            if args["dry_run"]:
                result = {"plan": list(rone_collect.plan(end))}
            else:
                raw = args["raw_dir"]
                if raw is None:
                    raise ValueError("raw_dir_required")
                files = (
                    {"rone": args["key_file"]} if args["key_file"] is not None else {}
                )
                settings = RuntimeSettings(
                    workspace=raw.parent, data_root=raw.parent, credential_files=files
                )
                secret = load_secret("rone", settings)
                result = {
                    "requests": rone_collect.collect(
                        raw, end, rone_collect.Collector(secret, cap), now
                    )
                }
        elif action.startswith("market-"):
            render = market.verify if action == "market-verify" else market.build
            # Only an explicitly named config enables the cache; no environment discovery.
            cache = (
                market.DownloadCache.under(
                    RuntimeSettings.load(args["config"]).cache_dir
                )
                if args.get("config") is not None
                else None
            )
            report = render(
                args["revision"],
                args["output_dir"],
                args["workers"],
                args["card_data_revision"],
                cache=cache,
            )
            result = {
                "source_revision": report["source_revision"],
                "output_csv_rows": report["output_csv_rows"],
            }
        else:
            rows, ext = rone.build(
                args["raw_dir"],
                args["output_dir"],
                verify=action == "rone-verify",
                card_data_revision=args["card_data_revision"],
                land_raw=args.get("land_raw_dir"),
                tables_raw=args.get("tables_raw_dir"),
            )
            result = {"rows": rows, "format": ext}
            if previous := args.get("previous_raw_dir"):
                result["window_changes"] = rone.compare_windows(
                    previous, args["raw_dir"]
                )
            if previous_land := args.get("previous_land_raw_dir"):
                if args.get("land_raw_dir") is None:
                    raise ValueError("land_raw_dir_required")
                result["land_changes"] = rone_land.compare(
                    previous_land, args["land_raw_dir"]
                )
            if previous_tables := args.get("previous_tables_raw_dir"):
                if args.get("tables_raw_dir") is None:
                    raise ValueError("tables_raw_dir_required")
                from . import rone_tables

                result["tables_changes"] = rone_tables.compare(
                    previous_tables, args["tables_raw_dir"]
                )
    except UnsupportedReleaseSchema:
        result = {"error_code": "unsupported_release_schema"}
    except CredentialError as exc:
        result = {"error_code": exc.error_code}
    except Exception:
        # No provider exception, URL, body, credential file name, or traceback.
        result = {"error_code": "stats_operation_failed"}
    print(json.dumps(result, ensure_ascii=True, sort_keys=True))
    return int("error_code" in result)
