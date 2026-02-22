"""Command-line interface for backend and bot processes."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from .backend import BackendService
from .bot import BotConfig, BotRunner
from .db import Database
from .policy import ProxyPolicy
from .transport import HttpxTransport


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="proxy-cracker")
    parser.add_argument("--db", default="proxy_cracker.db", help="SQLite database path")

    sub = parser.add_subparsers(dest="command", required=True)

    cmd_import = sub.add_parser("import-proxies", help="Import multiple proxy URLs from text")
    cmd_import.add_argument("--file", help="Proxy text file path. If omitted, stdin is used.")
    cmd_import.add_argument("--default-rps", type=float, default=1.0, help="Default requests/sec")

    cmd_discover = sub.add_parser("discover-proxies", help="Discover proxies from online sources and import")
    cmd_discover.add_argument("--default-rps", type=float, default=1.0, help="Default requests/sec")
    cmd_discover.add_argument("--timeout", type=float, default=20.0, help="Per-source fetch timeout")
    cmd_discover.add_argument("--geonode-pages", type=int, default=3, help="Number of geonode pages to fetch")
    cmd_discover.add_argument("--max-proxies", type=int, default=300, help="Maximum proxies to keep")
    cmd_discover.add_argument("--no-shuffle", action="store_true", help="Disable shuffle before import")
    cmd_discover.add_argument("--save-file", help="Optional path to save discovered proxies as text")

    cmd_job = sub.add_parser("enqueue-job", help="Create a new query job")
    cmd_job.add_argument("--base-url", required=True, help="Base URL to append 6-char keys")
    cmd_job.add_argument("--count", required=True, type=int, help="Number of requests to execute")
    cmd_job.add_argument("--signup-url", help="Optional signup URL for per-proxy session bootstrap")

    cmd_stats = sub.add_parser("proxy-stats", help="Show proxy statistics")
    cmd_stats.add_argument("--window", type=int, default=20, help="Recent sample window")

    cmd_job_status = sub.add_parser("job-status", help="Show job status")
    cmd_job_status.add_argument("--job-id", type=int, required=True)

    sub.add_parser("list-jobs", help="List all jobs")

    cmd_run_bot = sub.add_parser("run-bot", help="Run bot worker loop")
    cmd_run_bot.add_argument("--healthcheck-url", required=True, help="URL used for proxy health checks")
    cmd_run_bot.add_argument(
        "--profile",
        choices=["gofile", "generic"],
        default="gofile",
        help="Crawler/session profile",
    )
    cmd_run_bot.add_argument("--request-timeout", type=float, default=10.0)
    cmd_run_bot.add_argument("--healthcheck-timeout", type=float, default=5.0)
    cmd_run_bot.add_argument("--session-bootstrap-timeout", type=float, default=7.0)
    cmd_run_bot.add_argument("--active-healthcheck-interval", type=float, default=30.0)
    cmd_run_bot.add_argument("--checking-healthcheck-interval", type=float, default=10.0)
    cmd_run_bot.add_argument("--gofile-rate-limit-cooldown", type=float, default=60.0)
    cmd_run_bot.add_argument("--gofile-page", type=int, default=1)
    cmd_run_bot.add_argument("--gofile-page-size", type=int, default=1)
    cmd_run_bot.add_argument("--idle-sleep", type=float, default=0.5)
    cmd_run_bot.add_argument("--strict-tls", action="store_true", help="Enable strict TLS verification")
    cmd_run_bot.add_argument("--max-body-chars", type=int, default=2000)
    cmd_run_bot.add_argument("--iterations", type=int, help="Run finite loop count (for tests)")

    cmd_serve = sub.add_parser("serve", help="Run async control-plane server (FastAPI)")
    cmd_serve.add_argument("--host", default="0.0.0.0")
    cmd_serve.add_argument("--port", type=int, default=8080)
    cmd_serve.add_argument("--database-url", default="sqlite+aiosqlite:///./proxy_cracker_server.db")

    cmd_async_bot = sub.add_parser("run-async-bot", help="Run async bot worker connected to server")
    cmd_async_bot.add_argument("--server-url", default="http://127.0.0.1:8080")
    cmd_async_bot.add_argument("--name", required=True)
    cmd_async_bot.add_argument("--version", default="1.0.0")
    cmd_async_bot.add_argument("--concurrency", type=int, default=1, help="Max concurrent tasks per bot")
    cmd_async_bot.add_argument("--result-batch-size", type=int, default=20, help="Max task results per batch upload")
    cmd_async_bot.add_argument(
        "--result-flush-interval",
        type=float,
        default=0.5,
        help="Max seconds before flushing pending task results",
    )
    cmd_async_bot.add_argument("--poll-interval", type=float, default=0.5)
    cmd_async_bot.add_argument("--heartbeat-interval", type=float, default=5.0)
    cmd_async_bot.add_argument("--strict-tls", action="store_true", help="Enable strict TLS verification")

    return parser


def _print_json(payload: object) -> None:
    print(json.dumps(payload, ensure_ascii=False, indent=2))


def _read_proxy_text(file_path: str | None) -> str:
    if file_path:
        return Path(file_path).read_text(encoding="utf-8")
    return sys.stdin.read()


def _proxy_lines(proxies: list[str], default_rps: float) -> str:
    return "\n".join(f"{proxy} rps={default_rps}" for proxy in proxies)


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "serve":
        from .server.main import main as server_main

        return server_main(
            [
                "--host",
                args.host,
                "--port",
                str(args.port),
                "--database-url",
                args.database_url,
            ]
        )

    if args.command == "run-async-bot":
        from .bot_worker import main as bot_main

        cmd = [
            "--server-url",
            args.server_url,
            "--name",
            args.name,
            "--version",
            args.version,
            "--concurrency",
            str(args.concurrency),
            "--result-batch-size",
            str(args.result_batch_size),
            "--result-flush-interval",
            str(args.result_flush_interval),
            "--poll-interval",
            str(args.poll_interval),
            "--heartbeat-interval",
            str(args.heartbeat_interval),
        ]
        if args.strict_tls:
            cmd.append("--strict-tls")
        return bot_main(cmd)

    db = Database(args.db)
    backend = BackendService(db)

    try:
        if args.command == "import-proxies":
            text = _read_proxy_text(args.file)
            result = backend.import_proxies(text, default_rps=args.default_rps)
            _print_json(result)
            return 0

        if args.command == "discover-proxies":
            result = backend.discover_and_import_proxies(
                default_rps=args.default_rps,
                timeout_sec=args.timeout,
                geonode_pages=args.geonode_pages,
                max_proxies=args.max_proxies,
                shuffle=not args.no_shuffle,
            )
            if args.save_file:
                payload = _proxy_lines(result.get("proxies", []), args.default_rps)
                Path(args.save_file).write_text(payload, encoding="utf-8")
            _print_json(
                {
                    "discovered": result["discovered"],
                    "imported": result["imported"],
                    "source_added": result["source_added"],
                    "source_errors": result["source_errors"],
                    "saved_file": args.save_file,
                }
            )
            return 0

        if args.command == "enqueue-job":
            job_id = backend.create_job(
                base_url=args.base_url,
                total_requests=args.count,
                signup_url=args.signup_url,
            )
            _print_json({"job_id": job_id})
            return 0

        if args.command == "proxy-stats":
            _print_json(backend.proxy_stats(recent_window=args.window))
            return 0

        if args.command == "job-status":
            payload = backend.get_job(args.job_id)
            if payload is None:
                print(f"job {args.job_id} not found", file=sys.stderr)
                return 1
            _print_json(payload)
            return 0

        if args.command == "list-jobs":
            _print_json(backend.list_jobs())
            return 0

        if args.command == "run-bot":
            config = BotConfig(
                healthcheck_url=args.healthcheck_url,
                crawler_profile=args.profile,
                request_timeout_sec=args.request_timeout,
                healthcheck_timeout_sec=args.healthcheck_timeout,
                session_bootstrap_timeout_sec=args.session_bootstrap_timeout,
                active_healthcheck_interval_sec=args.active_healthcheck_interval,
                checking_healthcheck_interval_sec=args.checking_healthcheck_interval,
                gofile_rate_limit_cooldown_sec=args.gofile_rate_limit_cooldown,
                gofile_page=args.gofile_page,
                gofile_page_size=args.gofile_page_size,
                idle_sleep_sec=args.idle_sleep,
            )
            transport = HttpxTransport(
                max_body_chars=args.max_body_chars,
                insecure_tls=not args.strict_tls,
            )
            runner = BotRunner(
                db=db,
                transport=transport,
                config=config,
                policy=ProxyPolicy(),
            )
            if args.iterations:
                runner.run_iterations(args.iterations)
            else:
                runner.run_forever()
            return 0

        parser.error("unknown command")
        return 2
    finally:
        db.close()


if __name__ == "__main__":
    raise SystemExit(main())
