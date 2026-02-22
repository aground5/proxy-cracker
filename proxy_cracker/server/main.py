"""Server launcher."""

from __future__ import annotations

import argparse

import uvicorn

from .app import create_app
from .config import load_settings


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="proxy-cracker-server")
    parser.add_argument("--host", default=None, help="Bind host (defaults to env or settings)")
    parser.add_argument("--port", type=int, default=None, help="Bind port (defaults to env or settings)")
    parser.add_argument("--database-url", default=None, help="Database URL override")
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    settings = load_settings()
    if args.host:
        settings = settings.__class__(**{**settings.__dict__, "host": args.host})
    if args.port:
        settings = settings.__class__(**{**settings.__dict__, "port": args.port})
    if args.database_url:
        settings = settings.__class__(**{**settings.__dict__, "database_url": args.database_url})

    app = create_app(settings=settings)
    uvicorn.run(app, host=settings.host, port=settings.port, log_level="info")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
