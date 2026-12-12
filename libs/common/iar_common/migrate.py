"""Schema migrations.

    python -m iar_common.migrate [--dir /app/db/migrations]        apply pending migrations
    python -m iar_common.migrate --wait                            block until all are applied

Migrations are plain SQL files applied in name order, each once, recorded in
`schema_migrations`. A Postgres advisory lock makes concurrent runs safe (a Kubernetes
Job and init containers can start together).
"""

from __future__ import annotations

import argparse
import os
import sys
import time
from pathlib import Path

import psycopg

LOCK_ID = 727_274_001


def _connect(dsn: str, timeout: float) -> psycopg.Connection:
    deadline = time.time() + timeout
    while True:
        try:
            return psycopg.connect(dsn, autocommit=True, connect_timeout=5)
        except psycopg.OperationalError as exc:
            if time.time() > deadline:
                raise
            print(f"waiting for postgres: {exc}".strip(), flush=True)
            time.sleep(2)


def _files(directory: Path) -> list[Path]:
    return sorted(p for p in directory.glob("*.sql") if p.is_file())


def apply(dsn: str, directory: Path, timeout: float = 300) -> list[str]:
    applied = []
    with _connect(dsn, timeout) as conn:
        conn.execute("CREATE TABLE IF NOT EXISTS schema_migrations (version text PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now())")
        conn.execute("SELECT pg_advisory_lock(%s)", (LOCK_ID,))
        try:
            done = {r[0] for r in conn.execute("SELECT version FROM schema_migrations")}
            for f in _files(directory):
                if f.name in done:
                    continue
                print(f"applying {f.name}", flush=True)
                with conn.transaction():
                    conn.execute(f.read_text())
                    conn.execute("INSERT INTO schema_migrations (version) VALUES (%s)", (f.name,))
                applied.append(f.name)
        finally:
            conn.execute("SELECT pg_advisory_unlock(%s)", (LOCK_ID,))
    return applied


def wait(dsn: str, directory: Path, timeout: float = 300) -> None:
    want = {f.name for f in _files(directory)}
    deadline = time.time() + timeout
    with _connect(dsn, timeout) as conn:
        while True:
            try:
                have = {r[0] for r in conn.execute("SELECT version FROM schema_migrations")}
            except psycopg.errors.UndefinedTable:
                have = set()
            if want <= have:
                return
            if time.time() > deadline:
                raise TimeoutError(f"migrations still pending: {sorted(want - have)}")
            print(f"waiting for migrations: {sorted(want - have)}", flush=True)
            time.sleep(2)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--dir", default=os.getenv("MIGRATIONS_DIR", "/app/db/migrations"))
    ap.add_argument("--dsn", default=os.getenv("DATABASE_URL", "postgresql://iar:iar@localhost:5432/iar"))
    ap.add_argument("--wait", action="store_true", help="only wait until every migration is applied")
    ap.add_argument("--timeout", type=float, default=300)
    args = ap.parse_args(argv)
    if args.wait:
        wait(args.dsn, Path(args.dir), args.timeout)
        print("schema is up to date")
    else:
        applied = apply(args.dsn, Path(args.dir), args.timeout)
        print(f"applied {len(applied)} migration(s)" if applied else "schema is up to date")
    return 0


if __name__ == "__main__":
    sys.exit(main())
