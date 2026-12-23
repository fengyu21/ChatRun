"""Operator checks. Only orphans --delete can remove objects. Pause during migration or restore."""

import argparse
import asyncio
import json
import os
from datetime import timedelta

from app.db import quota
from app.db.schema import database_engine
from app.workspace.objects import S3Config, open_objects
from app.workspace.orphans import (
    DAY,
    MAX_DELETE,
    Progress,
    candidates,
    clean,
    primary,
    require_enabled,
)


def emit(row):
    print(json.dumps(dict(row), ensure_ascii=True), flush=True)


async def run(args, progress):
    if getattr(args, "delete", False) != (progress is not None):
        raise ValueError("Deletion mode mismatch")
    if progress is not None:
        require_enabled()
    engine = database_engine(os.environ["DATABASE_URL"], os.getenv("P0_DATABASE_SCHEMA", "public"))
    try:
        if args.command == "quotas":
            async with primary(engine) as db:
                async with db.stream(quota.balances(args.tenant, args.user)) as result:
                    async for row in result.mappings():
                        emit(row)
            return
        config = S3Config(
            *(
                os.environ["P1_S3_" + name]
                for name in ("ENDPOINT", "BUCKET", "PREFIX", "ACCESS_KEY", "SECRET_KEY")
            ),
            region=os.getenv("P1_S3_REGION", "us-east-1"),
            retries=0 if progress is not None else 1,
        )
        async with open_objects(config) as objects:
            age = timedelta(seconds=args.min_age_seconds)
            if progress is not None:
                await clean(engine, objects, age, args.page_size, args.max_delete, progress)
            else:
                async for row in candidates(engine, objects, age, args.page_size):
                    emit(row)
    finally:
        await engine.dispose()


class Parser(argparse.ArgumentParser):
    def error(self, message):
        # Even unknown arguments may contain a connection URL or a secret.
        self.exit(2, "Invalid arguments. See --help.\n")


def arguments(argv=None):
    parser = Parser(description=__doc__, allow_abbrev=False)
    commands = parser.add_subparsers(dest="command", required=True)
    balances = commands.add_parser("quotas", allow_abbrev=False)
    balances.add_argument("--tenant")
    balances.add_argument("--user")
    scan = commands.add_parser("orphans", allow_abbrev=False)
    scan.add_argument("--min-age-seconds", type=int, default=DAY)
    scan.add_argument("--page-size", type=int, default=256)
    scan.add_argument(
        "--delete",
        action="store_true",
        help="Delete only on a verified primary and exclusive unversioned prefix. "
        "Set P1_ORPHAN_DELETE_PAUSED=1 during maintenance.",
    )
    scan.add_argument(
        "--max-delete",
        type=int,
        default=MAX_DELETE,
        help="Reject the entire batch above this count (1-100)",
    )
    args = parser.parse_args(argv)
    if args.command == "orphans" and (
        args.min_age_seconds < (DAY if args.delete else 1)
        or not 1 <= args.page_size <= 1000
        or not 1 <= args.max_delete <= MAX_DELETE
    ):
        parser.error("Unsafe limits")
    return args


def main():
    args = arguments()
    progress = Progress() if getattr(args, "delete", False) else None
    try:
        asyncio.run(run(args, progress))
    except (Exception, KeyboardInterrupt, asyncio.CancelledError):
        if progress is not None:
            emit(progress.summary(False))
            raise SystemExit(1) from None
        raise SystemExit("Storage check incomplete. Discard partial results.") from None
    if progress is not None:
        emit(progress.summary(True))


if __name__ == "__main__":
    main()
