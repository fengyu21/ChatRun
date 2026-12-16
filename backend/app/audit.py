"""PostgreSQL operator commands for authorization audit queries and retention."""

import argparse
import asyncio
import json
import os
from datetime import datetime, timedelta

import sqlalchemy as sa

from app.db.schema import authorization_audit, database_engine


def positive(value):
    try:
        number = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("Expected a positive integer") from exc
    if not 0 < number <= 36_500:
        raise argparse.ArgumentTypeError("Expected an integer from 1 to 36500")
    return number


def timestamp(value):
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("Expected an ISO 8601 timestamp") from exc
    if parsed.utcoffset() is None:
        raise argparse.ArgumentTypeError("Expected an explicit UTC offset")
    return parsed


async def query_events(
    db,
    *,
    run_id=None,
    schedule_id=None,
    tenant_id=None,
    file_id=None,
    start=None,
    end=None,
    limit=200,
):
    audit = authorization_audit
    filters = {"run_id": run_id, "schedule_id": schedule_id, "tenant_id": tenant_id}
    if file_id:
        filters.update(resource_type="file", resource_id=file_id)
    query = sa.select(audit).filter_by(
        **{key: val for key, val in filters.items() if val is not None}
    )
    if start:
        query = query.where(audit.c.created_at >= start)
    if end:
        query = query.where(audit.c.created_at < end)
    query = query.order_by(audit.c.created_at, audit.c.id).limit(limit)
    return [dict(row) for row in (await db.execute(query)).mappings()]


async def purge_events(db, retention_days, *, now=None):
    base = now if now is not None else await db.scalar(sa.select(sa.func.statement_timestamp()))
    expired = authorization_audit.c.created_at < base - timedelta(days=retention_days)
    return (await db.execute(authorization_audit.delete().where(expired))).rowcount


async def run(args, database_url):
    engine = database_engine(database_url, args.schema)
    try:
        async with engine.begin() as db:
            if args.command == "purge":
                result = await purge_events(db, args.retention_days)
            else:
                await db.execute(sa.text("SET TRANSACTION READ ONLY"))
                result = await query_events(
                    db,
                    run_id=args.run,
                    schedule_id=args.schedule,
                    tenant_id=args.tenant,
                    file_id=args.file,
                    start=args.start,
                    end=args.end,
                    limit=args.limit,
                )
        if args.command == "purge":
            print(json.dumps({"deleted_events": result}))
        else:
            for event in result:
                print(
                    json.dumps(event, ensure_ascii=False, default=lambda value: value.isoformat())
                )
    finally:
        await engine.dispose()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--schema", default=os.getenv("P0_DATABASE_SCHEMA", "public"))
    commands = parser.add_subparsers(dest="command", required=True)
    query = commands.add_parser("query")
    scope = query.add_mutually_exclusive_group(required=True)
    scope.add_argument("--run")
    scope.add_argument("--schedule")
    scope.add_argument("--tenant")
    query.add_argument("--file")
    query.add_argument("--from", dest="start", type=timestamp)
    query.add_argument("--to", dest="end", type=timestamp)
    query.add_argument("--limit", type=positive, default=200)
    purge = commands.add_parser("purge")
    purge.add_argument(
        "--retention-days", type=positive, default=os.getenv("P44_AUDIT_RETENTION_DAYS", "30")
    )
    args = parser.parse_args()
    if args.command == "query":
        if args.file and not args.tenant:
            parser.error("--file requires --tenant")
        if args.start and args.end and args.start >= args.end:
            parser.error("--from must be earlier than --to")
    database_url = os.getenv("AUDIT_DATABASE_URL")
    if not database_url:
        parser.error("Set AUDIT_DATABASE_URL to the PostgreSQL operator connection")
    try:
        asyncio.run(run(args, database_url))
    except (sa.exc.SQLAlchemyError, OSError):
        parser.exit(1, "Authorization audit database operation failed\n")


if __name__ == "__main__":
    main()
