"""Manual cleanup with real PostgreSQL and simulated S3 interleavings."""

import json
import sys
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock

import pytest
import sqlalchemy as sa
from app.db.schema import file_objects
from app.workspace import orphans, reconcile
from app.workspace.objects import ConfigurationError, S3Objects, Unknown
from conftest import running_app
from test_object_cleanup import revoked
from test_object_store import CONFIG, error
from test_object_upload import DATA, usage

DAY = timedelta(days=1)
NOW = datetime(2026, 1, 10, tzinfo=UTC)
OLD = NOW - 2 * DAY
PAUSE = "P1_ORPHAN_DELETE_PAUSED"


def item(n, modified=OLD):
    return dict(Key=CONFIG.prefix + f"{n:032x}", LastModified=modified, ETag='"abc"', Size=5)


def page(*entries, more=False):
    result = dict(Contents=list(entries), IsTruncated=more, KeyCount=len(entries))
    if more:
        result.update(NextContinuationToken="next")
    return result


def head(**changes):
    return dict(LastModified=OLD, ETag='"abc"', ContentLength=5) | changes


def status(code):
    return dict(ResponseMetadata=dict(HTTPStatusCode=code))


@pytest.fixture
async def setup(tmp_path, monkeypatch):
    monkeypatch.delenv(PAUSE, raising=False)
    async with running_app(tmp_path, embedded_worker=False) as (api, _):
        store = api.state.store

        @sa.event.listens_for(store.engine.sync_engine, "before_cursor_execute", retval=True)
        def clock(conn, cursor, statement, parameters, context, executemany):
            if statement.startswith("SELECT clock_timestamp()"):
                statement = "SELECT TIMESTAMPTZ '2026-01-10 00:00:00+00'"
            return statement, parameters

        client = AsyncMock()
        client.get_bucket_versioning.return_value = status(200)
        client.head_object.return_value = head()
        client.delete_object.return_value = status(204)
        client.list_objects_v2.return_value = page(item(1))
        yield store, client, orphans.Progress()


async def clean(setup, limit=100):
    store, client, progress = setup
    await orphans.clean(store.engine, S3Objects(CONFIG, client), DAY, 20, limit, progress)


@pytest.mark.parametrize(
    "args",
    [
        "quotas --delete",
        "orphans --del",
        "orphans --delete --min-age-seconds 86399",
        "orphans --delete --max-delete 0",
        "orphans --delete --max-delete -1",
        "orphans --delete --max-delete 101",
        "orphans --page-size 1001",
        "orphans --min-age-seconds 0",
        "orphans --delete --key private-secret",
        "orphans --delete --max-delete private-secret",
    ],
)
def test_invalid(args, capsys):
    with pytest.raises(SystemExit) as exc:
        reconcile.arguments(args.split())
    assert exc.value.code == 2
    assert "private-secret" not in capsys.readouterr().err


@pytest.mark.parametrize("paused", ["1", "invalid", ""])
async def test_maintenance_stops_delete_only(setup, monkeypatch, paused):
    store, client, _ = setup
    monkeypatch.setenv(PAUSE, paused)
    with pytest.raises(RuntimeError, match="paused"):
        await clean(setup)
    client.get_bucket_versioning.assert_not_called()
    args = reconcile.arguments(["orphans", "--min-age-seconds", "1"])
    assert not args.delete and args.max_delete == 100
    rows = [r async for r in reconcile.candidates(store.engine, S3Objects(CONFIG, client), DAY, 2)]
    assert len(rows) == 1
    client.delete_object.assert_not_called()


@pytest.mark.parametrize("failure", ["limit", "later", "version", "bad_page", "duplicate"])
async def test_preflight_is_all_or_nothing(setup, failure):
    _, client, progress = setup
    second = page(item(2))
    if failure == "later":
        second = TimeoutError()
    if failure == "bad_page":
        second.pop("IsTruncated")
    if failure == "version":
        client.get_bucket_versioning.return_value = status(200) | dict(Status="Suspended")
    if failure == "duplicate":
        second = page(item(1, OLD - DAY))
    client.list_objects_v2.side_effect = [page(item(1), more=True), second]
    with pytest.raises((Unknown, RuntimeError, ConfigurationError)):
        await clean(setup, 1)
    if failure == "limit":
        assert progress.phase == "limit_exceeded" and progress.candidates == 2
    client.head_object.assert_not_called()
    client.delete_object.assert_not_called()


async def test_age_dedup_registered_and_late_registration(setup):
    store, client, progress = setup
    await revoked(store, {"cleanup": item(2)["Key"], "writing": item(3)["Key"]})
    async with store.transaction() as db:
        await db.execute(
            file_objects.update().where(file_objects.c.id == "writing").values(state="writing")
        )
    client.list_objects_v2.side_effect = [
        page(
            item(1),
            item(2),
            item(3),
            item(4, NOW - DAY),
            item(5, NOW),
            item(6, None),
            item(7) | {"Key": "other/" + "a" * 32},
            more=True,
        ),
        page(item(1), item(8)),
    ]

    async def lookup(**kwargs):
        assert store.engine.pool.checkedout() == 0
        if kwargs["Key"] == item(8)["Key"]:
            await revoked(store, {"late": item(8)["Key"]}, fid="late")
        return head()

    async def delete(**kwargs):
        assert store.engine.pool.checkedout() == 0
        return status(204)

    client.head_object.side_effect = lookup
    client.delete_object.side_effect = delete
    await clean(setup, 2)
    assert progress.deleted == progress.skipped == 1
    client.delete_object.assert_awaited_once_with(
        Bucket=CONFIG.bucket, Key=item(1)["Key"], IfMatch='"abc"'
    )
    assert await usage(store) == 2 * len(DATA)


async def test_changed_or_missing(setup):
    _, client, progress = setup
    client.list_objects_v2.return_value = page(*(item(i) for i in range(6)))
    client.head_object.side_effect = [
        head(LastModified=NOW),
        head(LastModified=OLD - DAY),
        head(ETag='"different"'),
        head(ContentLength=4),
        error(404, "NoSuchKey"),
        {},
    ]
    await clean(setup)
    assert progress.skipped == 6
    client.delete_object.assert_not_called()


@pytest.mark.parametrize("issue", ["standby", "switch", "schema", "disconnect"])
async def test_primary_rechecked_after_head(setup, issue):
    store, client, _ = setup

    @sa.event.listens_for(store.engine.sync_engine, "before_cursor_execute", retval=True)
    def interrupt(conn, cursor, statement, parameters, context, executemany):
        if client.head_object.await_count:
            if issue == "disconnect":
                raise OSError()
            if issue == "standby" and "pg_is_in_recovery()" in statement:
                statement = "SELECT true"
            if issue == "schema" and "alembic_version" in statement:
                statement = "SELECT 'old'"
            if issue == "switch":
                statement = statement.replace("current_database()", "'another'")
        return statement, parameters

    with pytest.raises((RuntimeError, OSError)):
        await clean(setup)
    client.delete_object.assert_not_called()


async def test_partial_unknown_then_repeat(setup):
    store, client, progress = setup
    client.list_objects_v2.return_value = page(item(1), item(2), item(3))
    client.delete_object.side_effect = [status(204), TimeoutError(), status(204)]
    with pytest.raises(Unknown):
        await clean(setup)
    assert progress.summary(False) == dict(
        phase="delete", candidates=3, deleted=1, unknown=1, skipped=0, unprocessed=1, complete=False
    )
    assert client.delete_object.await_count == 2
    client.list_objects_v2.return_value = page(item(3))
    retry = orphans.Progress()
    await clean((store, client, retry))
    assert retry.deleted == 1 and not retry.unknown
    assert await usage(store) == 0


def test_cli_error_summary_no_secret(monkeypatch, capsys):
    async def fail(args, progress):
        progress.phase = "delete"
        progress.candidates = 3
        progress.deleted = progress.skipped = progress.unknown = 1
        raise RuntimeError("secret")

    monkeypatch.setattr(sys, "argv", ["reconcile", "orphans", "--delete"])
    monkeypatch.setattr(reconcile, "run", fail)
    with pytest.raises(SystemExit) as exc:
        reconcile.main()
    output, err = capsys.readouterr()
    assert exc.value.code == 1 and not err and "secret" not in output
    row = json.loads(output)
    assert not row["complete"] and row["unknown"] == row["deleted"] == row["skipped"] == 1


async def test_default_limit_rejects_101_without_truncating(setup):
    _, client, progress = setup
    client.list_objects_v2.side_effect = [
        page(*(item(i) for i in range(start, start + 20)), more=True)
        | dict(NextContinuationToken=str(start))
        for start in range(0, 100, 20)
    ] + [page(item(100))]
    with pytest.raises(RuntimeError, match="Too many"):
        await clean(setup)
    assert progress.candidates == 101 and progress.phase == "limit_exceeded"
    client.delete_object.assert_not_called()


async def test_known_rejection_stops_without_reporting_unknown(setup):
    _, client, progress = setup
    client.list_objects_v2.return_value = page(item(1), item(2))
    client.delete_object.side_effect = error(412, "PreconditionFailed")
    with pytest.raises(ConfigurationError):
        await clean(setup)
    assert progress.phase == "rejected" and progress.skipped == 1
    assert not progress.deleted and not progress.unknown
    assert client.delete_object.await_count == 1
