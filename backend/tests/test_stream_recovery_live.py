import asyncio
import os
import socket
import subprocess
from dataclasses import replace
from time import monotonic
from uuid import uuid4

import pytest
from alembic import command
from alembic.config import Config
from app.contracts import ModelDelta, ModelResponse
from app.db.schema import database_engine
from app.streaming.redis_streams import REDIS_ERRORS, StreamWriter, Wake
from conftest import (
    ROOT,
    StubModel,
    conversation,
    headers,
    persisted_events,
    wait_run,
)
from sqlalchemy.engine import make_url
from sqlalchemy.exc import DBAPIError
from test_chat_history import inspect_message, receipt, transcript
from test_conversation_sse import receive, until
from test_file_upload_http import live_api
from test_redis_streams import ConversationModel, redis_settings, wait_until_published
from test_worker_processes import ProcessHarness
from test_worker_processes import until as wait_condition

pytestmark = pytest.mark.skipif(
    os.getenv("P04_JOINT_ACCEPTANCE") != "1", reason="Requires R0.4 isolated joint acceptance"
)


@pytest.fixture
def restartable_redis():
    with socket.socket() as reservation:
        reservation.bind(("127.0.0.1", 0))
        port = reservation.getsockname()[1]
    name = f"p04-restart-{uuid4().hex[:12]}"
    result = subprocess.run(
        [
            "docker",
            "run",
            "--detach",
            "--pull=never",
            "--name",
            name,
            "-p",
            f"127.0.0.1:{port}:6379",
            "redis:7.4-alpine",
            "redis-server",
            "--save",
            "",
            "--appendonly",
            "no",
        ],
        check=True,
        capture_output=True,
        text=True,
        timeout=30,
    )
    container = result.stdout.strip()
    try:
        yield container, f"redis://127.0.0.1:{port}/0"
    finally:
        subprocess.run(["docker", "rm", "--force", container], capture_output=True, timeout=15)


async def test_six_http11_idle_browser_tabs_can_deliver_an_already_finished_run(
    tmp_path, restartable_redis
):
    class InstantAnswer(StubModel):
        async def complete(self, request):
            return ModelResponse(text="Fixture instant answer.")

    settings = await redis_settings(tmp_path, restartable_redis)
    async with live_api(settings, local_frontend=True, model=InstantAnswer()) as (_, client):
        room = await conversation(client)
        browser = await asyncio.create_subprocess_exec(
            "node",
            str(ROOT / "scripts/browser/idle-tabs.mjs"),
            str(client.base_url.copy_with(path="/")),
            str(tmp_path),
            room,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        try:
            async with asyncio.timeout(70):
                _, stderr = await browser.communicate()
        finally:
            if browser.returncode is None:
                browser.kill()
                await browser.wait()
        assert browser.returncode == 0, stderr.decode("utf-8", errors="replace")
        assert [row["content"] for row in await transcript(client, room)] == [
            "Joint acceptance instant result",
            "Fixture instant answer.",
        ]


async def test_actual_redis_restart_after_pg_terminal_is_visible_on_another_api(
    tmp_path, restartable_redis
):
    container, _ = restartable_redis
    settings = await redis_settings(tmp_path, restartable_redis)
    model = ConversationModel()
    async with live_api(settings, model=model) as (publisher, client):
        async with live_api(settings, embedded_worker=False) as (alternate, other):
            store = publisher.state.store
            room = await conversation(client)
            first = await receipt(client, room, "Two Steps", "redis-restart-a")
            rid = (await inspect_message(store, first))["run_id"]
            await wait_until_published(publisher, rid, 2)
            path = f"/conversations/{room}/stream?stream_version=3"
            async with client.stream("GET", path, headers=headers()) as subscribed:
                events = receive(subscribed)
                assert (await anext(events))["data"]["baseline"]["source"] == "redis"
                await asyncio.to_thread(
                    subprocess.run,
                    ["docker", "stop", "--time", "2", container],
                    check=True,
                    capture_output=True,
                    timeout=20,
                )
                model.release.set()
                assert (await until(events, "stream.degraded"))["data"]["run_id"] == rid
                await wait_condition(
                    lambda: store.is_stream_degraded(rid),
                    "Worker did not persist degradation before the model finished",
                )
                model.finish.set()
                final_event = await until(events, "run.finished")
                assert final_event["data"]["state"] == "succeeded"
                assert (await wait_run(client, rid))["state"] == "succeeded"

            await asyncio.to_thread(
                subprocess.run,
                ["docker", "start", container],
                check=True,
                capture_output=True,
                timeout=20,
            )
            streams = alternate.state.store.streams

            async def reachable():
                try:
                    return await streams.command(streams.client.ping)
                except REDIS_ERRORS:
                    return False

            await wait_condition(reachable, "The restarted Redis never became reachable")
            assert await streams.client.dbsize() == 0

            async def subscribed_once_per_api():
                subscribers = await streams.client.pubsub_numsub(streams.channel)
                return subscribers == [(streams.channel, 2)]

            await wait_condition(subscribed_once_per_api, "Both API listeners did not resubscribe")
            async with other.stream("GET", path, headers=headers()) as reconnected:
                snapshot = (await anext(receive(reconnected)))["data"]
                assert snapshot["baseline"] is None
                assert snapshot["latest_finished_run_id"] == rid
                assert snapshot["latest_message_id"] == final_event["data"]["message_id"]
            assert (await transcript(other, room))[-1]["content"] == "Step one. Step two. Tail."
            trace = await persisted_events(store, rid)
            kinds = [entry["type"] for entry in trace]
            assert kinds.count("stream.writer_degraded") == kinds.count("run.finished") == 1
            replay = await other.get(f"/runs/{rid}/events", headers=headers())
            assert replay.status_code == 410
            other_trace = await other.get(f"/runs/{rid}/trace", headers=headers())
            assert other_trace.status_code == 200
            assert other_trace.json()["events"][-1]["type"] == "run.finished"
            assert model.calls == ["Two Steps", "Two Steps"]

            model.finish.clear()
            second = await receipt(other, room, "Next Run", "redis-restart-b")
            next_id = (await inspect_message(store, second))["run_id"]
            await wait_until_published(publisher, next_id, 3)
            async with other.stream("GET", path, headers=headers()) as next_feed:
                next_events = receive(next_feed)
                next_snapshot = (await anext(next_events))["data"]
                assert next_snapshot["baseline"]["text"] == "Next prefix."
                assert (
                    next_snapshot["baseline"]["source"] == "redis" and not next_snapshot["degraded"]
                )
                wake = Wake(room, next_id, next_snapshot["baseline"]["generation"], "delta")
                for _ in range(3):
                    await streams.client.publish(streams.channel, wake.payload())
                model.finish.set()
                async with asyncio.timeout(4):
                    async for event in next_events:
                        assert event["type"] != "message.delta"
                        if event["type"] == "run.finished":
                            break
                    else:
                        pytest.fail("The next Run did not deliver its terminal state")
            assert (await wait_run(other, next_id))["state"] == "succeeded"


def isolated_postgres_container(database_url):
    port = make_url(database_url).port
    containers = subprocess.check_output(
        ["docker", "ps", "--filter", "name=p01-test-", "--format", "{{.Names}}"], text=True
    ).splitlines()
    for name in containers:
        mapping = subprocess.check_output(["docker", "port", name, "5432/tcp"], text=True).strip()
        if mapping == f"127.0.0.1:{port}":
            return name
    pytest.fail("Backup rehearsal requires the isolated PostgreSQL Docker fixture")


async def test_postgres_pause_fences_redis_output_and_stops_sse_on_authorization_expiry(
    tmp_path, monkeypatch, restartable_redis
):
    send_late, hold = asyncio.Event(), asyncio.Event()
    renew_entered = asyncio.Event()
    body_seen = asyncio.Event()

    class Model(StubModel):
        async def stream(self, _request):
            yield ModelDelta(text="Before the outage. ")
            await send_late.wait()
            yield ModelDelta(text="Unconfirmed old generation.")
            await hold.wait()

    class Takeover(StubModel):
        async def complete(self, _request):
            return ModelResponse(text="Recovery worker reached the model.")

    settings = replace(
        await redis_settings(tmp_path, restartable_redis),
        lease_seconds=4.0,
        lease_heartbeat_interval=0.55,
        lease_renew_attempts=6,
        worker_db_timeout=0.75,
        stream_auth_interval=0.5,
        stream_auth_max_age=5.5,
        delta_chars=1,
    )
    container = await asyncio.to_thread(isolated_postgres_container, settings.database_url)

    async def docker(action):
        await asyncio.to_thread(
            subprocess.run,
            ["docker", action, container],
            check=True,
            capture_output=True,
            timeout=15,
        )

    async with live_api(settings, model=Model()) as (api, client):
        store = api.state.store
        renew = store.renew_lease
        publish = StreamWriter.publish

        async def watch_renewal(*args):
            renew_entered.set()
            return await renew(*args)

        async def watch_publication(writer, event):
            if event.data.get("text") == "Unconfirmed old generation.":
                body_seen.set()
            return await publish(writer, event)

        monkeypatch.setattr(store, "renew_lease", watch_renewal)
        monkeypatch.setattr(StreamWriter, "publish", watch_publication)
        room = await conversation(client)
        mid = await receipt(client, room, "PG outage", "pg-paused")
        rid = (await inspect_message(store, mid))["run_id"]

        async def published_prefix():
            return store.streams.statistics["body_batches_written"] == 1

        await wait_condition(published_prefix, "Worker did not publish the first body", seconds=12)
        key = store.streams.key(rid, 1)
        path = f"/conversations/{room}/stream?stream_version=3"
        async with client.stream("GET", path, headers=headers()) as response:
            feed = receive(response)
            assert (await anext(feed))["data"]["baseline"]["text"] == "Before the outage. "
            actor = next(iter(api.state.conversation_access.actors.values()))
            initial = await store.streams.client.xrange(key)
            await docker("pause")
            try:
                renew_entered.clear()
                async with asyncio.timeout(3):
                    await renew_entered.wait()
                    send_late.set()
                    await body_seen.wait()
                async with asyncio.timeout(10):
                    async for event in feed:
                        assert event["type"] not in {"message.delta", "run.finished"}
                elapsed = monotonic() - actor.checked_at
                assert settings.stream_auth_max_age <= elapsed <= settings.stream_auth_max_age + 3
                assert await store.streams.client.ping()
                assert await store.streams.client.xrange(key) == initial
            finally:
                await docker("unpause")
        hold.set()

    async with live_api(settings, model=Takeover()) as (api, client):
        terminal = await wait_run(client, rid)
        assert terminal["state"] == "failed" and terminal["error"]["code"] == "worker_interrupted"
        history = await persisted_events(api.state.store, rid)
        assert sum(event["type"] == "run.finished" for event in history) == 1
        assert all(event["type"] != "message.delta" for event in history)
        assert len(await transcript(client, room)) == 1


async def test_dump_restore_refuses_lossy_downgrade_and_keeps_formal_output(
    tmp_path, restartable_redis
):
    class Answer(StubModel):
        async def complete(self, request):
            return ModelResponse(text="Persisted across the rollback.")

    settings = await redis_settings(tmp_path, restartable_redis)
    async with live_api(settings, model=Answer()) as (api, client):
        room = await conversation(client)
        mid = await receipt(client, room, "Rollback check", "pg-rollback")
        rid = (await inspect_message(api.state.store, mid))["run_id"]
        assert (await wait_run(client, rid))["state"] == "succeeded"
        assert await api.state.store.streams.client.xlen(api.state.store.streams.key(rid, 1)) > 0
        before = await transcript(client, room)
        original = await persisted_events(api.state.store, rid)
        assert (await client.get(f"/runs/{rid}/events", headers=headers())).status_code == 410
        before_trace = (await client.get(f"/runs/{rid}/trace", headers=headers())).json()
        assert not any(event["type"] == "message.delta" for event in original)
        assert original[-1]["data"]["message_id"] == before[-1]["id"]

    # The serving process has stopped and its only submitted Run has already terminated.
    container = await asyncio.to_thread(isolated_postgres_container, settings.database_url)
    restored_name = f"p0_restore_test_{uuid4().hex[:12]}"
    docker_exec = ["docker", "exec", "-i", container]
    backup = tmp_path / "rollback.dump"
    with backup.open("wb") as output:
        await asyncio.to_thread(
            subprocess.run,
            docker_exec
            + ["pg_dump", "-U", "p0", "-d", "p0_test", "-Fc", "-n", settings.database_schema],
            stdout=output,
            stderr=subprocess.PIPE,
            check=True,
            timeout=30,
        )
    await asyncio.to_thread(
        subprocess.run,
        docker_exec + ["createdb", "-U", "p0", restored_name],
        check=True,
        capture_output=True,
        timeout=20,
    )
    try:
        with backup.open("rb") as source:
            await asyncio.to_thread(
                subprocess.run,
                docker_exec + ["pg_restore", "-U", "p0", "-d", restored_name, "--exit-on-error"],
                stdin=source,
                capture_output=True,
                check=True,
                timeout=30,
            )
        recovered_url = make_url(settings.database_url).set(database=restored_name)
        restored = replace(
            settings,
            database_url=recovered_url.render_as_string(hide_password=False),
            redis_url="",
        )
        engine = database_engine(restored.database_url, restored.database_schema)
        config = Config(str(ROOT / "alembic.ini"))

        def downgrade(connection):
            config.attributes["connection"] = connection
            command.downgrade(config, "0021_first_model_output")

        try:
            async with engine.connect() as db:
                with pytest.raises(DBAPIError, match="Cannot discard structured history"):
                    await db.run_sync(downgrade)
        finally:
            await engine.dispose()

        # A pre-R2 binary cannot read structured history. Reopen the restored
        # database with the matching API, without a worker or Redis.
        harness = ProcessHarness(restored, tmp_path, "http://127.0.0.1:1/v1")
        try:
            await harness.start_api("restored-r21")
            assert await transcript(harness.client, room) == before
            assert await persisted_events(harness.store, rid) == original
            old_trace = await harness.client.get(f"/runs/{rid}/trace", headers=headers())
            assert old_trace.status_code == 200 and old_trace.json() == before_trace
            assert await receipt(harness.client, room, "Rollback check", "pg-rollback") == mid
        finally:
            await harness.close()
    finally:
        await asyncio.to_thread(
            subprocess.run,
            docker_exec + ["dropdb", "-U", "p0", "--if-exists", restored_name],
            check=True,
            capture_output=True,
            timeout=20,
        )


async def test_browser_reloads_live_draft_and_paged_tool_reply(tmp_path, restartable_redis):
    settings = await redis_settings(tmp_path, restartable_redis)
    model = ConversationModel()
    async with live_api(settings, local_frontend=True, model=model) as (_, client):
        room = await conversation(client)
        browser = await asyncio.create_subprocess_exec(
            "node",
            str(ROOT / "scripts/browser/r21-history.mjs"),
            str(client.base_url.copy_with(path="/")),
            str(tmp_path),
            room,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        result = asyncio.create_task(browser.communicate())

        async def refreshed():
            return result.done() or (tmp_path / "r21-ready").exists()

        try:
            async with asyncio.timeout(60):
                await wait_condition(refreshed, "Browser did not reload the draft", seconds=45)
                model.release.set()
                model.finish.set()
                _, stderr = await result
        finally:
            model.release.set()
            model.finish.set()
            if browser.returncode is None:
                browser.kill()
                await browser.wait()
        assert browser.returncode == 0, stderr.decode("utf-8", errors="replace")
        assert [row["content"] for row in await transcript(client, room)] == [
            "Two Steps",
            "Step one. Step two. Tail.",
        ]
