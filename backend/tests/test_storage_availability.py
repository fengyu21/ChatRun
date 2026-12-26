"""R1 dependency and CLI safety boundaries. No real launcher services."""

import asyncio
import importlib.util
import os
from contextlib import asynccontextmanager
from dataclasses import replace
from unittest.mock import AsyncMock

import pytest
import sqlalchemy as sa
from app.config import Settings
from app.contracts import ModelResponse, ToolCall
from app.db.schema import file_objects, files
from app.workspace.io import FileError
from app.workspace.objects import (
    ConfigurationError,
    Conflict,
    IntegrityError,
    ObjectInfo,
    S3Objects,
    Unknown,
)
from app.workspace.reports import ReportVerificationPending
from botocore.exceptions import EndpointConnectionError
from conftest import ROOT, StubModel, conversation, database_settings, running_app, submit, wait_run
from report_fixture import finish_report
from test_file_upload_http import live_api, paper, pdf_upload
from test_object_store import CONFIG, DATA, SHA, error
from test_report_storage import attempt


@pytest.mark.parametrize("partial", [False, True])
async def test_absent_and_incomplete_s3_config(tmp_path, monkeypatch, partial):
    monkeypatch.setattr("dotenv.load_dotenv", lambda *args, **kwargs: None)
    for key in list(os.environ):
        if key.startswith("P1_S3_"):
            monkeypatch.delenv(key)
    if partial:
        monkeypatch.setenv("P1_S3_ENDPOINT", CONFIG.endpoint)
    configured = Settings.from_env()
    assert configured.s3 is None and configured.s3_incomplete == partial
    settings = replace(await database_settings(tmp_path), s3_incomplete=configured.s3_incomplete)
    async with live_api(settings, objects=None, model=StubModel()) as (_, client):
        ready = await client.get("/readyz")
        assert ready.status_code == 200
        assert ready.json() == dict(
            status="degraded",
            postgres="ok",
            redis="disabled",
            s3="unavailable" if partial else "disabled",
        )
        rid = (await submit(client, await conversation(client), "hello")).json()["run_id"]
        assert (await wait_run(client, rid))["state"] == "succeeded"
        assert (await pdf_upload(client, paper("none"))).status_code == 503


@pytest.mark.parametrize(
    ("outcomes", "expected"),
    [
        (["connect", "connect"], Unknown),
        (["timeout", "connect"], Unknown),
        (["timeout", "denied"], Unknown),
        (["timeout", "conflict"], Unknown),
        (["denied"], ConfigurationError),
        (["conflict"], Conflict),
    ],
)
async def test_put_transport_errors_never_prove_absence(outcomes, expected):
    client = AsyncMock()
    store = S3Objects(replace(CONFIG, retries=len(outcomes) - 1), client)
    attempts = iter(outcomes)

    async def send(**kwargs):
        outcome = next(attempts)
        if outcome == "timeout":
            raise TimeoutError
        if outcome == "conflict":
            raise error(412, "PreconditionFailed")
        if outcome == "denied":
            raise error(403, "AccessDenied")
        raise EndpointConnectionError(endpoint_url=CONFIG.endpoint)

    client.put_object.side_effect = send
    with pytest.raises(expected):
        await store.put(store.new_key(), DATA, SHA)
    assert client.put_object.await_count == len(outcomes)


async def test_probe_is_read_only_and_bounded_including_slot_wait(tmp_path):
    client = AsyncMock()
    client.head_bucket.return_value = {"ResponseMetadata": {"HTTPStatusCode": 200}}
    store = S3Objects(CONFIG, client)
    async with running_app(tmp_path, embedded_worker=False, s3_probe_timeout=0.05) as (api, http):
        api.state.store.workspace.objects = store
        assert (await http.get("/readyz")).json()["s3"] == "ok"
        async with store._slots, asyncio.timeout(1):
            response = await http.get("/readyz")
            assert response.status_code == 200 and response.json()["status"] == "degraded"
        assert response.headers["cache-control"] == "no-store"
        assert CONFIG.secret_key not in response.text
    client.head_bucket.assert_awaited_once_with(Bucket=CONFIG.bucket)
    assert len(client.mock_calls) == 1
    for invalid in (0, -1, float("nan"), float("inf")):
        with pytest.raises(ValueError):
            Settings(s3_probe_timeout=invalid)


@pytest.mark.parametrize(
    ("operation", "error", "code"),
    [
        ("probe", ConfigurationError, "report_storage_rejected"),
        ("put", ConfigurationError, "report_storage_rejected"),
        ("put", IntegrityError, "report_integrity_failed"),
        ("head", ConfigurationError, "report_storage_rejected"),
        ("head", IntegrityError, "report_integrity_failed"),
        ("head", None, "report_integrity_failed"),
    ],
)
async def test_definite_storage_failure_is_reported_once(
    tmp_path, monkeypatch, operation, error, code
):
    class Export(StubModel):
        async def complete(self, request):
            if request.tool_results:
                assert request.tool_results[-1].result["error"]["code"] == code
                return ModelResponse(text="Text fallback")
            return ModelResponse(
                tool_calls=[
                    ToolCall(
                        id="export",
                        name="create_report",
                        arguments=dict(title="file", markdown="evidence"),
                    )
                ]
            )

    async with running_app(tmp_path, model=Export(), step_attempts=3) as (api, client):
        store = api.state.store
        failing = (
            AsyncMock(side_effect=error)
            if error is not None
            else AsyncMock(return_value=ObjectInfo(len(b"evidence"), "0" * 64))
        )
        monkeypatch.setattr(store.workspace.objects, operation, failing)
        response = await submit(client, await conversation(client), "export")
        rid = response.json()["run_id"]
        public = await wait_run(client, rid)
        assert public["state"] == "succeeded" and "artifacts" not in public
        (step,) = [s for s in await store.list_steps(rid) if s["kind"] == "tool"]
        assert step["attempt"] == 1 and code in step["output"]
        failing.assert_awaited_once()
        async with store.engine.connect() as db:
            assert not await db.scalar(
                sa.select(file_objects.c.id).where(file_objects.c.state != "cleanup")
            )


@pytest.mark.parametrize("kind", ["pdf", "markdown", "report"])
async def test_storage_failure_is_bounded_and_delivers_tool_error(tmp_path, monkeypatch, kind):
    class ReadOrWrite(StubModel):
        async def complete(self, request):
            if request.tool_results:
                result = request.tool_results[-1].result
                if mode == "seed":
                    assert result["file_id"]
                else:
                    assert result["error"]["code"] in (
                        "file_storage_unavailable",
                        "report_storage_unavailable",
                    )
                return ModelResponse(text="Text fallback")
            call = (
                ToolCall(
                    id="export",
                    name="create_report",
                    arguments=dict(title="file", markdown="evidence"),
                )
                if mode in ("report", "seed")
                else ToolCall(id="read", name="read_document", arguments={"file_id": fid})
            )
            return ModelResponse(tool_calls=[call])

    async with running_app(tmp_path, model=ReadOrWrite(), step_attempts=2, retry_base=0.01) as (
        api,
        client,
    ):
        store = api.state.store
        objects = store.workspace.objects
        mode = kind
        if kind == "pdf":
            fid = (await pdf_upload(client, paper("doc"))).json()["id"]
        if kind == "markdown":
            mode = "seed"
            seed = await submit(client, await conversation(client), "export")
            result = await wait_run(client, seed.json()["run_id"])
            fid = result["artifacts"][0]["id"]
            mode = kind
        calls = []

        @asynccontextmanager
        async def failed_stream(key):
            calls.append(key)
            raise Unknown
            yield

        async def rejected():
            calls.append("probe")
            raise Unknown

        monkeypatch.setattr(objects, "stream", failed_stream)
        monkeypatch.setattr(objects, "probe", rejected)
        monkeypatch.setattr(objects, "put", AsyncMock())
        response = await submit(
            client,
            await conversation(client),
            "test",
            attachment_ids=[] if kind == "report" else [fid],
        )
        rid = response.json()["run_id"]
        public = await wait_run(client, rid)
        assert public["state"] == "succeeded" and "artifacts" not in public
        (step,) = [s for s in await store.list_steps(rid) if s["kind"] == "tool"]
        assert step["attempt"] == len(calls) == 2 and "storage_unavailable" in step["output"]
        if kind == "report":
            objects.put.assert_not_called()
            async with store.engine.connect() as db:
                assert not await db.scalar(
                    sa.select(file_objects.c.id).where(file_objects.c.state != "cleanup")
                )
                assert not await db.scalar(sa.select(files.c.id).where(files.c.state != "deleted"))


@pytest.mark.parametrize("lost", [False, True])
async def test_report_checks_bucket_only_for_fresh_dispatch(tmp_path, monkeypatch, lost):
    async with running_app(tmp_path, embedded_worker=False) as (api, client):
        store = api.state.store
        run, context = await attempt(store, client)
        objects = store.workspace.objects
        reports = store.workspace.reports
        probe = AsyncMock(wraps=objects.probe)
        original_put = objects.put
        put = AsyncMock(wraps=original_put)
        head = AsyncMock(wraps=objects.head)
        for key, fn in (("probe", probe), ("put", put), ("head", head)):
            monkeypatch.setattr(objects, key, fn)
        if lost:

            async def write_without_ack(*args):
                await original_put(*args)
                raise Unknown

            put.side_effect = write_without_ack
            head.side_effect = Unknown
            with pytest.raises(FileError):
                await reports.stage_report(context, "sample.md", b"body")
            probe.side_effect = AssertionError("existing writing must not be probed")
            with pytest.raises(ReportVerificationPending):
                await reports.verify_report(context, "sample.md", b"body")
            async with store.engine.connect() as db:
                assert await db.scalar(sa.select(file_objects.c.state)) == "writing"
            head.side_effect = None
            row = await reports.verify_report(context, "sample.md", b"body")
        else:
            row = await reports.stage_report(context, "sample.md", b"body")
        await finish_report(store, context, row)
        final = await store.start_step(run, "model", 2)
        await store.succeed_run(run, final, "done")
        assert probe.await_count == put.await_count == 1
        assert head.await_count == (4 if lost else 2)
        assert all(call.args[0] == put.await_args.args[0] for call in head.await_args_list)


@pytest.fixture
def launcher(tmp_path, monkeypatch):
    spec = importlib.util.spec_from_file_location("r15_launcher", ROOT / "scripts/start_demo.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setattr(module, "ROOT", tmp_path)
    monkeypatch.setattr(os, "environ", {"DATABASE_URL": "old", "P1_S3_ENDPOINT": "old"})
    (tmp_path / ".env").write_text("POSTGRES_DB=p0")
    (tmp_path / ".env.chatrun-demo").touch()
    return module


def example():
    return (
        (ROOT / ".env.example")
        .read_text(encoding="utf8")
        .replace("<choose-a-local-password>", "local")
        .replace("<url-encoded-password>", "local")
        .replace("<local-storage-access-key>", "localonly")
        .replace("<local-storage-secret-key>", "localonlysecret")
    )


def test_legacy_launcher_never_runs_docker_or_alembic(launcher, tmp_path):
    with pytest.raises(RuntimeError):
        launcher.local_settings()
    (tmp_path / ".env.r1").write_text(
        (ROOT / ".env.example").read_text(encoding="utf8"), encoding="utf8"
    )
    with pytest.raises(RuntimeError, match="DATABASE_URL"):
        launcher.local_settings()
    for old in ["p0", "chatrun_demo"]:
        (tmp_path / ".env.r1").write_text(example().replace("chatrun_r1", old), encoding="utf8")
        with pytest.raises(RuntimeError):
            launcher.local_settings()
    (tmp_path / ".env.r1").write_text(example(), encoding="utf8")
    settings = launcher.local_settings()
    assert settings.database_url.endswith("/chatrun_r1") and settings.s3.bucket == "chatrun-r1"
    assert os.environ["PYTHON_DOTENV_DISABLED"] == "1"
