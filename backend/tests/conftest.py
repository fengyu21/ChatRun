import asyncio
import hashlib
import json
import os
import secrets
import subprocess
import time
from contextlib import asynccontextmanager
from dataclasses import replace
from pathlib import Path
from uuid import uuid4

import httpx
import pytest
import sqlalchemy as sa
from alembic import command
from alembic.config import Config
from app.accounts import PASSWORD_HASHER
from app.agent.model import OpenAIChatModel
from app.agent.web_search import SearchHit, SearchResult
from app.api import create_app
from app.auth import FakeIdentity
from app.config import Settings
from app.contracts import (
    TERMINAL_STATES,
    ModelDelta,
    ModelResponse,
    ToolCall,
)
from app.db.schema import database_engine, login_credentials, memberships, messages, runs, tenants
from app.db.store import Store
from app.seed import seed_identities
from app.workspace.objects import Conflict, IntegrityError, Missing, ObjectInfo
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[2]
DATABASES: dict[str, Settings] = {}
TEST_ORIGIN = "http://127.0.0.1:8000"
FIXTURE_PASSWORD = "p41-fixture-password"


async def seed_login_credentials(store):
    password_hash = await asyncio.to_thread(PASSWORD_HASHER.hash, FIXTURE_PASSWORD)
    async with store.transaction() as db:
        personal = "test-personal-user-a2"
        await db.execute(tenants.insert().values(id=personal, name=personal, created_at="fixture"))
        await db.execute(
            memberships.insert().values(
                tenant_id=personal,
                user_id="user-a2",
                status="active",
                created_at="fixture",
            )
        )
        await db.execute(
            login_credentials.insert(),
            [
                dict(
                    user_id=auth.user_id,
                    tenant_id=personal if auth.user_id == "user-a2" else auth.tenant_id,
                    username=auth.user_id,
                    password_hash=password_hash,
                )
                for auth in FakeIdentity().identities.values()
            ],
        )


class MemoryObjects:
    async def probe(self):
        pass

    def __init__(self):
        self.data = {}

    def new_key(self):
        return "test/" + uuid4().hex

    async def put(self, key, data, sha256):
        if key in self.data:
            raise Conflict
        if hashlib.sha256(data).hexdigest() != sha256:
            raise IntegrityError
        self.data[key] = data

    async def head(self, key):
        if key not in self.data:
            raise Missing
        data = self.data[key]
        return ObjectInfo(len(data), hashlib.sha256(data).hexdigest())

    @asynccontextmanager
    async def stream(self, key):
        async def chunks():
            if key not in self.data:
                raise Missing
            yield self.data[key]

        yield chunks()

    async def delete(self, key):
        self.data.pop(key, None)


OBJECTS = {}


def fixture_objects(settings):
    if settings.s3 is None:
        return OBJECTS.setdefault(settings.database_schema, MemoryObjects())


CURRENT_URL = ""


def sse_response(chunks):
    content = "".join(f"data: {json.dumps(chunk)}\n\n" for chunk in chunks) + "data: [DONE]\n\n"
    return httpx.Response(200, headers={"Content-Type": "text/event-stream"}, content=content)


def chat_chunk(delta=None, finish=None, usage=None):
    return dict(
        id="completion-test",
        object="chat.completion.chunk",
        created=0,
        model="test-model",
        choices=[] if usage else [dict(index=0, delta=delta or {}, finish_reason=finish)],
        **({"usage": usage} if usage else {}),
    )


class RecordingModel(OpenAIChatModel):
    def __init__(self):
        self.contexts, self.requests = [], []
        super().__init__(
            Settings(
                model_base_url="http://model.test/v1",
                model_name="test-model",
                model_api_key="test-key",
            ),
            transport=httpx.MockTransport(self.respond),
        )

    def respond(self, request):
        body = json.loads(request.content)
        self.requests.append(body)
        # A previous turn's tool evidence cannot answer this fixture's new search.
        last_user = max(i for i, item in enumerate(body["messages"]) if item["role"] == "user")
        tool_messages = [
            message for message in body["messages"][last_user + 1 :] if message["role"] == "tool"
        ]
        if not tool_messages:
            latest = next(
                message["content"]
                for message in reversed(body["messages"])
                if message["role"] == "user"
            )
            chunks = [
                chat_chunk(
                    {
                        "tool_calls": [
                            {
                                "index": 0,
                                "id": "search-1",
                                "type": "function",
                                "function": {
                                    "name": "web_search",
                                    "arguments": json.dumps({"query": latest[:400]}),
                                },
                            }
                        ]
                    }
                ),
                chat_chunk(finish="tool_calls"),
            ]
        else:
            hits = [
                hit
                for message in tool_messages
                for hit in json.loads(message["content"])["result"].get("hits", [])
            ]
            text = "离线 SDK 传输测试结果：" + "\n".join(
                f"{hit['title']}\n{hit['snippet']}\n{hit['url']}" for hit in hits
            )
            chunks = [
                chat_chunk({"content": text[offset : offset + 40]})
                for offset in range(0, len(text), 40)
            ] + [chat_chunk(finish="stop")]
        chunks.append(
            chat_chunk(usage=dict(prompt_tokens=10, completion_tokens=5, total_tokens=15))
        )
        return sse_response(chunks)

    async def stream(self, request):
        self.contexts.append(request.model_copy(deep=True))
        async for item in super().stream(request):
            yield item


class StubModel:
    async def complete(self, context):
        if not context.tool_results:
            latest = next(
                message.content for message in reversed(context.messages) if message.role == "user"
            )
            return ModelResponse(
                tool_calls=[
                    ToolCall(id="search-1", name="web_search", arguments={"query": latest[:400]})
                ]
            )
        return ModelResponse(text="Test-only model response")

    async def stream(self, context):
        output = ModelResponse.model_validate(await self.complete(context))
        if output.text:
            for offset in range(0, len(output.text), 80):
                yield ModelDelta(text=output.text[offset : offset + 80])
        yield output


class CompletionStub(StubModel):
    def __init__(self, model):
        self.model = model

    async def complete(self, context):
        return await self.model.complete(context)


class FakeWebSearch:
    async def search(self, query):
        return SearchResult(
            hits=[
                SearchHit(
                    title="离线测试搜索示例",
                    url="https://example.com/p0",
                    snippet="这是用于测试的固定搜索结果。",
                )
            ]
        )


class RecordingSearch(FakeWebSearch):
    def __init__(self):
        self.queries = []

    async def search(self, query):
        self.queries.append(query)
        return await super().search(query)


@pytest.fixture(scope="session")
def postgres_url():
    load_dotenv(ROOT / ".env", override=False)
    supplied = os.getenv("TEST_DATABASE_URL")
    if supplied:
        if "test" not in (sa.make_url(supplied).database or "").lower():
            raise RuntimeError("TEST_DATABASE_URL must name a dedicated test database")
        yield supplied
        return
    name, password = "p01-test-" + uuid4().hex[:12], secrets.token_urlsafe(24)
    subprocess.run(
        [
            "docker",
            "run",
            "--detach",
            "--rm",
            "--pull=never",
            "--name",
            name,
            "--tmpfs",
            "/var/lib/postgresql/data",
            "-e",
            "POSTGRES_USER=p0",
            "-e",
            "POSTGRES_DB=p0_test",
            "-e",
            f"POSTGRES_PASSWORD={password}",
            "-p",
            "127.0.0.1::5432",
            "postgres:17-alpine",
        ],
        check=True,
        capture_output=True,
        timeout=30,
    )
    try:
        deadline = time.monotonic() + 40
        while time.monotonic() < deadline:
            ready = subprocess.run(
                [
                    "docker",
                    "exec",
                    name,
                    "pg_isready",
                    "-h",
                    "127.0.0.1",
                    "-U",
                    "p0",
                    "-d",
                    "p0_test",
                ],
                capture_output=True,
                timeout=5,
            )
            if ready.returncode == 0:
                break
            time.sleep(0.2)
        else:
            raise RuntimeError("Test PostgreSQL did not become ready")
        port = (
            subprocess.check_output(["docker", "port", name, "5432/tcp"], text=True)
            .strip()
            .rsplit(":", 1)[1]
        )
        yield f"postgresql+asyncpg://p0:{password}@127.0.0.1:{port}/p0_test"
    finally:
        subprocess.run(["docker", "stop", "--time", "5", name], capture_output=True, timeout=15)


@pytest.fixture(autouse=True)
async def database_scope(postgres_url):
    global CURRENT_URL
    CURRENT_URL = postgres_url
    DATABASES.clear()
    OBJECTS.clear()
    yield
    engine = database_engine(postgres_url)
    try:
        async with engine.begin() as db:
            for settings in DATABASES.values():
                assert settings.database_schema.startswith("test_")
                await db.execute(sa.schema.DropSchema(settings.database_schema, cascade=True))
    finally:
        DATABASES.clear()
        await engine.dispose()


def migrate(connection):
    config = Config(str(ROOT / "alembic.ini"))
    config.attributes["connection"] = connection
    command.upgrade(config, "head")


async def database_settings(path, *, seed=True, file_quota_bytes=Settings.file_quota_bytes):
    key = str(path)
    if key not in DATABASES:
        schema = "test_" + hashlib.sha256(key.encode()).hexdigest()[:16]
        settings = Settings(
            database_url=CURRENT_URL,
            database_schema=schema,
            file_root=path / "workspace",
            file_quota_bytes=file_quota_bytes,
            worker_poll_interval=0.03,
        )
        DATABASES[key] = settings
        engine = database_engine(CURRENT_URL, schema)
        try:
            async with engine.begin() as db:
                await db.execute(sa.schema.CreateSchema(schema))
                await db.run_sync(migrate)
        finally:
            await engine.dispose()
        if seed:
            store = Store(CURRENT_URL, schema, execution_settings=settings)
            try:
                await seed_identities(store)
            finally:
                await store.close()
    return DATABASES[key]


async def open_store(path):
    settings = await database_settings(path)
    store = Store(settings.database_url, settings.database_schema)
    try:
        await store.check_schema()
    except BaseException:
        await store.close()
        raise
    return store


@asynccontextmanager
async def running_app(
    path,
    *,
    model=None,
    search=None,
    identity=None,
    login=False,
    seed=True,
    tools=None,
    embedded_worker=True,
    **options,
):
    settings = await database_settings(
        path, seed=seed, file_quota_bytes=options.get("file_quota_bytes", Settings.file_quota_bytes)
    )
    if "upstream_timeout" in options:
        options.setdefault("model_timeout", options["upstream_timeout"])
    settings = replace(settings, **options)
    if identity is not None:
        store = await open_store(path)
        try:
            await seed_identities(store, identity.identities.values())
        finally:
            await store.close()
    model = model if model is not None else RecordingModel()
    active_model = model if hasattr(model, "stream") else CompletionStub(model)
    search = search if search is not None else FakeWebSearch()
    api = create_app(
        settings,
        model=active_model,
        objects=fixture_objects(settings),
        search=search,
        identity=identity if login or identity is not None else FakeIdentity(),
        tools=tools,
        embedded_worker=embedded_worker,
    )
    try:
        async with api.router.lifespan_context(api):
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=api), base_url="http://test", timeout=10
            ) as client:
                yield api, client
    finally:
        if hasattr(model, "close"):
            await model.close()


@pytest.fixture
async def harness(tmp_path):
    model, search = RecordingModel(), RecordingSearch()
    async with running_app(tmp_path / "test", model=model, search=search) as (api, client):
        yield api, client, model, search


def headers(user="user-a", key=None):
    result = {"X-Demo-User": user, "Origin": TEST_ORIGIN}
    if key is not None:
        result["Idempotency-Key"] = key
    return result


async def conversation(client, user="user-a"):
    response = await client.post("/conversations", json={}, headers=headers(user))
    assert response.status_code == 201, response.text
    return response.json()["id"]


async def post_message(client, conv, message, request_headers, *, attachment_ids=()):
    return await client.post(
        f"/conversations/{conv}/messages",
        json={"message": message, "attachment_ids": list(attachment_ids)},
        headers=request_headers,
    )


async def message_run_id(client, conv, message_id, request_headers):
    history = await client.get(f"/conversations/{conv}/messages", headers=request_headers)
    assert history.status_code == 200, history.text
    (input_message,) = [item for item in history.json()["messages"] if item["id"] == message_id]
    assert input_message["role"] == "user"
    return input_message["run_id"]


async def submit(
    client, conv, message="搜索 P0 Agent", user="user-a", key=None, *, attachment_ids=()
):
    return await submit_with_headers(
        client, conv, message, headers(user, key), attachment_ids=attachment_ids
    )


async def submit_with_headers(client, conv, message, request_headers, *, attachment_ids=()):
    request_headers = httpx.Headers(request_headers)
    if "Idempotency-Key" not in request_headers:
        request_headers["Idempotency-Key"] = uuid4().hex
    response = await post_message(
        client, conv, message, request_headers, attachment_ids=attachment_ids
    )
    if response.status_code != 202:
        return response
    # Fixtures focused on execution obtain the Run from the committed user's message.
    # API contract tests call post_message and check the actual wire receipt.
    receipt = response.json()
    run_id = await message_run_id(client, conv, receipt["message_id"], request_headers)
    response_headers = httpx.Headers(response.headers)
    response_headers.pop("content-length", None)
    return httpx.Response(
        202, json=receipt | {"run_id": run_id}, headers=response_headers, request=response.request
    )


async def queue_chat(store, conv, message, *, key=None, actor=None):
    receipt = await store.submit_message(actor or auth(), conv, message, key or uuid4().hex, [])
    async with store.engine.connect() as db:
        return await db.scalar(
            sa.select(messages.c.run_id).where(messages.c.id == receipt["message_id"])
        )


async def wait_run(client, run_id, user="user-a"):
    async with asyncio.timeout(10):
        while True:
            response = await client.get(f"/runs/{run_id}", headers=headers(user))
            assert response.status_code == 200, response.text
            run = response.json()
            if run["state"] in TERMINAL_STATES:
                return run
            await asyncio.sleep(0.01)


async def persisted_events(store, run_id, *, actor=None, after=0):
    subject = actor or auth()
    cursor = after
    events = []
    while True:
        page, _ = await store.read_events(subject, run_id, cursor)
        if not page:
            break
        events.extend(page)
        cursor = page[-1]["seq"]
        if len(page) < 100:
            break
    return events


async def wait_persisted_event(
    store,
    run_id,
    predicate,
    *,
    actor=None,
    after=0,
    timeout=10.0,  # noqa: ASYNC109
    interval=0.02,
):
    subject = actor or auth()
    cursor = after
    delay = interval
    async with asyncio.timeout(timeout):
        while True:
            page, state = await store.read_events(subject, run_id, cursor)
            for event in page:
                cursor = event["seq"]
                if predicate(event):
                    return event
            if len(page) == 100:
                delay = interval
                continue
            if state in TERMINAL_STATES:
                raise AssertionError(
                    f"Run {run_id} ended in {state!r} without matching persisted event"
                )
            await asyncio.sleep(delay)
            delay = min(delay * 1.5, 0.2)


async def formal_answer(client, conversation_id, run_id, events):
    (terminal,) = [event for event in events if event["type"] == "run.finished"]
    message_id = terminal["data"].get("message_id")
    if message_id is None:
        assert terminal["data"]["state"] != "succeeded"
        return None
    reply = await client.get(f"/conversations/{conversation_id}/messages", headers=headers())
    assert reply.status_code == 200
    (message,) = [row for row in reply.json()["messages"] if row["id"] == message_id]
    assert message["run_id"] == run_id and message["role"] == "assistant"
    return message


def parse_sse(text):
    return [json.loads(line[6:]) for line in text.splitlines() if line.startswith("data: ")]


def auth(user="user-a"):
    return FakeIdentity().authenticate(user)


async def expire_legacy_lease(store, run_id):
    async with store.transaction() as db:
        await db.execute(
            runs.update()
            .where(runs.c.id == run_id)
            .values(lease_until=sa.func.clock_timestamp(), execution_limits=sa.null())
        )
