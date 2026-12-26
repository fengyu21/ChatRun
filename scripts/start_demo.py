"""Local demo launcher. Run via Start-ChatRun.cmd on Windows."""

import argparse
import asyncio
import json
import os
import signal
import socket
import subprocess
import sys
import threading
import time
import webbrowser
from pathlib import Path
from urllib.request import ProxyHandler, build_opener

ROOT = Path(__file__).resolve().parents[1]
PYTHON = sys.executable


def local_settings():
    from app.config import Settings
    from dotenv import dotenv_values
    from sqlalchemy.engine import make_url

    path = ROOT / ".env.r1"
    if not path.is_file():
        raise RuntimeError("缺少 .env.r1。请按 README 准备独立 R1 环境，原 .env 不参与。")
    values = dotenv_values(path, interpolate=False, encoding="utf-8-sig")
    for key in (
        "DATABASE_URL",
        "POSTGRES_PASSWORD",
        "R11_ACCESS",
        "R11_SECRET",
        "P1_S3_ACCESS_KEY",
        "P1_S3_SECRET_KEY",
    ):
        if not values.get(key) or "<" in values[key]:
            raise RuntimeError(f"请先填写 .env.r1 的 {key}，不要使用模板占位符。")
    for key in list(os.environ):
        if key.startswith(
            (
                "P0",
                "P1_",
                "P2_",
                "P32_",
                "P33_",
                "P41_",
                "P45_",
                "LLM_",
                "OPENAI_",
                "POSTGRES_",
                "R11_",
                "COMPOSE_",
            )
        ) or key in ("DATABASE_URL", "REDIS_PORT", "TAVILY_API_KEY"):
            del os.environ[key]
    os.environ.update({key: val for key, val in values.items() if val is not None})
    os.environ["PYTHON_DOTENV_DISABLED"] = "1"
    os.environ["COMPOSE_DISABLE_ENV_FILE"] = "1"
    settings = Settings.from_env()
    database = make_url(settings.database_url)
    s3 = settings.s3
    if (
        values.get("COMPOSE_PROJECT_NAME") != "chatrun-r1"
        or values.get("POSTGRES_DB") != "chatrun_r1"
        or database.database != "chatrun_r1"
        or database.drivername != "postgresql+asyncpg"
        or database.host != "127.0.0.1"
        or database.query
        or not database.password
        or "<" in database.password
        or database.port != int(values["POSTGRES_PORT"])
        or database.port == 5432
        or settings.database_schema != "public"
        or settings.file_root != Path("data/r1")
        or settings.redis_prefix != "chatrun_r1"
        or settings.redis_url != f"redis://127.0.0.1:{int(values['REDIS_PORT'])}/0"
        or int(values["REDIS_PORT"]) == 6379
        or not s3
        or s3.bucket != "chatrun-r1"
        or s3.prefix != "r1/"
        or s3.endpoint != f"http://127.0.0.1:{int(values['R11_PORT'])}"
        or "<" in s3.access_key
        or "<" in s3.secret_key
    ):
        raise RuntimeError("仅支持独立的本机 chatrun-r1 配置，请核对 .env.r1。")
    return settings


def check_config(settings, port):
    values = (settings.model_name, settings.model_api_key, settings.model_base_url)
    if any(not value or value.startswith("<") for value in values):
        raise RuntimeError(
            "请先填写 .env.r1 中的 OPENAI_MODEL、OPENAI_API_KEY 和 OPENAI_BASE_URL。"
        )
    if settings.auth_cookie_secure:
        raise RuntimeError("当前 Cookie 要求 HTTPS，请使用 HTTPS 部署入口。")
    origin = f"http://127.0.0.1:{port}"
    if origin not in settings.auth_origins:
        os.environ["P41_PUBLIC_ORIGINS"] = ",".join((*settings.auth_origins, origin))
    with socket.socket() as sock:
        if os.name == "nt":
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
        try:
            sock.bind(("127.0.0.1", port))
        except OSError as exc:
            raise RuntimeError(
                f"端口 {port} 被占用或不可用。请检查已有服务，或运行 Start-ChatRun.cmd --port 8010"
            ) from exc
    return origin


async def create_bucket(
    settings,
    *,
    total_timeout: float = 15.0,
    call_timeout: float = 3.0,
    retry_delay: float = 0.5,
    client_factory=None,
):
    from aiobotocore.config import AioConfig
    from aiobotocore.session import get_session
    from botocore.exceptions import (
        ClientError,
        ConnectionClosedError,
        ConnectTimeoutError,
        EndpointConnectionError,
        HTTPClientError,
        ReadTimeoutError,
    )

    transient_transport_errors = (
        EndpointConnectionError,
        ConnectTimeoutError,
        ReadTimeoutError,
        ConnectionClosedError,
        HTTPClientError,
        TimeoutError,
        OSError,
    )

    config = settings.s3
    if config is None:
        raise RuntimeError("缺少 S3 对象存储配置，无法创建桶。")

    def error_details(exc: ClientError) -> tuple[str, int]:
        response = exc.response or {}
        code = str(response.get("Error", {}).get("Code", ""))
        status = int(response.get("ResponseMetadata", {}).get("HTTPStatusCode") or 0)
        return code, status

    def is_transient_client_error(exc: ClientError) -> bool:
        code, status = error_details(exc)
        return status in {500, 502, 503, 504} or code in {
            "InternalError",
            "ServiceUnavailable",
            "SlowDown",
            "RequestTimeout",
        }

    if client_factory is None:
        def client_factory():
            return get_session().create_client(
                "s3",
                endpoint_url=config.endpoint,
                region_name=config.region,
                aws_access_key_id=config.access_key,
                aws_secret_access_key=config.secret_key,
                config=AioConfig(
                    proxies={},
                    connect_timeout=min(config.connect_timeout, call_timeout),
                    read_timeout=min(config.read_timeout, call_timeout),
                    retries={"total_max_attempts": 1},
                    s3={"addressing_style": "path"},
                ),
            )

    deadline = time.monotonic() + total_timeout

    async def call_bounded(coro_fn):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("Bucket initialization timed out")
        async with asyncio.timeout(min(call_timeout, remaining)):
            return await coro_fn()

    async def sleep_retry() -> None:
        await asyncio.sleep(min(retry_delay, max(0.0, deadline - time.monotonic())))

    async with client_factory() as client:
        while True:
            try:
                await call_bounded(lambda: client.create_bucket(Bucket=config.bucket))
                print("已创建本地私有桶。")
                return
            except ClientError as exc:
                code, status = error_details(exc)
                if code == "BucketAlreadyOwnedByYou":
                    try:
                        await call_bounded(lambda: client.head_bucket(Bucket=config.bucket))
                    except ClientError as head_exc:
                        head_code, head_status = error_details(head_exc)
                        if is_transient_client_error(head_exc):
                            if time.monotonic() >= deadline:
                                raise RuntimeError(
                                    "对象存储暂不可用，已有桶校验超时，请检查 s3 容器状态。"
                                ) from head_exc
                            await sleep_retry()
                            continue
                        raise RuntimeError(
                            f"已有桶 {config.bucket} 不可访问或归属不匹配"
                            f"（{head_code or head_status}），已取消操作且未修改已有桶。"
                        ) from head_exc
                    except transient_transport_errors as head_exc:
                        if time.monotonic() >= deadline:
                            raise RuntimeError(
                                "对象存储暂不可用，已有桶校验超时，请检查 s3 容器状态。"
                            ) from head_exc
                        await sleep_retry()
                        continue
                    print("本地私有桶已存在且可访问。")
                    return
                if is_transient_client_error(exc):
                    if time.monotonic() >= deadline:
                        raise RuntimeError(
                            "对象存储在限定时间内未就绪，建桶失败，请检查 s3 容器日志。"
                        ) from exc
                    await sleep_retry()
                    continue
                raise RuntimeError(
                    f"创建本地桶失败（{code or status}），请核对 .env.r1 凭据与桶配置。"
                ) from exc
            except transient_transport_errors as exc:
                if time.monotonic() >= deadline:
                    raise RuntimeError(
                        "对象存储在限定时间内未就绪，建桶失败，请检查 s3 容器日志。"
                    ) from exc
                await sleep_retry()


async def dependencies(settings):
    from app.db.schema import database_engine
    from app.workspace.orphans import primary

    print("[1/4] 启动已有的独立 R1 容器…")
    await asyncio.to_thread(
        subprocess.run,
        [
            "docker",
            "compose",
            "-f",
            "compose.yaml",
            "--env-file",
            ".env.r1",
            "-p",
            "chatrun-r1",
            "--profile",
            "s3",
            "start",
            "db",
            "redis",
            "s3",
        ],
        check=True,
        timeout=120,
    )
    print("[2/4] 只读核对主库版本…")
    engine = database_engine(settings.database_url, settings.database_schema)
    try:
        for attempt in range(30):
            try:
                async with primary(engine):
                    return
            except RuntimeError:
                break
            except Exception:
                if attempt < 29:
                    await asyncio.sleep(0.5)
        raise RuntimeError("独立库不可用或版本不符。请核对首次初始化步骤，启动器不会迁移数据库。")
    finally:
        await engine.dispose()


def stop(children, grace):
    for child in children:
        if child.poll() is None:
            try:
                if os.name == "nt":
                    child.send_signal(signal.CTRL_BREAK_EVENT)
                else:
                    child.terminate()
            except OSError:
                child.terminate()
    for child in children:
        try:
            child.wait(timeout=grace + 10)
        except subprocess.TimeoutExpired:
            child.kill()
            child.wait()


def serve(settings, origin, port, open_browser):
    children = []
    flags = subprocess.CREATE_NEW_PROCESS_GROUP if os.name == "nt" else 0

    def start(*args, **kwargs):
        role = "api" if args[0] == "uvicorn" else "worker"
        env = os.environ | {"P1_FILE_ROOT": str(ROOT / settings.file_root / role)}
        child = subprocess.Popen(
            [PYTHON, "-u", "-m", *args], creationflags=flags, env=env, **kwargs
        )
        children.append(child)
        return child

    def check_running():
        for name, child in zip(("API", "Worker"), children, strict=False):
            if child.poll() is not None:
                raise RuntimeError(f"{name} 已退出，请检查上方日志。")

    try:
        print("[3/4] 启动 API 和页面…")
        start(
            "uvicorn",
            "app.main:local_app",
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--no-proxy-headers",
        )
        http = build_opener(ProxyHandler({}))
        deadline = time.monotonic() + 45
        while time.monotonic() < deadline:
            check_running()
            try:
                with http.open(
                    origin + "/api/readyz",
                    timeout=max(
                        settings.s3_probe_timeout,
                        settings.worker_db_timeout,
                        settings.redis_timeout,
                    )
                    + 2,
                ) as response:
                    status = json.load(response)
                if status.get("postgres") == "ok":
                    break
            except OSError:
                pass
            time.sleep(0.3)
        else:
            raise RuntimeError("API 未能在 45 秒内就绪。")

        print("[4/4] 启动独立 Worker…")
        ready = threading.Event()
        worker = start(
            "app.worker",
            stderr=subprocess.STDOUT,
            stdout=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            errors="replace",
        )

        def relay():
            for line in worker.stdout:
                print(line, end="")
                if "Worker started worker_id=" in line:
                    ready.set()

        threading.Thread(target=relay, daemon=True).start()
        deadline = time.monotonic() + 30
        while not ready.wait(0.2):
            check_running()
            if time.monotonic() > deadline:
                raise RuntimeError("Worker 启动超时。")
        check_running()
        print(f"ChatRun 已就绪  {origin}/  |  Redis {status['redis']} | S3 {status['s3']}")
        print("保持此窗口开启。按 Ctrl+C 停止 API 和 Worker，保留数据库和 Redis。")
        if open_browser:
            webbrowser.open(origin + "/")
        while True:
            check_running()
            time.sleep(0.5)
    finally:
        stop(children, settings.shutdown_timeout)


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--no-browser", action="store_true")
    parser.add_argument("--create-bucket", action="store_true")
    args = parser.parse_args()
    if not 1 <= args.port <= 65535:
        parser.error("端口范围为 1 到 65535")
    if hasattr(signal, "SIGBREAK"):
        signal.signal(signal.SIGBREAK, signal.default_int_handler)
    os.chdir(ROOT)
    sys.path.insert(0, str(ROOT / "backend"))
    os.environ["PYTHONPATH"] = str(ROOT / "backend")
    os.environ["PYTHONIOENCODING"] = "utf-8"
    settings = local_settings()
    if args.create_bucket:
        asyncio.run(create_bucket(settings))
        return
    origin = check_config(settings, args.port)
    asyncio.run(dependencies(settings))
    serve(settings, origin, args.port, not args.no_browser)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("已停止启动器。")
    except RuntimeError as exc:
        sys.exit(f"启动失败：{exc}")
    except Exception:
        sys.exit("启动失败，请核对 .env.r1 和独立服务状态。")
