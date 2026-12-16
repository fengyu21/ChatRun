import os
import subprocess
from dataclasses import replace
from uuid import uuid4

import pytest
from conftest import database_settings

requires_redis = pytest.mark.skipif(
    os.getenv("P04_REDIS_ACCEPTANCE") != "1", reason="Requires isolated Redis"
)


@pytest.fixture(scope="module")
def redis_container():
    name = "p04-test-" + uuid4().hex[:12]
    subprocess.run(
        [
            "docker",
            "run",
            "--detach",
            "--rm",
            "--pull=never",
            "--name",
            name,
            "-p",
            "127.0.0.1::6379",
            "redis:7.4-alpine",
            "redis-server",
            "--save",
            "",
            "--appendonly",
            "no",
        ],
        check=True,
        capture_output=True,
        timeout=30,
    )
    try:
        port = subprocess.check_output(["docker", "port", name, "6379/tcp"], text=True)
        yield name, "redis://" + port.strip() + "/0"
    finally:
        subprocess.run(["docker", "stop", "--time", "2", name], capture_output=True, timeout=15)


async def redis_settings(path, container, **options):
    return replace(
        await database_settings(path),
        redis_url=container[1],
        redis_recheck_interval=0.15,
        degraded_poll_interval=0.2,
        **options,
    )
