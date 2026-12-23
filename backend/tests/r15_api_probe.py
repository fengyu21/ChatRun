"""Pause selected uploads after verified PUT, before PG publication."""

import asyncio
import json
import os
import sys
from pathlib import Path

import uvicorn
from app.workspace.attempts import Uploads

root = Path(os.environ["P32_PROBE_DIR"])
publish = Uploads.publish_upload


async def pause(self, auth, row, key):
    marker = row["upload_key"]
    if marker in {"operation", "crash"}:
        tmp = root / (marker + ".tmp")
        tmp.write_text(json.dumps(row["id"]))
        tmp.replace(root / (marker + ".json"))
        while not (root / (marker + "-go.json")).exists():  # noqa: ASYNC110
            await asyncio.sleep(0.02)
    await publish(self, auth, row, key)


Uploads.publish_upload = pause
uvicorn.run("app.main:app", host="127.0.0.1", port=int(sys.argv[1]), access_log=False)
