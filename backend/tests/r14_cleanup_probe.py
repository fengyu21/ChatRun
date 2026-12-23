"""Synchronize two real cleanup processes after DELETE but before PostgreSQL finalization."""

import asyncio
import os
import sys
from pathlib import Path

import sqlalchemy as sa
from app.config import Settings
from app.db.schema import file_objects
from app.db.store import Store
from app.workspace.cleanup import ObjectCleanup
from app.workspace.objects import open_objects


async def main():
    config = Settings.from_env()
    assert config.database_schema.startswith("test_") and config.s3.bucket.startswith("r14-test-")
    store = Store(config.database_url, config.database_schema)
    gate = Path(os.environ["R14_GATE"])
    name, oid = sys.argv[1:]
    try:
        async with open_objects(config.s3) as client:
            delete = client.delete

            async def pause(key):
                await delete(key)
                (gate / name).touch()
                async with asyncio.timeout(30):
                    while not (gate / "go").exists():  # noqa: ASYNC110
                        await asyncio.sleep(0.025)

            client.delete = pause
            async with store.engine.connect() as db:
                record = (
                    await db.execute(
                        sa.select(file_objects).where(
                            file_objects.c.id == oid, file_objects.c.state == "cleanup"
                        )
                    )
                ).one()
            await ObjectCleanup(store, client)._remove_object(record)
    finally:
        await store.close()


if __name__ == "__main__":
    asyncio.run(main())
