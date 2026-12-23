import asyncio

from sqlalchemy.dialects.postgresql import insert

from app.auth import FakeIdentity
from app.config import Settings
from app.db.schema import memberships, tenants, users
from app.db.store import Store, timestamp


async def seed_identities(store: Store, identities=None):
    identities = identities if identities is not None else FakeIdentity().identities.values()
    async with store.transaction() as db:
        for identity in identities:
            now = timestamp()
            await db.execute(
                insert(users)
                .values(
                    id=identity.user_id,
                    display_name=identity.user_id,
                    created_at=now,
                )
                .on_conflict_do_nothing()
            )
            for tenant_id in identity.membership:
                await db.execute(
                    insert(tenants)
                    .values(
                        id=tenant_id,
                        name=tenant_id,
                        created_at=now,
                    )
                    .on_conflict_do_nothing()
                )
                await db.execute(
                    insert(memberships)
                    .values(
                        tenant_id=tenant_id,
                        user_id=identity.user_id,
                        status="active",
                        created_at=now,
                    )
                    .on_conflict_do_nothing()
                )


async def main():
    settings = Settings.from_env()
    store = Store(settings.database_url, settings.database_schema, execution_settings=settings)
    try:
        await store.check_schema()
        await seed_identities(store)
        print("Seeded development identities: user-a, user-a2, user-b")
    finally:
        await store.close()


if __name__ == "__main__":
    asyncio.run(main())
