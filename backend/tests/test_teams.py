import asyncio
import json
import os

import httpx
import pytest
import sqlalchemy as sa
from app.db.schema import memberships, team_invitations, workspace_quotas
from conftest import ROOT, database_settings, running_app
from test_auth_sessions import login, register, write_scope
from test_file_upload_http import live_api


async def test_team_invitation_ownership_and_concurrent_acceptance(tmp_path):
    async with running_app(tmp_path, login=True, embedded_worker=False) as (api, alice):
        clients = [
            httpx.AsyncClient(transport=alice._transport, base_url=alice.base_url) for _ in range(2)
        ]
        bob, carol = clients
        try:
            await register(alice, "team-alice")
            a = await login(alice, "team-alice")
            await register(bob, "team-bob")
            b = await login(bob, "team-bob")
            personal_id = b["tenant_id"]
            await register(carol, "team-carol")
            c = await login(carol, "team-carol")
            created = await alice.post(
                "/teams", json={"name": "Paper club"}, headers=write_scope(a)
            )
            assert created.status_code == 201, created.text
            team = created.json()["id"]
            assert (await bob.get("/auth/me")).json() == b
            r = await alice.post("/auth/tenant", json={"tenant_id": team}, headers=write_scope(a))
            a = r.json()
            invite = "/teams/current/invitations"
            for name in ("team-bob", "  TEAM-BOB  "):
                assert (
                    await alice.post(invite, json={"username": name}, headers=write_scope(a))
                ).json() == {"state": "pending"}
            invites = (await bob.get("/team-invitations")).json()["invitations"]
            assert len(invites) == 1 and invites[0]["tenant_id"] == team
            accept = f"/team-invitations/{invites[0]['id']}/accept"
            assert (await carol.get("/team-invitations")).json() == {"invitations": []}
            assert (await carol.post(accept, headers=write_scope(c))).status_code == 404
            assert (
                await bob.post("/auth/tenant", json={"tenant_id": team}, headers=write_scope(b))
            ).status_code == 403
            async with httpx.AsyncClient(
                transport=alice._transport, base_url=alice.base_url
            ) as second:
                await login(second, "team-bob")
                replies = await asyncio.gather(
                    *(client.post(accept, headers=write_scope(b)) for client in (bob, second))
                )
            assert all(
                reply.status_code == 200 and reply.json()["tenant_id"] == team for reply in replies
            )
            b = (
                await bob.post("/auth/tenant", json={"tenant_id": team}, headers=write_scope(b))
            ).json()
            assert (
                await bob.post(invite, json={"username": "team-carol"}, headers=write_scope(b))
            ).status_code == 404
            members = (await bob.get("/teams/current/members?q=team-b")).json()["members"]
            assert members == [{"user_id": b["user_id"], "username": "team-bob"}]
            async with api.state.store.engine.connect() as db:
                assert (
                    await db.scalar(
                        sa.select(sa.func.count())
                        .select_from(memberships)
                        .where(
                            memberships.c.tenant_id == team,
                            memberships.c.user_id == b["user_id"],
                        )
                    )
                    == 1
                )
                assert (
                    await db.scalar(
                        sa.select(sa.func.count())
                        .select_from(team_invitations)
                        .where(
                            team_invitations.c.tenant_id == team,
                        )
                    )
                    == 1
                )
            personal = (
                await bob.post(
                    "/auth/tenant", json={"tenant_id": personal_id}, headers=write_scope(b)
                )
            ).json()
            owner = sa.and_(
                workspace_quotas.c.tenant_id == team, workspace_quotas.c.user_id == b["user_id"]
            )
            async with api.state.store.transaction() as db:
                assert (
                    await db.scalar(
                        sa.select(sa.func.count())
                        .select_from(workspace_quotas)
                        .where(workspace_quotas.c.tenant_id == team)
                    )
                    == 2
                )
                assert (
                    await db.scalar(sa.select(workspace_quotas.c.allocated_bytes).where(owner)) == 0
                )
                await db.execute(workspace_quotas.update().where(owner).values(allocated_bytes=42))
                await db.execute(
                    memberships.update()
                    .where(memberships.c.tenant_id == team, memberships.c.user_id == b["user_id"])
                    .values(status="inactive")
                )
            assert (
                await alice.post(invite, json={"username": "team-bob"}, headers=write_scope(a))
            ).json() == {"state": "pending"}
            pending = (await bob.get("/team-invitations")).json()["invitations"]
            again = f"/team-invitations/{pending[0]['id']}/accept"
            assert (await bob.post(again, headers=write_scope(personal))).status_code == 200
            async with api.state.store.engine.connect() as db:
                assert (
                    await db.scalar(sa.select(workspace_quotas.c.allocated_bytes).where(owner))
                    == 42
                )
        finally:
            await asyncio.gather(*(client.aclose() for client in clients))


@pytest.mark.skipif(os.getenv("P42_BROWSER_ACCEPTANCE") != "1", reason="Requires Chromium")
async def test_team_access_through_browser(tmp_path):
    async with live_api(
        await database_settings(tmp_path), local_frontend=True, login=True, embedded_worker=False
    ) as (_api, client):
        base = str(client.base_url.copy_with(path="/"))
        for username in ("team-alice", "team-bob"):
            await register(client, username, base.rstrip("/"))
        browser = await asyncio.create_subprocess_exec(
            "node",
            str(ROOT / "scripts/browser/team-invitations.mjs"),
            base,
            str(tmp_path),
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        try:
            async with asyncio.timeout(60):
                stdout, stderr = await browser.communicate()
        finally:
            if browser.returncode is None:
                browser.kill()
                await browser.wait()
        assert browser.returncode == 0, stderr.decode("utf-8", errors="replace")
        assert json.loads(stdout)["accepted"] == "team-bob"
