from typing import Annotated

import sqlalchemy as sa
from fastapi import Query, Request
from pydantic import StringConstraints
from sqlalchemy.dialects.postgresql import insert

from app.accounts import normalize_username
from app.auth import active_member
from app.contracts import StrictModel
from app.db.authorization_audit import request_audit_id, write_request_event
from app.db.schema import login_credentials, memberships, team_invitations, tenants
from app.db.store import ResourceNotFound, new_id, timestamp


class TeamCreate(StrictModel):
    name: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=100)]


class InvitationCreate(StrictModel):
    username: Annotated[str, StringConstraints(min_length=1, max_length=128)]


class Teams:
    def __init__(self, store):
        self.store = store

    async def create(self, auth, name, request_id=None):
        team = {"id": new_id("tenant"), "name": name}
        now = timestamp()
        async with self.store.transaction() as db:
            await self.store._active_membership(db, auth, lock=True)
            await db.execute(
                tenants.insert().values(**team, created_by=auth.user_id, created_at=now)
            )
            await db.execute(
                memberships.insert().values(
                    tenant_id=team["id"],
                    user_id=auth.user_id,
                    status="active",
                    created_at=now,
                )
            )
            await write_request_event(
                db,
                {"tenant_id": team["id"], "user_id": auth.user_id},
                action="member_activate",
                resource_type="membership",
                resource_id=auth.user_id,
                result="changed",
                reason="team_created",
                target_user_id=auth.user_id,
                request_id=request_id or request_audit_id(),
            )
        return team

    async def current(self, auth):
        async with self.store.engine.connect() as db:
            await self.store._active_membership(db, auth)
            team = (
                (await db.execute(sa.select(tenants).where(tenants.c.id == auth.tenant_id)))
                .mappings()
                .one()
            )
        return {
            "id": team["id"],
            "name": team["name"],
            "can_invite": team["created_by"] == auth.user_id,
        }

    async def members(self, auth, term):
        async with self.store.engine.connect() as db:
            await self.store._active_membership(db, auth)
            result = await db.execute(
                sa.select(login_credentials.c.user_id, login_credentials.c.username)
                .select_from(
                    memberships.join(
                        login_credentials, login_credentials.c.user_id == memberships.c.user_id
                    )
                )
                .where(
                    memberships.c.tenant_id == auth.tenant_id,
                    memberships.c.status == "active",
                    login_credentials.c.username.contains(term.casefold(), autoescape=True),
                )
                .order_by(login_credentials.c.username)
                .limit(30)
            )
            return [dict(row) for row in result.mappings()]

    async def invite(self, auth, username):
        normalized = normalize_username(username)
        async with self.store.transaction() as db:
            await self.store._active_membership(db, auth, lock=True)
            creator = await db.scalar(
                sa.select(tenants.c.created_by)
                .where(
                    tenants.c.id == auth.tenant_id,
                )
                .with_for_update(key_share=True)
            )
            self.store._resource({"tenant_id": auth.tenant_id, "user_id": creator}, auth)
            recipient = await db.scalar(
                sa.select(login_credentials.c.user_id).where(
                    login_credentials.c.username == normalized,
                )
            )
            if recipient is None:
                raise ResourceNotFound()
            if await db.scalar(
                sa.select(sa.exists().where(active_member(auth.tenant_id, recipient)))
            ):
                return {"state": "member"}
            pending = team_invitations.c.accepted_at.is_(None)
            await db.execute(
                insert(team_invitations)
                .values(
                    id=new_id("invite"),
                    tenant_id=auth.tenant_id,
                    user_id=auth.user_id,
                    recipient_user_id=recipient,
                    created_at=sa.func.clock_timestamp(),
                )
                .on_conflict_do_nothing(
                    index_elements=[
                        team_invitations.c.tenant_id,
                        team_invitations.c.recipient_user_id,
                    ],
                    index_where=pending,
                )
            )
            return {"state": "pending"}

    async def incoming(self, auth):
        async with self.store.engine.connect() as db:
            await self.store._active_membership(db, auth)
            query = (
                sa.select(
                    team_invitations.c.id,
                    team_invitations.c.tenant_id,
                    tenants.c.name.label("team_name"),
                    login_credentials.c.username.label("inviter"),
                )
                .select_from(
                    team_invitations.join(tenants).join(
                        login_credentials,
                        login_credentials.c.user_id == team_invitations.c.user_id,
                    )
                )
                .where(
                    team_invitations.c.recipient_user_id == auth.user_id,
                    team_invitations.c.accepted_at.is_(None),
                )
                .order_by(team_invitations.c.created_at, team_invitations.c.id)
            )
            return [dict(row) for row in (await db.execute(query)).mappings()]

    async def accept(self, auth, invitation_id, request_id=None):
        async with self.store.transaction() as db:
            await self.store._active_membership(db, auth, lock=True)
            owned = sa.select(team_invitations).where(
                team_invitations.c.id == invitation_id,
                team_invitations.c.recipient_user_id == auth.user_id,
            )
            tenant = await db.scalar(owned.with_only_columns(team_invitations.c.tenant_id))
            if tenant is None:
                raise ResourceNotFound()
            await db.execute(
                sa.select(tenants.c.id)
                .where(tenants.c.id == tenant)
                .with_for_update(key_share=True)
            )
            invitation = (await db.execute(owned.with_for_update())).mappings().one()
            if invitation["accepted_at"] is None:
                activated = await db.scalar(
                    insert(memberships)
                    .values(
                        tenant_id=invitation["tenant_id"],
                        user_id=auth.user_id,
                        status="active",
                        created_at=timestamp(),
                    )
                    .on_conflict_do_update(
                        index_elements=[memberships.c.tenant_id, memberships.c.user_id],
                        set_={"status": "active"},
                        where=memberships.c.status != "active",
                    )
                    .returning(memberships.c.user_id)
                )
                await db.execute(
                    team_invitations.update()
                    .where(team_invitations.c.id == invitation_id)
                    .values(accepted_at=sa.func.clock_timestamp())
                )
                await write_request_event(
                    db,
                    {"tenant_id": tenant, "user_id": auth.user_id},
                    action="invite_accept",
                    resource_type="membership",
                    resource_id=auth.user_id,
                    result="changed",
                    reason="membership_activated" if activated else "already_active",
                    change_id=invitation_id,
                    target_user_id=auth.user_id,
                    request_id=request_id or request_audit_id(),
                )
            return {"tenant_id": invitation["tenant_id"]}


def register_team_routes(api, Auth):
    def teams(request):
        return Teams(request.app.state.store)

    @api.post("/teams", status_code=201)
    async def create(request: Request, body: TeamCreate, auth: Auth):
        return await teams(request).create(auth, body.name, request_audit_id(request))

    @api.get("/teams/current")
    async def current(request: Request, auth: Auth):
        return await teams(request).current(auth)

    @api.get("/teams/current/members")
    async def members(request: Request, auth: Auth, q: Annotated[str, Query(max_length=64)] = ""):
        return {"members": await teams(request).members(auth, q.strip())}

    @api.post("/teams/current/invitations")
    async def invite(request: Request, body: InvitationCreate, auth: Auth):
        return await teams(request).invite(auth, body.username)

    @api.get("/team-invitations")
    async def incoming(request: Request, auth: Auth):
        return {"invitations": await teams(request).incoming(auth)}

    @api.post("/team-invitations/{invitation_id}/accept")
    async def accept(request: Request, invitation_id: str, auth: Auth):
        return await teams(request).accept(auth, invitation_id, request_audit_id(request))
