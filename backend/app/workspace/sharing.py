from typing import Literal

import sqlalchemy as sa
from fastapi import Request, Response
from pydantic import model_validator
from sqlalchemy.dialects.postgresql import insert

from app.auth import active_member
from app.contracts import StrictModel
from app.db.authorization_audit import request_audit_id, write_request_event
from app.db.file_access import shareable_pdf
from app.db.schema import file_read_grants, files, login_credentials
from app.db.store import ResourceNotFound, new_id


class GrantRequest(StrictModel):
    kind: Literal["member", "tenant"]
    recipient_user_id: str | None = None

    @model_validator(mode="after")
    def validate_recipient(self):
        if self.kind == "member" and not self.recipient_user_id:
            raise ValueError("Member grants require a recipient")
        if self.kind == "tenant" and self.recipient_user_id is not None:
            raise ValueError("Team grants do not take a recipient")
        return self


class FileSharing:
    def __init__(self, store):
        self.store = store

    async def _owned_pdf(self, db, auth, file_id, *, lock=False):
        await self.store._active_membership(db, auth, lock=lock)
        query = sa.select(files).where(
            files.c.id == file_id,
            self.store._scope(files, auth),
            files.c.state == "ready",
            shareable_pdf(),
        )
        if lock:
            query = query.with_for_update()
        return self.store._resource((await db.execute(query)).mappings().first(), auth)

    async def list(self, auth, file_id):
        async with self.store.engine.connect() as db:
            await self._owned_pdf(db, auth, file_id)
            g = file_read_grants
            query = (
                sa.select(g.c.id, g.c.kind, g.c.recipient_user_id, login_credentials.c.username)
                .select_from(
                    g.outerjoin(
                        login_credentials, login_credentials.c.user_id == g.c.recipient_user_id
                    ),
                )
                .where(g.c.file_id == file_id, self.store._scope(g, auth))
                .order_by(g.c.kind, login_credentials.c.username, g.c.id)
            )
            return [dict(row) for row in (await db.execute(query)).mappings()]

    async def grant(self, auth, file_id, body, request_id=None):
        async with self.store.transaction() as db:
            await self._owned_pdf(db, auth, file_id, lock=True)
            if body.kind == "member" and not await db.scalar(
                sa.select(1).where(
                    active_member(auth.tenant_id, body.recipient_user_id),
                )
            ):
                raise ResourceNotFound()
            changed = await db.execute(
                insert(file_read_grants)
                .values(
                    id=new_id("grant"),
                    file_id=file_id,
                    tenant_id=auth.tenant_id,
                    user_id=auth.user_id,
                    kind=body.kind,
                    recipient_user_id=body.recipient_user_id,
                )
                .on_conflict_do_nothing()
                .returning(file_read_grants)
            )
            row = changed.mappings().first()
            if row is not None:
                await self._audit(db, row, "grant", request_id or request_audit_id())

    async def revoke(self, auth, file_id, grant_id=None, *, request_id=None):
        async with self.store.transaction() as db:
            await self._owned_pdf(db, auth, file_id, lock=True)
            query = file_read_grants.delete().where(
                file_read_grants.c.file_id == file_id,
                self.store._scope(file_read_grants, auth),
            )
            if grant_id is not None:
                query = query.where(file_read_grants.c.id == grant_id)
            removed = await db.execute(query.returning(file_read_grants))
            identifier = request_id or request_audit_id()
            for row in removed.mappings():
                await self._audit(db, row, "revoke", identifier)

    @staticmethod
    async def _audit(db, grant, action, request_id):
        await write_request_event(
            db,
            grant,
            action=action,
            resource_type="file",
            resource_id=grant["file_id"],
            result="changed",
            reason=grant["kind"],
            owner_user_id=grant["user_id"],
            change_id=grant["id"],
            target_user_id=grant["recipient_user_id"],
            request_id=request_id,
        )


def register_file_sharing_routes(api, Auth):
    @api.get("/files/{file_id}")
    async def details(request: Request, file_id: str, auth: Auth):
        return await request.app.state.store.workspace.file_details(auth, file_id)

    @api.get("/files/{file_id}/grants")
    async def grants(request: Request, file_id: str, auth: Auth):
        return {"grants": await FileSharing(request.app.state.store).list(auth, file_id)}

    @api.put("/files/{file_id}/grants", status_code=204, response_class=Response)
    async def grant(request: Request, file_id: str, body: GrantRequest, auth: Auth):
        await FileSharing(request.app.state.store).grant(
            auth, file_id, body, request_audit_id(request)
        )

    @api.delete("/files/{file_id}/grants/{grant_id}", status_code=204, response_class=Response)
    async def revoke(request: Request, file_id: str, grant_id: str, auth: Auth):
        await FileSharing(request.app.state.store).revoke(
            auth, file_id, grant_id, request_id=request_audit_id(request)
        )

    @api.delete("/files/{file_id}/grants", status_code=204, response_class=Response)
    async def restore_private(request: Request, file_id: str, auth: Auth):
        await FileSharing(request.app.state.store).revoke(
            auth, file_id, request_id=request_audit_id(request)
        )
