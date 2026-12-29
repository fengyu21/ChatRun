"""Frozen report intent, receipts and selected objects. No storage I/O here."""

import hashlib
import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncConnection

from app.contracts import ModelResponse, ToolResult
from app.db.execution import interrupted
from app.db.file_access import MARKDOWN_TYPE
from app.db.file_repository import delete_reports
from app.db.outputs import result_text
from app.db.schema import file_objects, files, steps

Record = Mapping[str, Any]


def report_filename(title: str) -> str:
    title = re.sub(r'[\\/:*?"<>|\x00-\x1f\x7f]', "_", title).strip(" .")
    title = title.removesuffix(".md").strip(" .") or "report"
    return f"{title[:100]}.md"


@dataclass(frozen=True)
class Intent:
    name: str
    size: int
    digest: str

    @classmethod
    def from_content(cls, name: str, content: bytes):
        return cls(name, len(content), hashlib.sha256(content).hexdigest())

    def check(self, row: Record):
        if (
            row["name"],
            row["size_bytes"],
            row["artifact_sha256"],
            row["media_type"],
            row["kind"],
            row["state"],
        ) != (self.name, self.size, self.digest, MARKDOWN_TYPE, "artifact", "staged"):
            raise interrupted()


def report_steps(run_id: str):
    parent = steps.alias("model")
    return (
        sa.select(steps, result_text(), result_text(parent).label("model_output"))
        .outerjoin(
            parent,
            sa.and_(
                parent.c.id == steps.c.parent_step_id,
                parent.c.run_id == steps.c.run_id,
                parent.c.kind == "model",
                parent.c.state == "succeeded",
            ),
        )
        .where(
            steps.c.run_id == run_id, steps.c.kind == "tool", steps.c.tool_name == "create_report"
        )
        .order_by(steps.c.id)
    )


def frozen(step: Record) -> Intent:
    try:
        model = ModelResponse.model_validate_json(step["model_output"])
        index = step["execution"]["index"]
        call = model.tool_calls[index]
        if (
            index < 0
            or call.name != "create_report"
            or call.id != step["tool_call_id"]
            or call.invalid_arguments is not None
        ):
            raise interrupted()
        return Intent.from_content(
            report_filename(call.arguments["title"]), call.arguments["markdown"].encode()
        )
    except (AttributeError, TypeError, ValueError, KeyError, IndexError):
        raise interrupted() from None


def receipt(step: Record) -> str | None:
    if step["state"] != "succeeded":
        raise interrupted()
    try:
        result = ToolResult.model_validate_json(step["output"])
    except ValueError:
        raise interrupted() from None
    if result.name != "create_report" or result.tool_call_id != step["tool_call_id"]:
        raise interrupted()
    payload = result.result
    if "error" in payload or "warning" in payload:
        return None
    fid = payload.get("file_id")
    if (
        not isinstance(fid, str)
        or payload.get("name") != frozen(step).name
        or payload.get("state") != "staged"
    ):
        raise interrupted()
    return fid


@dataclass(frozen=True)
class Selection:
    step_id: str
    file_id: str
    object_id: str
    key: str
    intent: Intent
    receipt_json: str


def selected(step: Record, row: Record | None, obj: Record | None, fid: str) -> Selection:
    intent = frozen(step)
    if (
        not row
        or row["id"] != fid
        or row["step_id"] != step["id"]
        or any(row[k] != step[k] for k in ("tenant_id", "user_id", "run_id"))
    ):
        raise interrupted()
    intent.check(row)
    if (
        not obj
        or obj["file_id"] != fid
        or obj["state"] != "active"
        or obj["size_bytes"] != intent.size
        or obj["sha256"] != intent.digest
    ):
        raise interrupted()
    return Selection(step["id"], fid, obj["id"], obj["storage_key"], intent, step["output"])


async def confirm_step(db: AsyncConnection, run_id: str, step_id: str) -> None:
    """The step update is still uncommitted. Never persist a successful unbacked receipt."""
    step = (await db.execute(report_steps(run_id).where(steps.c.id == step_id))).mappings().one()
    fid = receipt(step)
    row = (
        (await db.execute(sa.select(files).where(files.c.step_id == step_id).with_for_update()))
        .mappings()
        .one_or_none()
    )
    if fid is None:
        if row:
            await delete_reports(db, [row["id"]])
        return
    obj = (
        (
            await db.execute(
                sa.select(file_objects)
                .where(file_objects.c.file_id == fid, file_objects.c.state == "active")
                .with_for_update()
            )
        )
        .mappings()
        .one_or_none()
    )
    selected(step, row, obj, fid)


async def manifest(db: AsyncConnection, run_id: str, *, lock: bool = False):
    query = report_steps(run_id)
    if lock:
        query = query.with_for_update(of=steps)
    tools = (await db.execute(query)).mappings().all()
    expected = {step["id"]: receipt(step) for step in tools}
    query = sa.select(files).where(files.c.run_id == run_id).order_by(files.c.id)
    if lock:
        query = query.with_for_update()
    rows = (await db.execute(query)).mappings().all()
    reports = {row["step_id"]: row for row in rows}
    if any(row["state"] != "staged" or row["step_id"] not in expected for row in rows):
        raise interrupted()
    if rows:
        query = (
            sa.select(file_objects)
            .where(file_objects.c.file_id.in_([row["id"] for row in rows]))
            .order_by(file_objects.c.id)
        )
        if lock:
            query = query.with_for_update()
        active = {
            obj["file_id"]: obj
            for obj in (await db.execute(query)).mappings()
            if obj["state"] == "active"
        }
    else:
        active = {}
    verified = []
    for step in tools:
        if (fid := expected[step["id"]]) is not None:
            verified.append(selected(step, reports.get(step["id"]), active.get(fid), fid))
    leftovers = [row["id"] for row in rows if expected[row["step_id"]] is None]
    publish = [dict(row) for row in rows if row["id"] not in leftovers]
    return verified, publish, leftovers


async def publish_locked(db: AsyncConnection, row: Record) -> None:
    updated = await db.scalar(
        files.update()
        .where(
            files.c.id == row["id"],
            files.c.state == "staged",
            files.c.step_id == row["step_id"],
        )
        .values(state="ready")
        .returning(files.c.id)
    )
    if not updated:
        raise interrupted()
