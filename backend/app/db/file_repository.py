"""Attachment queries. The caller owns the transaction and lock order."""

from collections.abc import Collection, Mapping
from typing import Any

import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import aggregate_order_by, insert
from sqlalchemy.ext.asyncio import AsyncConnection

from app.auth import AuthContext
from app.db.file_access import (
    attachable_document,
    readable_file,
    run_attachment,
    shareable_pdf,
    staged_report,
)
from app.db.resources import AttachmentUnavailable, owner_scope
from app.db.schema import (
    file_objects,
    files,
    message_files,
    messages,
    run_files,
    runs,
    task_files,
    task_proposals,
    tasks,
)

_REFERENCE_COLUMNS = {message_files: "message_id", run_files: "run_id", task_files: "task_id"}
Record = Mapping[str, Any]
FileRow = dict[str, Any]
FILE_SUMMARY_FIELDS = ("id", "name", "media_type", "size_bytes", "kind", "run_id")


def file_summary(row: Record) -> FileRow:
    return {key: row.get(key) for key in FILE_SUMMARY_FIELDS}


async def artifacts(
    db: AsyncConnection, auth: AuthContext, run_ids: Collection[str]
) -> dict[str, list[FileRow]]:
    products = {}
    rows = (
        await db.execute(
            sa.select(*(files.c[key] for key in FILE_SUMMARY_FIELDS))
            .where(
                owner_scope(files, auth),
                files.c.state == "ready",
                files.c.run_id.in_(run_ids),
            )
            .order_by(files.c.created_at, files.c.id)
        )
    ).mappings()
    for row in rows:
        products.setdefault(row["run_id"], []).append(file_summary(row))
    return products


async def resolve_files(
    db: AsyncConnection, auth: AuthContext, ids: Collection[str], *, check_membership: bool = True
) -> list[FileRow]:
    if not ids:
        return []
    rows = (
        await db.execute(
            sa.select(files).where(
                readable_file(auth, check_membership=check_membership),
                attachable_document(),
                files.c.id.in_(ids),
            )
        )
    ).mappings()
    by_id = {row["id"]: row for row in rows}
    if missing := set(ids) - by_id.keys():
        raise AttachmentUnavailable(missing)
    return [dict(by_id[file_id]) for file_id in dict.fromkeys(ids)]


async def snapshot_files(
    db: AsyncConnection,
    owner: Record,
    table: sa.Table,
    parent_id: str,
    file_ids: Collection[str],
    *,
    keep_existing: bool = False,
    scheduled: bool = False,
) -> None:
    if file_ids:
        # Serialize new references with deletion of the source conversation.
        eligible = sa.and_(files.c.state == "ready", files.c.tenant_id == owner["tenant_id"])
        if scheduled:
            # Only the immutable Run snapshot retains unavailable IDs. Never grant
            # a Run reference to a document that is inaccessible at enqueue time.
            auth = AuthContext(owner["user_id"], owner["tenant_id"], (owner["tenant_id"],))
            eligible = sa.and_(readable_file(auth), attachable_document())
        ready = set(
            await db.scalars(
                sa.select(files.c.id)
                .where(files.c.id.in_(file_ids), eligible)
                .order_by(files.c.id)
                .with_for_update(read=True, key_share=True)
            )
        )
        if scheduled:
            if not ready:
                return
            file_ids = sorted(ready)
        elif missing := set(file_ids) - ready:
            raise AttachmentUnavailable(missing)
        parent_column = _REFERENCE_COLUMNS[table]
        statement = insert(table).on_conflict_do_nothing() if keep_existing else table.insert()
        await db.execute(
            statement,
            [
                {key: owner[key] for key in ("tenant_id", "user_id", "conversation_id")}
                | {"file_id": file_id, parent_column: parent_id}
                for file_id in file_ids
            ],
        )


async def inherited_chat_files(db: AsyncConnection, run: Record) -> list[FileRow]:
    auth = AuthContext(run["user_id"], run["tenant_id"], (run["tenant_id"],))
    conv = run["conversation_id"]
    already_attached = sa.select(run_files.c.file_id).where(run_files.c.run_id == run["id"])
    inherited = (
        sa.select(message_files.c.file_id)
        .join(
            messages,
            messages.c.id == message_files.c.message_id,
        )
        .where(
            owner_scope(messages, auth),
            messages.c.conversation_id == conv,
            messages.c.history_seq <= run["history_cutoff"],
        )
    )
    dedicated = dedicated_task_ids(auth, conv)
    confirmed = sa.select(task_files.c.file_id).where(
        owner_scope(task_files, auth),
        task_files.c.task_id.in_(dedicated),
    )
    completed = (
        sa.select(run_files.c.file_id)
        .join(runs, runs.c.id == run_files.c.run_id)
        .join(
            messages,
            sa.and_(messages.c.run_id == runs.c.id, messages.c.role == "assistant"),
        )
        .where(
            owner_scope(run_files, auth),
            runs.c.task_id.in_(dedicated),
            runs.c.state == "succeeded",
            messages.c.history_seq <= run["history_cutoff"],
        )
    )
    matching = inherited.union_all(confirmed, completed)
    return [
        dict(row)
        for row in (
            await db.execute(
                sa.select(files).where(
                    readable_file(auth, check_membership=False),
                    shareable_pdf(),
                    files.c.id.in_(matching),
                    files.c.id.not_in(already_attached),
                )
            )
        ).mappings()
    ]


async def lock_file_refs(db: AsyncConnection, auth: AuthContext, file_ids: Collection[str]) -> None:
    if file_ids:
        await db.execute(
            sa.select(files.c.id)
            .where(files.c.id.in_(file_ids), readable_file(auth, check_membership=False))
            .order_by(files.c.id)
            .with_for_update(read=True)
        )


def dedicated_task_ids(auth: AuthContext, conversation_id: str) -> sa.Select:
    return sa.select(task_proposals.c.result["task_id"].astext).where(
        owner_scope(task_proposals, auth),
        task_proposals.c.status == "confirmed",
        task_proposals.c.result["conversation_id"].astext == conversation_id,
    )


async def message_attachments(
    db: AsyncConnection, auth: AuthContext, conversation_id: str, ids: Collection[str]
) -> list[tuple[str, str]]:
    return [
        tuple(row)
        for row in (
            await db.execute(
                sa.select(message_files.c.message_id, files.c.id)
                .join(files, files.c.id == message_files.c.file_id)
                .where(
                    message_files.c.conversation_id == conversation_id,
                    owner_scope(message_files, auth),
                    message_files.c.message_id.in_(ids),
                    readable_file(auth),
                )
                .order_by(files.c.created_at, files.c.id)
            )
        ).all()
    ]


def legacy_task_attachment_ids():
    return (
        sa.select(sa.func.jsonb_agg(aggregate_order_by(task_files.c.file_id, task_files.c.file_id)))
        .where(
            task_files.c.task_id == tasks.c.id,
            task_files.c.tenant_id == tasks.c.tenant_id,
            task_files.c.user_id == tasks.c.user_id,
        )
        .correlate(tasks)
        .scalar_subquery()
    )


async def detach_conversation(
    db: AsyncConnection, auth: AuthContext, conversation_id: str, run_ids: sa.Select
) -> list[str]:
    source_files = sa.and_(owner_scope(files, auth), files.c.run_id.in_(run_ids))
    report_ids = list(
        await db.scalars(
            sa.select(files.c.id).where(source_files).order_by(files.c.id).with_for_update()
        )
    )
    if report_ids:
        # Legacy direct schedules only stored task_files. Preserve the whole selection
        # before removing any links, in the same reference-before-task lock order as edits.
        affected = (
            sa.select(task_files.c.task_id)
            .where(
                owner_scope(task_files, auth),
                task_files.c.conversation_id != conversation_id,
                task_files.c.file_id.in_(report_ids),
            )
            .order_by(task_files.c.task_id, task_files.c.file_id)
            .with_for_update()
        )
        await db.execute(
            tasks.update()
            .where(
                owner_scope(tasks, auth), tasks.c.attachment_ids.is_(None), tasks.c.id.in_(affected)
            )
            .values(attachment_ids=legacy_task_attachment_ids())
        )
    for refs in (message_files, run_files, task_files):
        # 本会话的引用及其他会话对本会话报告的引用都随删除解除。
        await db.execute(
            refs.delete().where(
                owner_scope(refs, auth),
                sa.or_(
                    refs.c.conversation_id == conversation_id,
                    refs.c.file_id.in_(report_ids),
                ),
            )
        )
    await delete_reports(db, report_ids)
    return report_ids


async def pending_attachments(
    db: AsyncConnection, auth: AuthContext, pending: list[FileRow]
) -> dict[str, list[FileRow]]:
    refs = {message["id"]: [] for message in pending}
    if refs:
        read = (
            sa.select(files, message_files.c.message_id)
            .join(
                message_files,
                message_files.c.file_id == files.c.id,
            )
            .where(
                owner_scope(message_files, auth),
                message_files.c.message_id.in_(refs),
                readable_file(auth, check_membership=False),
                attachable_document(),
            )
        )
        for row in (await db.execute(read)).mappings():
            refs[row["message_id"]].append(dict(row))
    return refs


async def run_documents(
    db: AsyncConnection, run: Record, *, check_membership: bool = True
) -> list[FileRow]:
    auth = AuthContext(run["user_id"], run["tenant_id"], (run["tenant_id"],))
    query = (
        sa.select(files)
        .where(
            sa.or_(
                sa.and_(
                    run_attachment(auth, run["id"]),
                    readable_file(auth, check_membership=check_membership),
                    attachable_document(),
                ),
                staged_report(auth, run["id"], check_membership=check_membership),
            )
        )
        .order_by(files.c.created_at.desc(), files.c.id)
    )
    return [dict(row) for row in (await db.execute(query)).mappings()]


async def run_inputs(
    db: AsyncConnection,
    auth: AuthContext,
    run_id: str,
) -> list[FileRow]:
    query = (
        sa.select(files)
        .join(run_files, files.c.id == run_files.c.file_id)
        .where(
            run_files.c.run_id == run_id,
            owner_scope(run_files, auth),
            readable_file(auth),
            attachable_document(),
        )
        .order_by(files.c.created_at.desc(), files.c.id)
    )
    return [dict(row) for row in (await db.execute(query)).mappings()]


def has_staged_report(run_id: str) -> sa.ColumnElement[bool]:
    return sa.exists().where(files.c.run_id == run_id, files.c.state == "staged")


async def lock_staged_reports(db: AsyncConnection, run_id: str) -> list[FileRow]:
    query = (
        sa.select(files)
        .where(files.c.run_id == run_id, files.c.state == "staged")
        .order_by(files.c.id)
        .with_for_update()
    )
    return [dict(row) for row in (await db.execute(query)).mappings()]


async def discard_run_reports(db: AsyncConnection, run_id: str) -> None:
    rows = await lock_staged_reports(db, run_id)
    await delete_reports(db, [row["id"] for row in rows])


async def delete_reports(db: AsyncConnection, ids: Collection[str]) -> None:
    """Caller owns the file locks. Keep logical billing evidence until final DELETE."""
    if not ids:
        return
    await db.execute(
        sa.select(file_objects.c.id)
        .where(file_objects.c.file_id.in_(ids))
        .order_by(file_objects.c.id)
        .with_for_update()
    )
    await db.execute(
        file_objects.update().where(file_objects.c.file_id.in_(ids)).values(state="cleanup")
    )
    deleted = await db.scalars(
        files.update()
        .where(
            files.c.id.in_(ids), files.c.kind == "artifact", files.c.state.in_(("staged", "ready"))
        )
        .values(state="deleted", run_id=None, step_id=None)
        .returning(files.c.id)
    )
    if set(deleted) != set(ids):
        raise RuntimeError("Report changed under lock")
