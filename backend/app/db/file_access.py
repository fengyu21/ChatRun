import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB

from app.auth import active_member
from app.db.schema import file_objects, file_read_grants, files, run_files, steps

PDF_TYPE = "application/pdf"
MARKDOWN_TYPE = "text/markdown"


def shareable_pdf():
    return sa.and_(files.c.kind == "upload", files.c.media_type == PDF_TYPE)


def attachable_document(*, reports=True):
    if not reports:
        return shareable_pdf()
    return sa.or_(shareable_pdf(), _report_artifact())


def allows_report_attachments(run):
    # 旧版计划的 Run 快照没有新版任务的 title。
    snapshot = run["task_snapshot"]
    return run["trigger"] == "message" or (
        run["trigger"] == "schedule" and snapshot is not None and "title" not in snapshot
    )


def _report_artifact():
    return sa.and_(files.c.kind == "artifact", files.c.media_type == MARKDOWN_TYPE)


def run_attachment(auth, run_id):
    return (
        sa.select(1)
        .where(
            run_files.c.run_id == run_id,
            run_files.c.file_id == files.c.id,
            run_files.c.tenant_id == auth.tenant_id,
            run_files.c.user_id == auth.user_id,
        )
        .correlate(files)
        .exists()
    )


def staged_report(auth, run_id, *, check_membership=True):
    receipt = sa.cast(steps.c.output, JSONB)
    result = receipt["result"]
    return sa.and_(
        _report_artifact(),
        files.c.state == "staged",
        files.c.run_id == run_id,
        files.c.tenant_id == auth.tenant_id,
        files.c.user_id == auth.user_id,
        sa.select(1).where(active_member(auth.tenant_id, auth.user_id)).exists()
        if check_membership
        else sa.true(),
        sa.select(1)
        .where(
            steps.c.id == files.c.step_id,
            steps.c.run_id == files.c.run_id,
            steps.c.tenant_id == files.c.tenant_id,
            steps.c.user_id == files.c.user_id,
            steps.c.kind == "tool",
            steps.c.tool_name == "create_report",
            steps.c.state == "succeeded",
            receipt["name"].astext == "create_report",
            receipt["tool_call_id"].astext == steps.c.tool_call_id,
            result["file_id"].astext == files.c.id,
            result["state"].astext == "staged",
            result["name"].astext == files.c.name,
            result["error"].is_(None),
            result["warning"].is_(None),
        )
        .correlate(files)
        .exists(),
    )


def _grant_query(auth, kind):
    query = (
        sa.select(file_read_grants.c.id)
        .where(
            file_read_grants.c.file_id == files.c.id,
            file_read_grants.c.tenant_id == files.c.tenant_id,
            file_read_grants.c.user_id == files.c.user_id,
            file_read_grants.c.kind == kind,
        )
        .correlate(files)
    )
    if kind == "member":
        query = query.where(file_read_grants.c.recipient_user_id == auth.user_id)
    return query


def _grant(auth, kind):
    return _grant_query(auth, kind).exists()


def readable_file(auth, *, check_membership=True):
    auth.require_membership()
    return sa.and_(
        files.c.tenant_id == auth.tenant_id,
        files.c.state == "ready",
        sa.select(1).where(active_member(auth.tenant_id, auth.user_id)).exists()
        if check_membership
        else sa.true(),
        sa.or_(
            files.c.user_id == auth.user_id,
            sa.and_(shareable_pdf(), sa.or_(_grant(auth, "member"), _grant(auth, "tenant"))),
        ),
    )


def file_access_source(auth):
    return sa.case(
        (files.c.user_id == auth.user_id, "owner"),
        (_grant(auth, "member"), "member"),
        else_="tenant",
    ).label("access")


def access_evidence(auth, file_id, *, run_id=None, report_attachments=False):
    query = (
        sa.select(
            files,
            file_objects.c.id.label("object_id"),
            file_objects.c.storage_key.label("object_key"),
            file_objects.c.sha256.label("object_sha256"),
            file_objects.c.size_bytes.label("object_size"),
            readable_file(auth).label("readable"),
            _grant_query(auth, "member").scalar_subquery().label("member_grant_id"),
            _grant_query(auth, "tenant").scalar_subquery().label("tenant_grant_id"),
        )
        .outerjoin(
            file_objects,
            sa.and_(file_objects.c.file_id == files.c.id, file_objects.c.state == "active"),
        )
        .where(files.c.id == file_id, files.c.tenant_id == auth.tenant_id)
    )
    if run_id is not None:
        query = query.add_columns(
            run_attachment(auth, run_id).label("attached"),
            attachable_document(reports=report_attachments).label("supported_document"),
            staged_report(auth, run_id).label("staged_report"),
        )
    return query


def access_denial(row, *, document):
    if row is None:
        return "not_in_current_tenant"
    if document and row["staged_report"]:
        return None
    if document and not row["attached"]:
        return "not_attached"
    if row["state"] != "ready":
        return "not_ready"
    if not row["readable"]:
        return "file_access_denied"
    if document and not row["supported_document"]:
        return "unsupported_document_type"
    return None
