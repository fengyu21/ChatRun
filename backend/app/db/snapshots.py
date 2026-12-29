"""Immutable Run bases and the T1 admission boundary."""

import hashlib
import json
from dataclasses import asdict, replace

import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import insert

from app.contracts import ExecutionError, ModelConfig, ToolSchema
from app.db.primitives import new_id, timestamp
from app.db.run_lease import MEMBERSHIP_INACTIVE, execution_member_active
from app.db.schema import execution_parts, messages, run_bases, steps

RULES = "r2.2"
LIMITS = (
    "model_context_tokens",
    "service_context_tokens",
    "model_input_tokens",
    "model_max_tokens",
    "summary_max_tokens",
    "summary_timeout",
    "compaction_trigger_ratio",
    "compaction_target_ratio",
    "context_margin_tokens",
    "context_policy",
)


class Parts(dict):
    def add(self, value):
        body = json.dumps(value, ensure_ascii=False, separators=(",", ":"))
        key = hashlib.sha256(body.encode()).hexdigest()
        self[key] = body
        return key

    async def save(self, db, run):
        if self:
            await db.execute(
                insert(execution_parts).on_conflict_do_nothing(),
                [
                    dict(
                        run_id=run["id"],
                        tenant_id=run["tenant_id"],
                        user_id=run["user_id"],
                        digest=k,
                        body=v,
                    )
                    for k, v in self.items()
                ],
            )


async def read_parts(db, run_id, keys):
    keys = set(keys) - {None}
    items = await db.execute(
        sa.select(execution_parts.c.digest, execution_parts.c.body).where(
            execution_parts.c.run_id == run_id, execution_parts.c.digest.in_(keys)
        )
    )
    values = {
        k: json.loads(body) for k, body in items if hashlib.sha256(body.encode()).hexdigest() == k
    }
    if values.keys() != keys:
        from app.db.execution import interrupted

        raise interrupted()
    return values


def checkpoint_fields(checkpoint):
    return dict(
        checkpoint_id=checkpoint["id"] if checkpoint else None,
        checkpoint_policy=checkpoint["policy"] if checkpoint else None,
        uncovered_ranges=checkpoint["uncovered_ranges"] if checkpoint else [],
    )


def initial_base(context, parts):
    run = context.run
    snapshot = context.memory.snapshot if context.memory else None
    task = context.current[0].content if not context.new_chat and context.current else None
    return dict(
        run_id=run["id"],
        version=0,
        tenant_id=run["tenant_id"],
        user_id=run["user_id"],
        conversation_id=run["conversation_id"],
        cutoff=run["history_cutoff"],
        policy=context.settings.context_policy,
        rules_version=RULES,
        **checkpoint_fields(context.history.snapshot.checkpoint),
        system_digest=parts.add(context.base_instruction),
        tools_digest=parts.add([item.model_dump() for item in context.tool_definitions]),
        config_digest=parts.add(
            dict(
                config=context.request.config.model_dump(),
                limits={key: getattr(context.settings, key) for key in LIMITS},
            )
        ),
        memory_digest=parts.add(asdict(snapshot)) if snapshot else None,
        task_input_digest=parts.add(task) if task else None,
        previous_task_digest=parts.add(context.previous_task) if context.previous_task else None,
        cause="start",
        created_at=timestamp(),
    )


async def resume_base(context):
    from app.db.execution import interrupted
    from app.memory import MemorySnapshot

    run = context.run
    async with context.store.engine.connect() as db:
        base = (
            (
                await db.execute(
                    sa.select(run_bases)
                    .where(run_bases.c.run_id == run["id"])
                    .order_by(run_bases.c.version.desc())
                    .limit(1)
                )
            )
            .mappings()
            .first()
        )
        if not base:
            return
        parts = await read_parts(
            db, run["id"], [v for k, v in base.items() if k.endswith("_digest")]
        )
    tools = parts[base["tools_digest"]]
    available = {item.name: item.model_dump(mode="json") for item in context.tool_definitions}
    if (
        base["rules_version"] != RULES
        or base["cutoff"] != run["history_cutoff"]
        or any(available.get(tool["name"]) != tool for tool in tools)
        or (base["memory_digest"] and not context.memory)
    ):
        raise interrupted()
    config = parts[base["config_digest"]]
    context.settings = replace(context.settings, **config["limits"])
    history = context.history
    history.settings = context.settings
    context.request.config = ModelConfig.model_validate(config["config"])
    context.base_instruction = parts[base["system_digest"]]
    context.tool_definitions = [ToolSchema.model_validate(tool) for tool in tools]
    context.previous_task = parts.get(base["previous_task_digest"])
    if not base["memory_digest"]:
        context.memory = history.repository.memory = None
    if context.memory:
        context.memory.snapshot = MemorySnapshot(**parts[base["memory_digest"]])
    history.repository.base = dict(base)


async def advance_base(db, repository, checkpoint, memory):
    base = repository.base
    if base is None:
        return None
    parts = Parts()
    version = base["version"] + 1
    values = dict(
        base,
        version=version,
        parent_version=base["version"],
        cause="compaction",
        created_at=timestamp(),
        **checkpoint_fields(checkpoint),
    )
    if memory:
        values["memory_digest"] = parts.add(asdict(memory))
    await parts.save(db, repository.run)
    await db.execute(run_bases.insert().values(**values))
    changed = await db.execute(
        steps.update()
        .where(
            steps.c.id == repository.step_id,
            steps.c.run_id == base["run_id"],
            steps.c.base_version == base["version"],
            steps.c.execution.is_(None),
            steps.c.state == "running",
        )
        .values(base_version=version)
    )
    if not changed.rowcount:
        from app.db.execution import interrupted

        raise interrupted()
    return values


def extra_slots(items, parts):
    # Main messages are read in history order. Only generated references and
    # transformed receipts need positions in the materialized view.
    slots = []
    overrides = {}
    for i, item in enumerate(items):
        if item.role == "reference" and not item.message_id:
            slots.append([i, parts.add(item.model_dump())])
        elif item.tool_result:
            from app.agent.context import REVOKED_DOCUMENT
            from app.agent.context_budget import omitted_tool_result

            tool = item.tool_result
            revoked = tool.name == "read_document" and tool.result == {
                "file_id": tool.result.get("file_id"),
                "warning": REVOKED_DOCUMENT,
            }
            if revoked or tool.result == omitted_tool_result(tool).result:
                overrides[item.source_step_id] = tool.result
    return dict(slots=slots, overrides=overrides)


def admission_state(context, parts):
    return dict(
        **extra_slots(context.current, parts),
        **({"clip_limits": context.history.clip_limits} if context.history.clip_limits else {}),
        inventory=context.inventory,
        base_inventory=context.base_inventory,
        announced_file_ids=sorted(context.announced_file_ids),
        metadata_anchored=context.metadata_anchored,
        files=sorted(context.allowed),
        metadata_index=context.metadata_index,
        accepted_count=context.accepted_count,
        input_budget=context.batch_input_budget,
        input_meter_version=context.batch_meter_version,
    )


async def accept(execution, context, iteration):
    from app.db.execution import interrupted

    store, run = execution.store, execution.run
    repo = context.history.repository
    step_id = new_id("step")
    parts = Parts()
    first = repo.base is None
    base = initial_base(context, parts) if first else repo.base
    state = dict(
        start_version=base["version"], current_state=parts.add(admission_state(context, parts))
    )
    if context.history.attempted or context.history.failed_snapshots:
        state["summary_state"] = parts.add(
            dict(
                summary_attempted=sorted(context.history.attempted, key=str),
                summary_failed_snapshots=sorted(context.history.failed_snapshots, key=str),
            )
        )
    ids = list(context.prepared_inputs)

    async def commit(db):
        await store._conversation(db, execution.auth, run["conversation_id"], lock=True)
        active = await store.require_lease(db, execution.lease)
        if not await execution_member_active(db, active):
            raise ExecutionError(MEMBERSHIP_INACTIVE)
        if await db.scalar(
            sa.select(
                sa.exists().where(
                    steps.c.run_id == run["id"], steps.c.state.in_(("running", "pending"))
                )
            )
        ):
            raise interrupted()
        await parts.save(db, run)
        if first:
            await db.execute(run_bases.insert().values(**base))
        await store._insert_step(db, active, "model", iteration, step_id=step_id)
        if context.new_chat:
            await store.consume_chat_inputs(
                db,
                active,
                step_id,
                context.prepared_inputs,
                context.prepared_inherited,
                context.prepared_existing,
            )
        else:
            from app.db import file_repository
            from app.db.chat_history import ChatInputsChanged

            await file_repository.lock_file_refs(db, execution.auth, context.allowed)
            attached = await file_repository.run_documents(db, active, check_membership=False)
            if {row["id"] for row in attached} != context.allowed:
                raise ChatInputsChanged()
        through = await db.scalar(
            sa.select(sa.func.max(messages.c.history_seq)).where(messages.c.run_id == run["id"])
        )
        await db.execute(
            steps.update()
            .where(steps.c.id == step_id)
            .values(
                inputs_accepted=True,
                input_message_ids=ids,
                increment_through=through or 0,
                input_state=state,
                base_version=base["version"],
            )
        )
        await store.require_lease(db, execution.lease)

    try:
        await store.run_retryable_transaction("accept_model", commit)
    except (sa.exc.DBAPIError, OSError, TimeoutError):
        async with store.engine.connect() as db:
            await store.require_lease(db, execution.lease)
            if not await db.scalar(
                sa.select(steps.c.inputs_accepted).where(execution._step(step_id))
            ):
                raise
    repo.base = base
    repo.step_id = step_id
    return step_id


async def read_current(db, run, step, state, *, positions=None):
    from app.contracts import ContextMessage
    from app.db.execution import interrupted

    base = (
        (
            await db.execute(
                sa.select(run_bases).where(
                    run_bases.c.run_id == run["id"], run_bases.c.version == step["base_version"]
                )
            )
        )
        .mappings()
        .one()
    )
    keys = [key for _, key in state["slots"]]
    task = base["task_input_digest"]
    content = await read_parts(db, run["id"], [*keys, task])
    current = [ContextMessage(role="user", content=content[task])] if task else []
    rows = (
        await db.execute(
            sa.select(messages, steps.c.output_meta)
            .select_from(messages.outerjoin(steps, steps.c.output_message_id == messages.c.id))
            .where(
                messages.c.run_id == run["id"], messages.c.history_seq <= step["increment_through"]
            )
            .order_by(messages.c.history_seq)
        )
    ).mappings()
    accepted = []
    for row in rows:
        if positions is not None:
            positions.append(row["history_seq"])
        role = row["role"]
        source = row["source_step_id"]
        if row["consumed_step_id"] == step["id"]:
            accepted.append(row["id"])
        current.append(
            ContextMessage(
                role=role,
                source_step_id=source,
                content=None
                if role == "tool" or (row["output_meta"] or {}).get("text_null")
                else row["content"],
                tool_calls=row["tool_calls"] or [],
                tool_result=row["tool_result"],
            )
        )
    if accepted != step["input_message_ids"]:
        raise interrupted()
    return materialize(current, state, content)


def materialize(items, state, content):
    from app.contracts import ContextMessage

    for item in items:
        limit = state.get("clip_limits", {}).get(item.source_step_id)
        if limit is not None and item.tool_result:
            from app.agent.context_budget import clip_result

            item.tool_result = clip_result(item.tool_result, limit)
        change = state["overrides"].get(item.source_step_id)
        if change is not None:
            item.tool_result = item.tool_result.model_copy(update={"result": change})
    for i, key in state["slots"]:
        items.insert(i, ContextMessage.model_validate(content[key]))
    return items


def freeze_view(request, context, parts):
    state = admission_state(context, parts)
    stats = dict(request.context_stats)
    history_count = sum(bool(m.message_id) for m in request.messages)
    offset = (
        history_count
        + sum(m.role == "memory" for m in request.messages)
        + int(bool(stats.get("checkpoint_id")))
    )
    view = extra_slots(request.messages[offset:], parts)
    view["overrides"].update(
        extra_slots([m for m in request.messages[:offset] if m.message_id], parts)["overrides"]
    )
    return dict(
        version=3,
        system=parts.add(request.system_instruction),
        config=parts.add(request.config.model_dump()),
        tools_enabled=bool(request.tools),
        stats=stats,
        view=view,
        history_count=history_count,
        summary_attempted=parts.add(sorted(context.history.attempted, key=str)),
        summary_failed_snapshots=parts.add(sorted(context.history.failed_snapshots, key=str)),
        memory_versions=context.memory_versions,
        memory_write_allowed=context.memory_write_allowed,
        input_meter_version=context.batch_meter_version,
        files=sorted(context.allowed),
        current_state=parts.add(state),
        fingerprint=fingerprint(request),
    )


def fingerprint(request):
    value = request.model_dump(mode="json", exclude={"context_stats"})
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


async def restore_view(db, run, step):
    from app.agent.context_budget import history_message
    from app.agent.rolling_context import with_history
    from app.contracts import ModelRequest
    from app.db.execution import interrupted
    from app.db.schema import context_checkpoints
    from app.memory import MemorySnapshot

    manifest = step["execution"]
    if (
        manifest["version"] != 3
        or not step["inputs_accepted"]
        or manifest.get("replaces_step_id") != step["parent_step_id"]
    ):
        raise interrupted()
    base = (
        (
            await db.execute(
                sa.select(run_bases).where(
                    run_bases.c.run_id == run["id"], run_bases.c.version == step["base_version"]
                )
            )
        )
        .mappings()
        .one()
    )
    if base["rules_version"] != RULES or base["cutoff"] != run["history_cutoff"]:
        raise interrupted()
    view = manifest["view"]
    keys = [
        manifest[k]
        for k in (
            "system",
            "config",
            "summary_attempted",
            "summary_failed_snapshots",
            "current_state",
        )
    ]
    data = await read_parts(
        db,
        run["id"],
        [*keys, base["memory_digest"], base["tools_digest"], *(key for _, key in view["slots"])],
    )
    state = data[manifest["current_state"]]
    view = dict(view, clip_limits=state.get("clip_limits", {}))
    positions = []
    current = await read_current(db, run, step, state, positions=positions)
    stats = manifest["stats"]
    checkpoint = None
    if stats.get("checkpoint_id"):
        if base["checkpoint_id"] != stats["checkpoint_id"]:
            raise interrupted()
        checkpoint = (
            (
                await db.execute(
                    sa.select(context_checkpoints).where(
                        context_checkpoints.c.id == base["checkpoint_id"]
                    )
                )
            )
            .mappings()
            .one()
        )
    prefix = []
    if base["memory_digest"]:
        prefix = MemorySnapshot(**data[base["memory_digest"]]).messages()
    request = ModelRequest(
        messages=prefix,
        context_stats=stats,
        system_instruction=data[manifest["system"]],
        config=data[manifest["config"]],
        tools=data[base["tools_digest"]] if manifest["tools_enabled"] else [],
    )
    request = with_history(request, [], checkpoint)
    ranges = stats.get("history_retained_ranges", [])
    history = []
    if ranges:
        query = (
            sa.select(messages)
            .where(
                messages.c.conversation_id == run["conversation_id"],
                messages.c.tenant_id == run["tenant_id"],
                messages.c.user_id == run["user_id"],
                messages.c.run_id != run["id"],
                messages.c.history_seq <= base["cutoff"],
                sa.or_(*(messages.c.history_seq.between(lo, hi) for lo, hi in ranges)),
            )
            .order_by(messages.c.history_seq)
        )
        for row in (await db.execute(query)).mappings():
            body = ("[Interrupted assistant response]\n" if row["interrupted"] else "") + row[
                "content"
            ]
            history.append(history_message(dict(row, message_id=row["id"], content=body)))
    if len(history) != manifest["history_count"]:
        raise interrupted()
    request.messages.extend(materialize(history, dict(view, slots=[]), data))
    from app.agent.active_prefix import ActivePrefix

    visible = ActivePrefix(positions, bool(base["task_input_digest"])).visible(current, checkpoint)
    items = [m.model_copy(deep=True) for m in visible if m.role != "reference"]
    request.messages.extend(materialize(items, view, data))
    if fingerprint(request) != manifest["fingerprint"]:
        raise interrupted()
    # Expand only the runtime view. Never write the hydrated state back to the step.
    hydrated = dict(
        manifest,
        **{k: v for k, v in state.items() if k not in {"slots", "overrides"}},
        summary_attempted=data[manifest["summary_attempted"]],
        summary_failed_snapshots=data[manifest["summary_failed_snapshots"]],
    )
    return request, current, hydrated
