from dataclasses import dataclass

import sqlalchemy as sa

from app.auth import AuthContext
from app.contracts import TERMINAL_STATES
from app.db.file_access import attachable_document, readable_file, run_attachment
from app.db.run_lease import RunLease
from app.db.schema import context_checkpoints, files, messages, run_files, runs, steps
from app.db.snapshots import advance_base

ROLLING_VERSION = "rolling-v1"
PAGE_SIZE = 128


@dataclass
class HistoryBlock:
    rows: list
    file_ids: set[str]
    ended: bool

    def units(self):
        """A tool declaration and its ordered receipts are inseparable."""
        from app.db.execution import interrupted

        units = []
        pending = []
        for row in self.rows:
            if pending:
                result = row["tool_result"]
                if not result or result["tool_call_id"] != pending.pop(0):
                    raise interrupted()
                units[-1].rows.append(row)
            else:
                if row["role"] == "tool":
                    raise interrupted()
                pending = [call["id"] for call in row["tool_calls"] or []]
                units.append(HistoryBlock([row], self.file_ids, self.ended))
        if pending:
            raise interrupted()
        return units

    @property
    def first(self):
        return self.rows[0]["position"]

    @property
    def last(self):
        return self.rows[-1]["position"]


@dataclass
class HistorySnapshot:
    checkpoint: dict | None
    head_id: str | None
    blocks: list[HistoryBlock]


class ContextHistory:
    def __init__(self, store, run, cutoff, memory=None):
        self.store, self.run, self.cutoff = store, run, cutoff
        self.auth = AuthContext(run["user_id"], run["tenant_id"], (run["tenant_id"],))
        self.memory = memory
        self.memory_fits = None
        self.base = self.step_id = None

    def _versions(self):
        table = context_checkpoints
        return (
            sa.select(table)
            .where(
                self.store._scope(table, self.auth),
                table.c.conversation_id == self.run["conversation_id"],
                table.c.policy == ROLLING_VERSION,
            )
            .order_by(table.c.covered_through.desc(), table.c.generation.desc())
        )

    async def excluded_positions(self, through):
        async with self.store.engine.connect() as db:
            return list(
                await db.scalars(
                    sa.select(messages.c.history_seq).where(
                        self.store._scope(messages, self.auth),
                        messages.c.conversation_id == self.run["conversation_id"],
                        messages.c.run_id != self.run["id"],
                        messages.c.history_seq > self.cutoff,
                        messages.c.history_seq <= through,
                    )
                )
            )

    async def active_positions(self, step_id=None):
        # Admission preflight sees only previously closed batches. Once T1 has
        # committed, the Step boundary is authoritative, even during takeover.
        query = sa.select(messages.c.history_seq).where(
            self.store._scope(messages, self.auth),
            messages.c.run_id == self.run["id"],
            messages.c.history_seq.is_not(None),
        )
        if step_id is not None:
            query = query.join(steps, steps.c.run_id == messages.c.run_id).where(
                steps.c.id == step_id,
                steps.c.inputs_accepted,
                messages.c.history_seq <= steps.c.increment_through,
            )
        async with self.store.engine.connect() as db:
            return list(await db.scalars(query.order_by(messages.c.history_seq)))

    async def load(self, *, use_checkpoints):
        async with self.store.engine.connect() as connection:
            db = await connection.execution_options(isolation_level="REPEATABLE READ")
            async with db.begin():
                await self.store._conversation(db, self.auth, self.run["conversation_id"])
                head_id, checkpoint = None, None
                if use_checkpoints:
                    versions = self._versions()
                    head_id = await db.scalar(
                        versions.with_only_columns(context_checkpoints.c.id).limit(1)
                    )
                    if self.base is not None:
                        versions = versions.where(
                            context_checkpoints.c.id == self.base["checkpoint_id"]
                        )
                    else:
                        versions = versions.where(
                            context_checkpoints.c.reference_through <= self.cutoff
                        )
                    row = (await db.execute(versions.limit(1))).mappings().first()
                    if row is not None:
                        checkpoint = self.store._resource(row, self.auth)
                start = checkpoint["covered_through"] if checkpoint else 0
                uncovered = checkpoint["uncovered_ranges"] if checkpoint else []
                blocks = await self._blocks(db, start, uncovered)
        return HistorySnapshot(checkpoint, head_id, blocks)

    async def _blocks(self, db, covered_through, uncovered):
        # 同一快照中分页。交错轮次合成一个块，边界不能切开任何一轮。
        position = messages.c.history_seq
        included = position.is_not(None)
        whole_turn = messages.alias("whole_turn")
        maximum = (
            sa.select(sa.func.max(whole_turn.c.history_seq))
            .where(
                whole_turn.c.run_id == messages.c.run_id,
            )
            .correlate(messages)
            .scalar_subquery()
        )
        ended = sa.and_(runs.c.state.in_(TERMINAL_STATES), maximum <= self.cutoff)
        content = sa.case(
            (
                messages.c.interrupted,
                sa.literal("[Interrupted assistant response]\n") + messages.c.content,
            ),
            else_=messages.c.content,
        )
        query = (
            sa.select(
                position.label("position"),
                messages.c.id.label("message_id"),
                messages.c.source_step_id,
                messages.c.tool_calls,
                messages.c.tool_result,
                messages.c.role,
                content.label("content"),
                messages.c.run_id,
                ended.label("ended"),
            )
            .join(runs, runs.c.id == messages.c.run_id)
            .where(
                self.store._scope(messages, self.auth),
                messages.c.conversation_id == self.run["conversation_id"],
                messages.c.run_id != self.run["id"],
                position <= self.cutoff,
                included,
                sa.or_(
                    position > covered_through,
                    *(position.between(first, last) for first, last in uncovered),
                ),
            )
            .order_by(position)
            .limit(PAGE_SIZE)
        )
        turns, after = {}, 0
        while True:
            page = (await db.execute(query.where(position > after))).mappings().all()
            new_runs = {row["run_id"] for row in page} - turns.keys()
            if new_runs:
                refs = await db.execute(
                    sa.select(run_files.c.run_id, run_files.c.file_id).where(
                        self.store._scope(run_files, self.auth),
                        run_files.c.run_id.in_(new_runs),
                    )
                )
                turns.update({run_id: HistoryBlock([], set(), False) for run_id in new_runs})
                for run_id, file_id in refs:
                    turns[run_id].file_ids.add(file_id)
            for row in page:
                turn = turns[row["run_id"]]
                turn.ended = bool(row["ended"])
                turn.rows.append(row)
            if len(page) < PAGE_SIZE:
                break
            after = page[-1]["position"]

        blocks, end = [], 0
        for turn in sorted(turns.values(), key=lambda turn: turn.first):
            if blocks and turn.first < end:
                block = blocks[-1]
                block.rows.extend(turn.rows)
                block.file_ids.update(turn.file_ids)
                block.ended &= turn.ended
                end = max(end, turn.last)
            else:
                blocks.append(turn)
                end = turn.last
        separated = []
        for block in blocks:
            block.rows.sort(key=lambda row: row["position"])
            if block.first <= covered_through < block.last:
                # An older gap and a still-visible suffix may belong to one Run.
                for visible in (False, True):
                    rows = [r for r in block.rows if (r["position"] > covered_through) == visible]
                    separated.append(HistoryBlock(rows, block.file_ids, block.ended))
            else:
                separated.append(block)
        return separated

    async def summary_documents(self, ids, *, check_membership):
        # T1 has already bound every authorized attachment to the Run.
        if not ids:
            return set()
        async with self.store.engine.connect() as db:
            return set(
                await db.scalars(
                    sa.select(files.c.id).where(
                        files.c.id.in_(ids),
                        readable_file(self.auth, check_membership=check_membership),
                        attachable_document(),
                        run_attachment(self.auth, self.run["id"]),
                    )
                )
            )

    async def commit(self, values, expected_head):
        table = context_checkpoints
        run, auth = self.run, self.auth
        async with self.store.transaction() as db:
            await self.store._conversation(db, auth, run["conversation_id"], lock=True)
            await self.store.require_lease(db, RunLease.from_run(run))
            # 提交回执丢失时用同一 ID 查证结果。历史快照可能落后于当前写入头。
            versions = self._versions()
            existing = await db.scalar(
                versions.with_only_columns(table.c.id).where(table.c.id == values["id"])
            )
            if existing is not None:
                if self.base is not None:
                    from app.db.schema import run_bases

                    self.base = dict(
                        (
                            await db.execute(
                                sa.select(run_bases).where(
                                    run_bases.c.run_id == run["id"],
                                    run_bases.c.checkpoint_id == existing,
                                )
                            )
                        )
                        .mappings()
                        .one()
                    )
                if self.memory:
                    self.memory.snapshot = await self.memory.read(db)
                return "committed"
            if self.base is not None and self.base["checkpoint_id"] != values["parent_id"]:
                return "checkpoint_conflict"
            head = (await db.execute(versions.limit(1))).mappings().first()
            if (head["id"] if head else None) != expected_head:
                return "checkpoint_conflict"
            if head is not None:
                if values["covered_through"] < head["covered_through"]:
                    return "checkpoint_conflict"
                if values["covered_through"] == head["covered_through"]:
                    parent = head
                    if values["parent_id"] != head["id"]:
                        if head["reference_through"] > self.cutoff:
                            return "checkpoint_conflict"
                        parent = (
                            (await db.execute(versions.where(table.c.id == values["parent_id"])))
                            .mappings()
                            .first()
                        )
                    if parent is None or parent["covered_through"] != head["covered_through"]:
                        return "checkpoint_conflict"
                    old_gaps = {tuple(span) for span in parent["uncovered_ranges"]}
                    new_gaps = {tuple(span) for span in values["uncovered_ranges"]}
                    if not new_gaps < old_gaps:
                        return "checkpoint_conflict"
            if self.memory:
                snapshot = await self.memory.latest(db)
                if self.memory_fits and not self.memory_fits(snapshot):
                    return "memory_refresh_too_large"
                await self.memory.save(db, snapshot)
            await db.execute(table.insert().values(**values))
            next_base = await advance_base(db, self, values, snapshot if self.memory else None)
            await self.store.require_lease(db, RunLease.from_run(run))
        if next_base:
            self.base = next_base
        if self.memory:
            self.memory.snapshot = snapshot
        return "committed"
