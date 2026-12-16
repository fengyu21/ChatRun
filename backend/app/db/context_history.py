from dataclasses import dataclass

import sqlalchemy as sa

from app.auth import AuthContext
from app.contracts import TERMINAL_STATES
from app.db.run_lease import RunLease
from app.db.schema import context_checkpoints, messages, run_files, runs

ROLLING_VERSION = "rolling-v1"
PAGE_SIZE = 128


@dataclass
class HistoryBlock:
    rows: list
    file_ids: set[str]
    ended: bool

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
                    row = (
                        (
                            await db.execute(
                                versions.where(
                                    context_checkpoints.c.reference_through <= self.cutoff,
                                ).limit(1)
                            )
                        )
                        .mappings()
                        .first()
                    )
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
        for block in blocks:
            block.rows.sort(key=lambda row: row["position"])
        return blocks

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
                if self.memory:
                    self.memory.snapshot = await self.memory.read(db)
                return "committed"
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
        if self.memory:
            self.memory.snapshot = snapshot
        return "committed"
