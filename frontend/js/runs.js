/**
 * Run records and the event reducer.
 *
 * Pure and DOM-free: this is the only place that knows how a `seq` cursor, a
 * phase (排队中 / 执行中 / 搜索中 / 生成中) or a terminal state changes. The view
 * and the session both read these functions, so a rule like "ignore replayed
 * events" is stated once.
 */

import { attachmentIds, mergeArtifacts } from "./files.js";

export const TERMINAL_STATES = new Set(["succeeded", "failed", "cancelled", "expired"]);

export const PHASE_LABELS = {
  awaiting_ack: "提交中",
  queued: "排队中",
  running: "执行中",
  searching: "搜索中",
  reading: "读取文档",
  exporting: "生成报告",
  generating: "生成中",
  paused: "已暂停",
  stopping: "正在停止",
  succeeded: "成功",
  failed: "失败",
  cancelled: "已取消",
  expired: "已过期",
};

export function isTerminal(state) {
  return TERMINAL_STATES.has(state);
}

export function createRunRecord({
  id,
  message = "",
  submittedAt = new Date().toISOString(),
  state = "queued",
  phase = null,
  attachmentIds: attachments = [],
}) {
  return {
    id,
    message,
    attachmentIds: attachments,
    artifacts: [],
    trigger: null,
    scheduleId: null,
    taskId: null,
    taskSnapshot: null,
    rerunOfRunId: null,
    scheduledFor: null,
    startedAt: null,
    submittedAt,
    state,
    phase: phase ?? state,
    cursor: 0,
    draft: "",
    // Text a failed Run had already streamed: shown as incomplete, never dropped.
    partial: "",
    error: null,
    stepError: null,
    contextStats: null,
    activeStep: null,
    finishedAt: null,
    cancelRequestedAt: null,
    terminalReplayed: false,
    lastEventType: null,
    unreachable: false,
  };
}

export function getRun(runs, runId) {
  return runs.find((run) => run.id === runId) ?? null;
}

/** Insert or merge a record, never moving a cursor backwards. */
export function upsertRun(runs, record) {
  const index = runs.findIndex((run) => run.id === record.id);
  if (index === -1) return [...runs, record];
  const current = runs[index];
  const merged = {
    ...current,
    ...record,
    cursor: Math.max(current.cursor ?? 0, record.cursor ?? 0),
    draft: isTerminal(record.state) ? "" : record.draft || current.draft,
    artifacts: mergeArtifacts(current.artifacts, record.artifacts),
  };
  const copy = runs.slice();
  copy[index] = merged;
  return copy;
}

export function removeRun(runs, runId) {
  return runs.filter((run) => run.id !== runId);
}

/**
 * Apply one SSE event to the run list.
 * Events at or below the stored cursor are dropped: a resume may replay frames
 * the UI already appended, and deltas must never be duplicated.
 */
export function applyEvent(runs, event) {
  if (!event || (event.v !== 3 && typeof event.seq !== "number")) return runs;
  const index = runs.findIndex((run) => run.id === event.run_id);
  if (index === -1) return runs;
  const current = runs[index];
  if (event.v !== 3 && event.seq <= (current.cursor ?? 0)) return runs;
  if (event.v === 3 && isTerminal(current.state) &&
      (event.type !== "run.finished" || current.terminalReplayed)) return runs;

  const data = event.data ?? {};
  let next = { ...current, cursor: event.seq ?? current.cursor, lastEventType: event.type };

  switch (event.type) {
    case "run.created":
      next = { ...next, ...scheduleOrigin(current, data), state: data.state ?? "queued", phase: data.state ?? "queued" };
      break;
    case "run.state":
      if (current.state === "running" && data.state === "queued") return runs;
      next = { ...next, state: data.state ?? next.state, phase: data.state ?? next.phase };
      if (data.state === "running") next.startedAt ??= event.ts ?? null;
      break;
    case "run.cancel_requested":
      next.cancelRequestedAt = data.requested_at ?? event.ts;
      break;
    case "step.started":
      next = {
        ...next,
        phase: data.kind === "tool" ? toolPhase(data.tool) : next.draft ? "generating" : "running",
        activeStep: {
          kind: data.kind ?? null,
          tool: data.tool ?? null,
          iteration: data.iteration ?? null,
          stepId: event.step_id ?? null,
        },
      };
      break;
    case "step.finished":
      if (event.v === 3 && current.activeStep?.stepId !== event.step_id) break;
      next = { ...next, activeStep: null };
      if (data.state === "failed") {
        // Keep the current draft until the Run settles and resolves the formal message.
        next = { ...next, stepError: data.error ?? null };
      } else if (["searching", "reading", "exporting"].includes(next.phase)) {
        next = { ...next, phase: "running" };
      }
      break;
    case "context.stats":
      next = { ...next, contextStats: { ...data, seq: event.pg_seq ?? event.seq, ts: event.ts ?? null } };
      break;
    case "message.delta":
      if (event.v === 3 && (current.activeStep?.kind !== "model" ||
          event.step_id !== current.activeStep.stepId || event.generation !== current.streamGeneration)) return runs;
      next = { ...next, draft: (next.draft ?? "") + (data.text ?? ""), phase: "generating" };
      break;
    case "artifact.created":
      next.artifacts = mergeArtifacts(next.artifacts, [{
        id: data.file_id, name: data.name, media_type: data.media_type,
        size_bytes: data.size_bytes, run_id: event.run_id,
      }]);
      break;
    case "run.finished": {
      const state = data.state ?? "succeeded";
      const failed = Boolean(data.error) || state !== "succeeded";
      next = {
        ...next,
        state,
        phase: state,
        error: data.error ?? null,
        // The legacy Run feed may retain a display-only partial. Conversation SSE
        // resolves any interrupted text from the formal message.
        partial: event.v === 3 ? "" : failed ? next.draft || next.partial : next.partial,
        draft: failed || event.v === 3 ? "" : next.draft,
        artifacts: failed ? [] : next.artifacts,
        finishedAt: event.ts ?? null,
        terminalReplayed: true,
        activeStep: null,
      };
      break;
    }
    default:
      break;
  }

  const copy = runs.slice();
  copy[index] = next;
  return copy;
}

export function toolPhase(tool) {
  if (tool === "read_document") return "reading";
  if (tool === "create_report") return "exporting";
  return tool === "web_search" || !tool ? "searching" : "running";
}

function scheduleOrigin(record, source) {
  return {
    trigger: source?.trigger ?? record.trigger,
    scheduleId: source?.schedule_id ?? record.scheduleId,
    taskId: source?.task_id ?? record.taskId,
    taskSnapshot: source?.task_snapshot ?? record.taskSnapshot,
    scheduledFor: source?.scheduled_for ?? record.scheduledFor,
    rerunOfRunId: source?.rerun_of_run_id ?? record.rerunOfRunId,
    attachmentIds: attachmentIds(source?.attachment_ids ?? record.attachmentIds),
    startedAt: source?.started_at ?? record.startedAt,
  };
}

/** Merge `GET /runs/{id}` into a stored record (page refresh / reconciliation). */
export function reconcileRunRecord(record, payload) {
  const state = payload?.state ?? record.state;
  const terminal = isTerminal(state);
  return {
    ...record,
    ...scheduleOrigin(record, payload),
    ...(terminal && { draft: "", activeStep: null }),
    state,
    // A live phase (searching/generating) is only meaningful while the Run lives.
    phase: terminal ? state : record.phase === "awaiting_ack" ? state : record.phase ?? state,
    error: payload?.error ?? record.error ?? null,
    cancelRequestedAt: payload?.cancel_requested_at ?? record.cancelRequestedAt ?? null,
    finishedAt: payload?.finished_at ?? record.finishedAt ?? null,
    artifacts: mergeArtifacts(record.artifacts, payload?.artifacts),
  };
}

export function isPublishedReply(message) {
  return message?.role === "assistant" && message.published === true;
}

export function answeredRuns(messages) {
  return new Set(messages.filter(isPublishedReply).map((message) => message.run_id));
}

export function replyText(message) {
  if (!isPublishedReply(message)) return null;
  if (!Array.isArray(message.parts)) return message.content ?? "";
  return message.parts.filter((part) => part.type === "text").map((part) => part.content).join("");
}

/** Drop drafts (and abandoned partials) whose assistant message is now durable. */
export function dropAnsweredDrafts(runs, messages) {
  const answered = answeredRuns(messages);
  if (answered.size === 0) return runs;
  return runs.map((run) =>
    answered.has(run.id) && (run.draft || run.partial || run.artifacts?.length)
      ? { ...run, draft: "", partial: "", artifacts: [] }
      : run,
  );
}

export function activeRuns(runs) {
  return runs.filter((run) => !isTerminal(run.state) && !run.unreachable);
}

export function phaseLabel(run) {
  if (!run) return "";
  if (run.unreachable) return "不可达";
  if (!isTerminal(run.state) && run.cancelRequestedAt) return PHASE_LABELS.stopping;
  return PHASE_LABELS[run.phase] ?? PHASE_LABELS[run.state] ?? run.state;
}

export function describeRunError(error) {
  if (!error) return "";
  const code = error.code ?? "error";
  const message = error.message ?? "";
  const source = error.source ? `（${error.source}）` : "";
  return `${code}${source}: ${message}`;
}

/**
 * Turn list for rendering: one turn per Run, ordered by the user message that
 * started it, with submissions not yet acknowledged at the end. Grouping by Run
 * keeps a queued second message from being interleaved with the first reply.
 */
export function buildTurns({ messages = [], runs = [], pending = [], limit = 300 } = {}) {
  const turns = [];
  const byRunId = new Map();

  for (const message of messages) {
    if (message.role !== "user" && !isPublishedReply(message)) continue;
    if (message.input_state === "unexecuted") {
      const turn = newEmptyTurn({ key: `unexecuted:${message.id}` });
      turn.userMessage = message;
      turns.push(turn);
      continue;
    }
    const runId = message.run_id ?? null;
    let turn = runId ? byRunId.get(runId) : null;
    if (!turn) {
      turn = newEmptyTurn(runId ? { key: runId, runId } : { key: `msg:${message.id}` });
      turns.push(turn);
      if (runId) byRunId.set(runId, turn);
    }
    if (message.role === "user") {
      if (!turn.userMessage) turn.userMessage = message;
      else turn.supplements.push(message);
    }
    else turn.assistantMessage = message;
  }

  for (const run of runs) {
    let turn = byRunId.get(run.id);
    if (!turn) {
      turn = newEmptyTurn({ key: run.id, runId: run.id });
      turns.push(turn);
      byRunId.set(run.id, turn);
    }
    turn.run = run;
  }

  for (const item of pending) {
    turns.push({
      ...newEmptyTurn({ key: `pending:${item.key}` }),
      pending: item,
    });
  }

  return turns.slice(-limit);
}

function newEmptyTurn({ key, runId = null }) {
  return { key, runId, userMessage: null, supplements: [], assistantMessage: null, run: null, pending: null };
}

/** Compact one-line summary of an event for the debug log. */
export function eventSummary(event, activeStep) {
  const data = event?.data ?? {};
  switch (event?.type) {
    case "run.created":
      return `trigger=${data.trigger ?? "?"} state=${data.state ?? "?"}`;
    case "task.proposed":
      return `proposal ${data.proposal_id ?? "?"}`;
    case "run.state":
      return `state=${data.state ?? "?"}`;
    case "step.started":
      return data.kind === "tool"
        ? `tool=${data.tool ?? "?"} iteration=${data.iteration ?? "?"}`
        : `model iteration=${data.iteration ?? "?"}`;
    case "step.finished": {
      const observation = data.observation;
      if (observation?.loop) {
        const { action, period, steps } = observation.loop;
        const labels = { observe: "检测到重复", warn: "已提示调整", repeat: "再次拦截重复调用" };
        return [labels[action], `周期 ${period}`, (steps ?? []).join(", ")].filter(Boolean).join(" · ");
      }
      const step = event.step_id && activeStep?.stepId === event.step_id ? activeStep : null;
      if (observation?.media_type === "text/markdown") {
        const chars = observation.char_range;
        const range = `从字符 ${observation.requested_start ?? 0} 读取`;
        const covered = chars ? `读取字符 ${chars.start}–${chars.end} / ${observation.total_chars}` : "";
        const next = observation.eof ? "已读完" : observation.next_char == null ? "" : `从字符 ${observation.next_char} 续读`;
        return [range, covered, next, ...(observation.warnings ?? [])].filter(Boolean).join(" · ");
      }
      if (step?.tool === "read_document" && observation) {
        const requested = observation.requested;
        const covered = `读取 ${observation.pages?.join("、") || "—"} / ${observation.total_pages ?? "?"} 页`;
        const range = requested ? `请求 ${requested.start}–${requested.end} 页` : "从首页读取";
        const next = observation.next_page ? `续读第 ${observation.next_page} 页` : "";
        return [range, covered, next, ...(observation.warnings ?? [])].filter(Boolean).join(" · ");
      }
      if (data.state === "failed") return `failed ${data.error?.code ?? ""}`.trim();
      return step?.iteration == null ? "succeeded" : `succeeded iteration=${step.iteration}`;
    }
    case "artifact.created":
      return data.name ?? data.file_id ?? "";
    case "inputs.applied":
      return `已加入 ${data.message_ids?.length ?? 0} 条补充消息`;
    case "context.stats":
      return `chars=${data.characters ?? "?"} messages=${data.messages ?? "?"} tool_results=${data.tool_results ?? "?"}`;
    case "message.delta": {
      const text = String(data.text ?? "");
      const head = text.length > 24 ? `${text.slice(0, 24)}…` : text;
      return `+${text.length} ${head.replace(/\s+/g, " ")}`;
    }
    case "run.finished":
      return data.error ? `state=${data.state} ${data.error.code}` : `state=${data.state}`;
    case "run.cancel_requested":
      return PHASE_LABELS.stopping;
    case "run.recovered":
      return "执行权已转移";
    case "run.recovery_result":
      return `接管 #${data.recovery_seq} · ${data.outcome}`;
    default:
      return "";
  }
}

/** Stored records are untrusted after a reload: keep only well-formed ones. */
export function sanitizeRuns(runs) {
  if (!Array.isArray(runs)) return [];
  const seen = new Set();
  const cleaned = [];
  for (const run of runs) {
    if (!run || typeof run.id !== "string" || !run.id || seen.has(run.id)) continue;
    seen.add(run.id);
    const base = createRunRecord({
      id: run.id,
      message: typeof run.message === "string" ? run.message : "",
      submittedAt: typeof run.submittedAt === "string" ? run.submittedAt : new Date().toISOString(),
      state: typeof run.state === "string" ? run.state : "queued",
      attachmentIds: attachmentIds(run.attachmentIds),
    });
    cleaned.push({
      ...base,
      phase: typeof run.phase === "string" ? run.phase : base.phase,
      cursor: Number.isFinite(run.cursor) && run.cursor >= 0 ? Math.floor(run.cursor) : 0,
      draft: !isTerminal(base.state) && typeof run.draft === "string" ? run.draft : "",
      artifacts: mergeArtifacts(run.artifacts),
      scheduleId: typeof run.scheduleId === "string" ? run.scheduleId : null,
      trigger: typeof run.trigger === "string" ? run.trigger : null,
      rerunOfRunId: typeof run.rerunOfRunId === "string" ? run.rerunOfRunId : null,
      taskId: typeof run.taskId === "string" ? run.taskId : null,
      taskSnapshot: typeof run.taskSnapshot?.instruction === "string" &&
        typeof run.taskSnapshot?.timezone === "string" ? run.taskSnapshot : null,
      scheduledFor: typeof run.scheduledFor === "string" ? run.scheduledFor : null,
      startedAt: typeof run.startedAt === "string" ? run.startedAt : null,
      partial: typeof run.partial === "string" ? run.partial : "",
      error: run.error ?? null,
      stepError: run.stepError ?? null,
      contextStats: run.contextStats ?? null,
      activeStep: run.activeStep ?? null,
      finishedAt: typeof run.finishedAt === "string" ? run.finishedAt : null,
      cancelRequestedAt: typeof run.cancelRequestedAt === "string" ? run.cancelRequestedAt : null,
      terminalReplayed: run.terminalReplayed === true,
      unreachable: run.unreachable === true,
    });
  }
  return cleaned;
}

export function sanitizePending(pending) {
  if (!Array.isArray(pending)) return [];
  return pending
    .filter((item) => item && typeof item.key === "string" && item.key)
    .map((item) => ({
      key: item.key,
      message: typeof item.message === "string" ? item.message : "",
      attachmentIds: attachmentIds(item.attachmentIds),
      createdAt: typeof item.createdAt === "string" ? item.createdAt : new Date().toISOString(),
      // Survives a reload so the retry/discard buttons come back with it.
      unconfirmed: item.unconfirmed === true,
    }));
}
