/**
 * Debug panel: the development identity, cursors, event log and the manual
 * "disconnect / resume" controls the acceptance criteria ask for. Rendered only
 * when `config.debug.enabled` is true.
 *
 * This pane re-renders once per second while a Run is live (the elapsed timers),
 * so every value is written through helpers that skip no-op updates, and the two
 * lists are rebuilt only when their content actually changed — a list rebuilt with
 * identical markup still resets its scroll position and flashes.
 */

import { describeRunError, eventSummary, phaseLabel, PHASE_LABELS } from "../runs.js?v=15";
import { formatTime, shortId } from "./format.js?v=5";
import { button, element } from "./panel.js?v=3";

const TEMPLATE = `
<section class="debug__section">
  <h2>连接</h2>
  <dl class="kv">
    <dt>SSE</dt><dd data-field="stream-status"></dd>
    <dt>当前 Run</dt><dd data-field="stream-run"></dd>
    <dt>游标</dt><dd data-field="stream-cursor"></dd>
    <dt>重连</dt><dd data-field="stream-attempt"></dd>
    <dt>错误</dt><dd data-field="stream-error"></dd>
  </dl>
  <div class="debug__actions">
    <button type="button" class="button" data-action="pause">断开 SSE</button>
    <button type="button" class="button" data-action="resume">续读 SSE</button>
  </div>
</section>
<section class="debug__section">
  <h2>资源</h2>
  <dl class="kv">
    <dt>身份</dt><dd data-field="identity"></dd>
    <dt>租户</dt><dd data-field="tenant"></dd>
    <dt>会话</dt><dd data-field="conversation"></dd>
    <dt>消息</dt><dd data-field="messages"></dd>
    <dt>待确认</dt><dd data-field="pending"></dd>
    <dt>API</dt><dd data-field="api"></dd>
  </dl>
</section>
<section class="debug__section" data-section="context">
  <h2>最近 context.stats</h2>
  <p class="debug__hint" data-field="context"></p>
</section>
<section class="debug__section">
  <h2>Run 记录</h2>
  <div data-list="runs"></div>
</section>
<section class="debug__section">
  <h2>事件日志 <button type="button" class="link-button" data-action="clear-events">清空</button></h2>
  <ol class="event-log" data-list="events"></ol>
</section>
<section class="debug__section">
  <h2>按 ID 恢复</h2>
  <div class="debug__field">
    <input type="text" data-input="conversation" placeholder="conv_...">
    <button type="button" class="button" data-action="adopt-conversation">切换会话</button>
  </div>
  <div class="debug__field">
    <input type="text" data-input="run" placeholder="run_...">
    <button type="button" class="button" data-action="adopt-run">续读 Run</button>
  </div>
  <p class="debug__hint">切换身份后再粘贴上一个身份的会话或 Run ID：会得到 404，且不会泄露资源是否存在。</p>
</section>
`;

function setText(node, value) {
  const next = value ?? "";
  if (node.textContent !== next) node.textContent = next;
}

export function createDebugPanel({
  root,
  apiBase,
  onPause,
  onResume,
  onAdoptConversation,
  onAdoptRun,
  onClearEvents,
  getTrace,
  getIdentity,
}) {
  root.innerHTML = TEMPLATE; // static markup only: no data is interpolated here
  const field = (name) => root.querySelector(`[data-field="${name}"]`);
  const list = (name) => root.querySelector(`[data-list="${name}"]`);
  const input = (name) => root.querySelector(`[data-input="${name}"]`);
  const action = (name) => root.querySelector(`[data-action="${name}"]`);
  const trace = createTraceDialog(getTrace, getIdentity);

  action("pause").addEventListener("click", () => onPause());
  action("resume").addEventListener("click", () => onResume());
  action("clear-events").addEventListener("click", () => onClearEvents());
  action("adopt-conversation").addEventListener("click", () => {
    const value = input("conversation").value.trim();
    if (value) onAdoptConversation(value);
  });
  action("adopt-run").addEventListener("click", () => {
    const value = input("run").value.trim();
    if (value) onAdoptRun(value);
  });

  let runsSignature = null;
  let eventsSignature = null;

  // The API base used to live in the chat header; it is a development detail, so
  // it belongs here with the other resource facts. Written once, not per render.
  setText(field("api"), apiBase ?? "");

  function render(state) {
    const stream = state.stream ?? {};
    setText(field("stream-status"), `${stream.status ?? "idle"}${stream.paused ? " (手动断开)" : ""}`);
    setText(field("stream-run"), stream.runId ? shortId(stream.runId, 12, 4) : "—");
    setText(field("stream-cursor"), String(stream.cursor ?? 0));
    setText(field("stream-attempt"), `${stream.attempt ?? 0} 次 · 自动重连${stream.autoReconnect ? "开" : "关"}`);
    setText(field("stream-error"), stream.error ?? "—");

    const paused = Boolean(stream.paused);
    if (action("pause").disabled !== paused) action("pause").disabled = paused;
    if (action("resume").disabled !== !paused) action("resume").disabled = !paused;

    setText(field("identity"), state.identity ?? "");
    setText(field("tenant"), state.conversation?.tenant_id ?? "—");
    setText(field("conversation"), state.conversationId ?? "—");
    setText(field("messages"), String(state.messages?.length ?? 0));
    setText(field("pending"), String(state.pending?.length ?? 0));

    renderContext(field("context"), state);

    const runs = state.runs ?? [];
    const nextRunsSignature = runs
      .map((run) => [run.id, run.state, run.phase, run.cursor, run.draft?.length ?? 0, run.partial?.length ?? 0, run.error?.code ?? "", run.unreachable ? 1 : 0].join(":"))
      .join("|");
    if (nextRunsSignature !== runsSignature) {
      runsSignature = nextRunsSignature;
      renderRuns(list("runs"), runs, trace.open);
    }

    const events = state.events ?? [];
    const nextEventsSignature = events.length === 0 ? "0" : `${events.length}:${events[0].seq}`;
    if (nextEventsSignature !== eventsSignature) {
      eventsSignature = nextEventsSignature;
      renderEvents(list("events"), events);
    }
  }

  return { render, openTrace: trace.open, syncIdentity: trace.syncIdentity };
}

function renderContext(node, state) {
  const withStats = (state.runs ?? []).filter((run) => run.contextStats);
  if (withStats.length === 0) {
    setText(node, "尚未收到 context.stats 事件。");
    return;
  }
  const latest = withStats[withStats.length - 1];
  const stats = latest.contextStats;
  setText(
    node,
    `${shortId(latest.id, 10, 4)} · 字符 ${stats.characters ?? "?"} · 消息 ${stats.messages ?? "?"} · 工具结果 ${stats.tool_results ?? "?"} · seq ${stats.seq}`,
  );
}

function renderRuns(container, runs, onTrace) {
  container.replaceChildren();
  if (runs.length === 0) {
    const empty = document.createElement("p");
    empty.className = "debug__hint";
    empty.textContent = "当前会话还没有 Run 记录。";
    container.append(empty);
    return;
  }
  for (const run of [...runs].reverse()) {
    const row = document.createElement("div");
    row.className = "debug__row";
    const id = document.createElement("code");
    id.textContent = shortId(run.id, 12, 4);
    id.title = run.id;
    const state = document.createElement("span");
    state.textContent = `${phaseLabel(run)} · state=${run.state}${run.unreachable ? " · 不可达" : ""}`;
    const meta = document.createElement("span");
    meta.className = "debug__hint";
    meta.textContent = `pg_seq=${run.cursor ?? 0} · draft ${run.draft?.length ?? 0} 字${run.partial ? ` · 已中断文本 ${run.partial.length} 字` : ""} · ${formatTime(run.submittedAt)}`;
    const error = document.createElement("span");
    error.className = "debug__hint";
    error.textContent = run.error ? describeRunError(run.error) : "";
    row.append(id, state, meta, error, button("诊断", () => onTrace(run.id)));
    container.append(row);
  }
}

const TRACE_LABELS = {
  "run.created": "提交 Run", "run.state": "开始执行", "run.finished": "Run 终态",
  "run.cancel_requested": "收到停止请求", "run.recovered": "执行权已转移",
  "run.recovery_result": "恢复结果", "step.started": "开始 Step", "step.finished": "结束 Step",
  "artifact.created": "发布产物",
};
const RECOVERY_LABELS = {
  retry_registered: "登记再次执行", reused_result: "复用已记录结果", verified_effect: "核实已有产物或草稿",
  completed: "续跑完成", cancelled: "取消收尾", failed: "恢复后失败",
};

function traceLine(event) {
  const data = event.data;
  const pieces = [`#${event.seq}`, formatTime(event.ts), TRACE_LABELS[event.type]];
  if (event.step_id) pieces.push(shortId(event.step_id));
  if (data.state) pieces.push(PHASE_LABELS[data.state] ?? data.state);
  if (data.error) pieces.push(`${data.error.category} · ${data.error.code}`);
  if (typeof data.ms === "number") pieces.push(`${data.ms} ms`);
  if (data.outcome) pieces.push(`接管 #${data.recovery_seq}`, RECOVERY_LABELS[data.outcome] ?? data.outcome);
  if (data.observation) pieces.push(eventSummary(event));
  if (data.name) pieces.push(data.name);
  return pieces.filter(Boolean).join(" · ");
}

function renderTrace(content, data) {
  const { run, steps, events } = data;
  const facts = [PHASE_LABELS[run.state] ?? run.state];
  if (run.cancel_requested_at) facts.push(`停止请求 ${formatTime(run.cancel_requested_at)}`);
  if (typeof run.elapsed_ms === "number") facts.push(`耗时 ${run.elapsed_ms} ms`);
  if (run.error) facts.push(`${run.error.category} · ${run.error.code}`);
  content.replaceChildren(element("p", null, facts.join(" · ")));
  if (steps.length) {
    content.append(element("h3", null, "Step 与尝试"));
    for (const step of steps) {
      const group = element("details", "run-trace__step");
      group.append(element("summary", null, [
        `第 ${step.iteration} 轮`, step.tool ?? (step.kind === "model" ? "模型" : "工具"),
        PHASE_LABELS[step.state] ?? step.state, shortId(step.id),
      ].join(" · ")));
      const items = element("ul");
      const registrations = step.attempt_registrations ?? [];
      if (!registrations.length) items.append(element("li", null, "尝试登记时间 未记录"));
      for (const entry of registrations) {
        items.append(element("li", null, `第 ${entry.attempt} 次已登记 · ${formatTime(entry.registered_at)}`));
      }
      for (const item of step.errors ?? []) {
        const retryAt = item.not_before ? ` · 最早再次尝试 ${formatTime(item.not_before)}` : "";
        items.append(element("li", null,
          `第 ${item.attempt} 次 · ${item.error.category} · ${item.error.code}${retryAt}`));
      }
      if (step.retry_wait > 0) items.append(element("li", null, `已授权等待 ${step.retry_wait} 秒`));
      if (typeof step.elapsed_ms === "number") items.append(element("li", null, `Step 耗时 ${step.elapsed_ms} ms`));
      items.append(element("li", null, step.result_recorded ? "结果已记录" : "结果 未记录"));
      group.append(items);
      content.append(group);
    }
  }
  content.append(element("h3", null, "执行时间线"));
  const timeline = element("ol", "run-trace__timeline");
  for (const event of events) timeline.append(element("li", null, traceLine(event)));
  content.append(timeline);
}

function createTraceDialog(getTrace, getIdentity) {
  const dialog = element("dialog", "panel-dialog run-trace");
  dialog.id = "run-trace-dialog";
  dialog.setAttribute("aria-labelledby", "run-trace-title");
  const body = element("div", "panel-dialog__body");
  const header = element("header", "panel-dialog__header");
  const title = element("h2", null, "运行诊断");
  title.id = "run-trace-title";
  const controls = element("div", "task-history__actions");
  const status = element("p", "panel-message");
  status.setAttribute("role", "status");
  const content = element("div", "run-trace__content");
  let selected = null;
  let request = null;
  let owner = null;
  controls.append(button("刷新", () => selected && void open(selected)), button("关闭", () => dialog.close()));
  header.append(title, controls);
  body.append(header, status, content);
  dialog.append(body);
  document.body.append(dialog);
  dialog.addEventListener("close", () => {
    request?.abort();
    selected = null;
    content.replaceChildren();
  });

  async function open(id) {
    if (!id) return;
    request?.abort();
    const pending = new AbortController();
    request = pending;
    owner = getIdentity();
    const identity = owner;
    if (selected !== id) content.replaceChildren();
    selected = id;
    title.textContent = `运行诊断 · ${shortId(id)}`;
    title.title = id;
    status.textContent = "读取诊断中…";
    if (!dialog.open) dialog.showModal();
    try {
      const data = await getTrace(id, pending.signal);
      if (request !== pending || !dialog.open || identity !== getIdentity()) return;
      renderTrace(content, data);
      status.textContent = "";
    } catch (error) {
      if (request === pending && dialog.open && identity === getIdentity() && !pending.signal.aborted) {
        status.textContent = `读取诊断失败：${error.message}`;
      }
    }
  }

  return {
    open,
    syncIdentity(identity) {
      if (dialog.open && owner !== identity) dialog.close();
    },
  };
}

function renderEvents(container, events) {
  const scrollTop = container.scrollTop;
  container.replaceChildren();
  if (events.length === 0) {
    const empty = document.createElement("li");
    empty.className = "debug__hint";
    empty.textContent = "暂无事件。";
    container.append(empty);
    return;
  }
  for (const event of events) {
    const row = document.createElement("li");
    const seq = document.createElement("span");
    seq.className = "seq";
    seq.textContent = `#${event.seq}`;
    const type = document.createElement("span");
    type.className = "type";
    type.textContent = event.type;
    const summary = document.createElement("span");
    summary.className = "summary";
    summary.textContent = event.summary;
    row.append(seq, type, summary);
    container.append(row);
  }
  container.scrollTop = scrollTop;
}
