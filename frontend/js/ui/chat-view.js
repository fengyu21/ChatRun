/**
 * Message list rendering.
 *
 * 每轮复用原有 DOM。流式 Markdown 合并更新，计时和状态变化跳过正文写入。
 */

import { attachmentIds, formatSize, mergeArtifacts } from "../files.js";
import { describeRunError, isTerminal, phaseLabel, replyText } from "../runs.js?v=16";
import { formatDuration, formatScheduledTime, truncate } from "./format.js?v=5";
import { renderMarkdown } from "./markdown.js";
import { button as fileButton, moreMenu } from "./panel.js?v=3";
import { proposalLabel } from "./tasks.js?v=9";

const MARKDOWN_INTERVAL_MS = 80;

const EXAMPLES = [
  "搜索 AI Agent 的最新进展，并整理关键引用",
  "把这轮 Run 的事件顺序总结成三句话",
  "解释一下 SSE 断线续读是怎么工作的",
];

export function createChatView({
  root, onRetryPending, onDiscardPending, onResend, onExample, getFile, getSchedule, onDownload, onPreview,
  getProposals, onOpenProposal, onStop, onTrace, onRestoreUnexecuted,
}) {
  const transcript = document.createElement("div");
  transcript.className = "transcript";
  const empty = createEmptyState(onExample);
  transcript.append(empty);
  root.append(transcript);

  const cache = new Map();
  const pendingMarkdown = new Map();
  let scopedIdentity = null;
  let renderedOrder = "";
  let markdownTimer = null;

  const nearBottom = () => root.scrollHeight - root.scrollTop - root.clientHeight < 140;

  function flushMarkdown() {
    markdownTimer = null;
    if (!pendingMarkdown.size) return;
    const stick = nearBottom();
    for (const [node, text] of pendingMarkdown) setAssistantReply(node, text, true);
    pendingMarkdown.clear();
    if (stick) root.scrollTop = root.scrollHeight;
  }

  function updateAssistantReply(node, text, markdown, streaming) {
    // 首段立即显示。结束时同步写入最新内容，并作废等待中的草稿。
    if (!streaming || !node.renderedMarkdown) {
      pendingMarkdown.delete(node);
      setAssistantReply(node, text, markdown);
    } else if (node.renderedText === text) {
      pendingMarkdown.delete(node);
    } else {
      pendingMarkdown.set(node, text);
      markdownTimer ??= setTimeout(flushMarkdown, MARKDOWN_INTERVAL_MS);
    }
  }

  function render(state) {
    if (scopedIdentity !== state.identity) {
      for (const node of cache.values()) node.element.remove();
      cache.clear();
      pendingMarkdown.clear();
      renderedOrder = "";
      scopedIdentity = state.identity;
    }
    const stick = nearBottom();
    const turns = state.turns ?? [];
    const seen = new Set();
    for (const turn of turns) {
      seen.add(turn.key);
      let node = cache.get(turn.key);
      if (!node) {
        node = createTurnNode({ onRetryPending, onDiscardPending, onResend, onStop, onTrace, onRestoreUnexecuted });
        // One-off enter animation. animationend can be missed (reduced motion, a
        // background tab that never composites), so a timer removes it as well.
        node.element.classList.add("turn--enter");
        const dropEnter = () => node.element.classList.remove("turn--enter");
        node.element.addEventListener("animationend", dropEnter, { once: true });
        setTimeout(dropEnter, 600);
        cache.set(turn.key, node);
      }
      updateTurnNode(node, turn, updateAssistantReply, { getFile, getSchedule, onDownload, onPreview });
      renderProposals(node, getProposals?.(turn.runId) ?? [], onOpenProposal);
    }
    for (const [key, node] of cache) {
      if (!seen.has(key)) {
        pendingMarkdown.delete(node);
        node.element.remove();
        cache.delete(key);
      }
    }
    const order = turns.map((turn) => turn.key).join("\u0000");
    if (order !== renderedOrder) {
      for (const turn of turns) transcript.append(cache.get(turn.key).element);
      renderedOrder = order;
    }
    const isEmpty = turns.length === 0 && !state.conversation?.tasks?.length;
    setHidden(empty, !isEmpty);
    setData(root, "empty", isEmpty ? "true" : "false");
    if (stick) root.scrollTop = root.scrollHeight;
  }

  /**
   * The one-second tick. It refreshes the elapsed labels only — never the
   * transcript — so a slow Run visibly stays alive without the page repainting.
   */
  function renderElapsed(state) {
    const now = Date.now();
    for (const turn of state.turns ?? []) {
      const run = turn.run;
      if (!run || isTerminal(run.state)) continue;
      const node = cache.get(turn.key);
      if (node) setText(node.statusTimer, elapsedLabel(run, now));
    }
  }

  return { render, renderElapsed };
}

function elapsedLabel(run, now) {
  if (!run.submittedAt) return "";
  const started = Date.parse(run.submittedAt);
  return Number.isFinite(started) ? `用时 ${formatDuration(now - started)}` : "";
}

function createEmptyState(onExample) {
  const box = el("div", "empty");
  const title = el("h2", "empty__title");
  title.textContent = "开始一轮对话";
  const text = el("p", "empty__text");
  text.textContent = "输入消息或添加 PDF，开始你的对话。";
  const list = el("div", "empty__examples");
  for (const example of EXAMPLES) {
    const chip = el("button", "chip");
    chip.type = "button";
    chip.textContent = example;
    chip.addEventListener("click", () => onExample?.(example));
    list.append(chip);
  }
  box.append(title, text, list);
  return box;
}

function el(tag, className) {
  const node = document.createElement(tag);
  if (className) node.className = className;
  return node;
}

/** No-op writes are skipped: identical text still costs a repaint and kills selection. */
function setText(node, value) {
  const next = value ?? "";
  if (node.textContent !== next) node.textContent = next;
}

function setHidden(node, hidden) {
  if (node.hidden !== hidden) node.hidden = hidden;
}

function setData(node, name, value) {
  const next = value ?? "";
  if (node.dataset[name] !== next) node.dataset[name] = next;
}

function makeRow(role, label, textTag = "p") {
  const row = el("div", `row row--${role}`);
  row.setAttribute("role", "group");
  row.setAttribute("aria-label", label);
  const bubble = el("div", `bubble bubble--${role}`);
  const text = el(textTag, "bubble__text");
  bubble.append(text);
  row.append(bubble);
  return { row, bubble, text };
}

function createTurnNode({ onRetryPending, onDiscardPending, onResend, onStop, onTrace, onRestoreUnexecuted }) {
  const element = el("article", "turn");

  const user = makeRow("user", "你的消息");
  const attachments = el("div", "message-files message-files--attachments");
  user.bubble.prepend(attachments);
  const restore = fileButton("恢复本轮未执行消息", () => onRestoreUnexecuted?.(element.dataset.unexecutedRun));
  restore.dataset.action = "restore-unexecuted";
  user.bubble.append(restore);
  const supplements = el("div", "turn-supplements");

  const assistant = makeRow("assistant", "助手回复", "div");
  const schedule = el("p", "schedule-origin");
  const instruction = el("details", "schedule-instruction-detail");
  const instructionLabel = el("summary");
  instructionLabel.textContent = "当期任务指令";
  const instructionText = el("p");
  instruction.append(instructionLabel, instructionText);
  const artifacts = el("div", "message-files");
  const replyContent = el("div", "reply-content");
  const caret = el("span", "caret");
  caret.setAttribute("aria-hidden", "true");
  caret.hidden = true;
  assistant.text.append(replyContent, caret);
  const foot = el("div", "bubble__foot");
  const noticeTag = el("span", "tag tag--warn");
  noticeTag.textContent = "已中断";
  noticeTag.hidden = true;
  const copy = el("button", "button button--ghost copy-button");
  copy.type = "button";
  copy.title = "复制";
  copy.setAttribute("aria-label", "复制回复");
  copy.innerHTML = `<svg viewBox="0 0 24 24" width="16" height="16" fill="none" stroke="currentColor"
    stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true" focusable="false">
    <path class="copy-button__icon" d="M6 16H5a2 2 0 0 1-2-2V5a2 2 0 0 1 2-2h9a2 2 0 0 1 2 2v1"/>
    <rect class="copy-button__icon" x="8" y="8" width="13" height="13" rx="2"/>
    <path class="copy-button__check" d="m5 12 4 4L19 6"/>
  </svg>`;
  copy.hidden = true;
  const more = el("div");
  const [moreTrigger, menu] = moreMenu("本轮运行", [
    { text: "诊断", action: () => onTrace?.(element.dataset.runId) },
  ]);
  moreTrigger.dataset.action = "run-more";
  menu.firstElementChild.dataset.action = "trace-run";
  more.append(moreTrigger, menu);
  foot.append(noticeTag, copy, more);
  assistant.bubble.prepend(schedule, instruction);
  assistant.bubble.append(artifacts, foot);
  const status = el("div", "run-status");
  const dot = el("span", "pill-dot");
  const statusLabel = el("span", "run-status__label");
  const statusTimer = el("span", "run-status__timer");
  const actions = el("span", "run-status__actions");
  const retry = el("button", "link-button");
  retry.type = "button";
  retry.textContent = "用同一幂等键重试";
  const discard = el("button", "link-button");
  discard.type = "button";
  discard.textContent = "丢弃";
  actions.append(retry, discard);
  const stop = fileButton("停止", async () => {
    stop.disabled = true;
    try {
      const result = await onStop?.(element.dataset.runId);
      if (!result) stop.disabled = false;
    } catch {
      stop.disabled = false;
    }
  });
  stop.dataset.action = "stop-run";
  status.append(dot, statusLabel, statusTimer, actions, stop);

  const failure = makeRow("assistant", "回复错误");
  failure.bubble.classList.add("bubble--error");
  failure.text.classList.add("bubble__text--error");
  const failureDetail = el("p", "bubble__error-detail");
  const failureAction = el("button", "link-button");
  failureAction.type = "button";
  failureAction.textContent = "重发这条消息";
  failureAction.hidden = true;
  failure.bubble.append(failureDetail, failureAction);

  const proposals = el("div", "task-proposal-entries");
  proposals.hidden = true;
  element.append(user.row, supplements, assistant.row, proposals, status, failure.row);

  retry.addEventListener("click", () => onRetryPending?.(element.dataset.pendingKey));
  discard.addEventListener("click", () => onDiscardPending?.(element.dataset.pendingKey));

  const record = {
    element,
    user,
    assistant,
    failure,
    userText: user.text,
    attachments,
    supplements,
    artifacts,
    proposals,
    schedule,
    instruction,
    instructionText,
    assistantText: assistant.text,
    replyContent,
    renderedText: "",
    renderedMarkdown: false,
    caret,
    foot,
    copy,
    more,
    noticeTag,
    status,
    statusLabel,
    statusTimer,
    dot,
    stop,
    actions,
    retry,
    restore,
    failureTitle: failure.text,
    failureDetail,
    failureAction,
    resendText: "",
    resendAttachments: [],
    copyText: "",
  };
  failureAction.addEventListener("click", () => onResend?.(record.resendText, record.resendAttachments));
  let copyFeedbackTimer;
  copy.addEventListener("click", async () => {
    if (!navigator.clipboard) return;
    try {
      await navigator.clipboard.writeText(record.copyText);
    } catch {
      return;
    }
    copy.dataset.copied = "true";
    copy.title = "已复制";
    copy.setAttribute("aria-label", "已复制回复");
    clearTimeout(copyFeedbackTimer);
    copyFeedbackTimer = setTimeout(() => {
      delete copy.dataset.copied;
      copy.title = "复制";
      copy.setAttribute("aria-label", "复制回复");
    }, 1500);
  });
  return record;
}

function renderProposals(node, proposals, onOpen) {
  const signature = JSON.stringify(proposals.map((item) => [item.id, item.status, item.revision, item.target_available]));
  if (node.proposalsSignature === signature) return;
  node.proposalsSignature = signature;
  node.proposals.hidden = proposals.length === 0;
  node.proposals.replaceChildren(...proposals.map((item) => {
    const row = el("div", "task-proposal-entry");
    const open = fileButton(item.parameters.title, () => onOpen?.(item.id));
    open.dataset.proposalId = item.id;
    const status = el("span", "panel-message");
    status.textContent = proposalLabel(item);
    row.append(open, status);
    return row;
  }));
}

function setAssistantReply(node, text, markdown) {
  if (node.renderedText === text && node.renderedMarkdown === markdown) return;
  if (markdown) node.replyContent.innerHTML = renderMarkdown(text);
  else node.replyContent.textContent = text;
  const lastBlock = node.replyContent.lastElementChild;
  const caretParent = lastBlock?.tagName === "P" ? lastBlock : node.assistantText;
  if (node.caret.parentNode !== caretParent) caretParent.append(node.caret);
  node.replyContent.classList.toggle("reply-content--markdown", markdown);
  node.renderedText = text;
  node.renderedMarkdown = markdown;
}

function renderMessageFiles(root, files, { onDownload, onPreview }) {
  const signature = JSON.stringify(files.map(({ id, name, size_bytes, kind }) => [id, name, size_bytes, kind]));
  if (root.dataset.files === signature) return;
  root.dataset.files = signature;
  setHidden(root, files.length === 0);
  root.replaceChildren(...files.map((file) => {
    const card = el("div", "message-file");
    card.dataset.fileId = file.id;
    const details = el("div", "resource-card__info");
    const name = el("strong", "resource-name");
    name.textContent = file.name;
    const metadata = el("span", "resource-meta");
    metadata.textContent = [file.kind === "artifact" ? "Markdown 报告" : "PDF 附件", formatSize(file.size_bytes)]
      .filter(Boolean).join(" · ");
    details.append(name, metadata);
    card.append(details);
    const actions = el("div", "resource-actions");
    if (file.kind === "artifact" && onPreview) actions.append(fileButton("预览", () => onPreview(file)));
    if (file.name && !file.unknown && onDownload) actions.append(fileButton("下载", () => void onDownload(file)));
    card.append(actions);
    return card;
  }));
}

function attachmentFiles(ids, fileActions) {
  return ids.map((id) => fileActions.getFile?.(id) ?? { id, name: "PDF 附件", unknown: true });
}

function renderSupplements(root, messages, fileActions) {
  const entries = messages.map((message) => ({
    id: message.id,
    text: message.content,
    pending: message.input_state === "pending",
    files: attachmentFiles(attachmentIds(message.attachment_ids), fileActions),
  }));
  const signature = JSON.stringify(entries);
  if (root.dataset.messages === signature) return;
  root.dataset.messages = signature;
  setHidden(root, entries.length === 0);
  root.replaceChildren(...entries.map(({ text, pending, files }) => {
    const row = makeRow("user", "补充消息");
    const label = el("p", "supplement-label");
    label.textContent = pending ? "补充 · 等待处理" : "补充";
    const attachments = el("div", "message-files message-files--attachments");
    row.bubble.prepend(label, attachments);
    setText(row.text, truncate(text));
    renderMessageFiles(attachments, files, fileActions);
    return row.row;
  }));
}

function updateTurnNode(node, turn, updateAssistantReply, fileActions) {
  const run = turn.run;
  const pending = turn.pending;
  const userText = turn.userMessage?.content ?? pending?.message ?? run?.message ?? "";
  const attachments = attachmentIds(turn.userMessage?.attachment_ids ?? pending?.attachmentIds ?? run?.attachmentIds);
  const files = attachmentFiles(attachments, fileActions);
  for (const id of turn.userMessage?.unavailable_attachment_ids ?? []) {
    files.push({ id, name: "文件已失效", unknown: true });
  }
  const unexecuted = turn.userMessage?.input_state === "unexecuted";
  const artifacts = mergeArtifacts(run?.artifacts, turn.assistantMessage?.artifacts);
  const scheduleId = turn.assistantMessage?.schedule_id ?? run?.scheduleId;
  const trigger = turn.assistantMessage?.trigger ?? run?.trigger;
  const taskId = turn.assistantMessage?.task_id ?? run?.taskId;
  const scheduledFor = turn.assistantMessage?.scheduled_for ?? run?.scheduledFor;
  const plan = scheduleId ? fileActions.getSchedule?.(scheduleId) : null;
  const snapshot = turn.assistantMessage?.task_snapshot ?? run?.taskSnapshot;
  const timezone = snapshot?.timezone ?? plan?.timezone;
  const latestRun = plan?.latest_run;
  const startedAt = run?.startedAt ?? (latestRun?.id === turn.runId ? latestRun?.started_at : null);

  setData(node.element, "turnKey", turn.key);
  setData(node.element, "runId", turn.runId);
  setData(node.element, "pendingKey", pending?.key);
  setData(node.element, "unexecutedRun", unexecuted ? turn.userMessage.run_id : null);
  setData(node.element, "phase", run ? run.phase : pending ? "awaiting_ack" : "");
  setData(node.element, "owner", pending ? "user" : "assistant");

  setHidden(node.user.row, !userText && !attachments.length);
  setText(node.userText, truncate(userText));
  setHidden(node.restore, !unexecuted);
  renderMessageFiles(node.attachments, files, fileActions);
  renderSupplements(node.supplements, turn.supplements ?? [], fileActions);
  renderMessageFiles(node.artifacts, artifacts, fileActions);

  const origin = [
    trigger === "rerun" ? "任务重跑" : trigger === "schedule" || scheduleId ? "定时任务" : "任务运行",
    scheduledFor && `计划 ${formatScheduledTime(scheduledFor, timezone)}`,
    startedAt && `开始 ${formatScheduledTime(startedAt, timezone)}`,
  ].filter(Boolean).join(" · ");
  setHidden(node.schedule, !taskId && !scheduleId);
  setText(node.schedule, taskId || scheduleId ? origin : "");
  setHidden(node.instruction, !snapshot?.instruction);
  setText(node.instructionText, snapshot?.instruction ?? "");

  const assistantContent = replyText(turn.assistantMessage);
  const draft = run?.draft ?? "";
  const terminal = run ? isTerminal(run.state) : false;
  const live = Boolean(run && !terminal && assistantContent === null);
  const failed = Boolean(run && terminal && run.state !== "succeeded" && !assistantContent);
  // Text a failed Run already streamed stays visible, marked as incomplete.
  const cancelled = run?.state === "cancelled";
  const partial = failed ? run.partial || (cancelled ? draft : "") : "";
  // `||`, not `??`: an empty partial must fall through to the live draft.
  const assistantText = assistantContent ?? (partial || draft);

  const showAssistant = Boolean(assistantText || live || artifacts.length || taskId || scheduleId);
  const hasRun = Boolean(turn.runId);
  setHidden(node.assistant.row, !showAssistant);
  const shown = assistantText || (live ? "…" : "");
  const markdown = Boolean(assistantText && !failed);
  const streaming = live && assistantContent === null && Boolean(draft);
  updateAssistantReply(node, shown, markdown, streaming);
  setHidden(node.caret, !(live && draft));
  node.assistantText.classList.toggle("bubble__text--pending", !assistantText && live);
  setData(node.assistant.bubble, "final", assistantContent !== null ? "true" : "false");
  setHidden(node.noticeTag, !partial && !turn.assistantMessage?.interrupted);
  setText(node.noticeTag, cancelled ? "已取消 · 未完成" : "已中断");
  setHidden(node.copy, !assistantText);
  setHidden(node.more, !hasRun);
  const moreContainer = showAssistant ? node.foot : node.status;
  if (node.more.parentNode !== moreContainer) moreContainer.append(node.more);
  setHidden(node.foot, !assistantText && !hasRun);
  node.copyText = assistantText;

  const label = unexecuted ? "未执行" : run ? phaseLabel(run) : pending
    ? (pending.unconfirmed ? "未确认" : "提交中") : "";
  const settled = Boolean(terminal && run?.state === "succeeded" && assistantContent);
  const statusText = settled ? "" : label;
  setHidden(node.status, !statusText && (showAssistant || !hasRun));
  setHidden(node.dot, !statusText);
  setText(node.statusLabel, statusText);
  setHidden(node.stop, !live || run.unreachable);
  node.stop.disabled = Boolean(run?.cancelRequestedAt);
  setText(node.statusTimer, live ? elapsedLabel(run, Date.now()) : "");
  setHidden(node.actions, !pending?.unconfirmed);

  setHidden(node.failure.row, !failed);
  setHidden(node.failureAction, !failed || !userText);
  node.resendText = userText;
  node.resendAttachments = attachments;
  if (failed) {
    setText(node.failureTitle, cancelled ? "本轮已取消" : run.state === "failed" ? "本轮 Run 失败" : `本轮 Run ${run.state}`);
    const error = describeRunError(run.error ?? run.stepError);
    setText(node.failureDetail, `${error}${run.error?.retryable ? " · 可重试" : ""}`);
  }
}

// There is no page-level status line any more: each turn carries its own phase
// pill, and the SSE state lives in the debug pane. A summary bar across the top of
// the transcript was dev chrome sitting in the middle of the conversation.
