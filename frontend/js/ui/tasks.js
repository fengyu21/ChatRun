import { MAX_ATTACHMENTS, newOperationKey } from "../files.js";
import { isTerminal, PHASE_LABELS } from "../runs.js?v=15";
import { formatScheduledTime } from "./format.js?v=5";
import { button, element, setStatus } from "./panel.js?v=3";
import { createTaskProposal, renderAttachmentChoices, taskError } from "./task-proposal.js?v=6";

const WEEKDAYS = ["", "周一", "周二", "周三", "周四", "周五", "周六", "周日"];
const DISABLED_REASONS = {
  membership_inactive: "成员资格已失效",
  resource_unavailable: "会话已不可用",
  unsupported_attachment: "任务附件仅支持可读的 PDF 或本人已发布的 Markdown 报告",
};

export function proposalLabel(proposal) {
  if (proposal.status === "rejected") return "已拒绝";
  if (proposal.status === "pending") return "待确认";
  return proposal.target_available ? "已确认" : "任务会话已删除";
}

function runTiming(plan) {
  if (!plan) return "";
  const weekly = `每${WEEKDAYS[plan.weekday]} ${plan.local_time} · ${plan.timezone}`;
  if (plan.enabled) return `${weekly} · 下次 ${formatScheduledTime(plan.next_run_at, plan.timezone)}`;
  return [weekly, "已停用", DISABLED_REASONS[plan.disabled_reason]].filter(Boolean).join(" · ");
}

export function createTasks({
  api, getSchedule, editSchedule, onOpenConversation, onRun, onProposals, onConfirmed, onTaskEdited, onStop, onTrace,
}) {
  const id = (name) => document.getElementById(name);
  const list = id("task-list");
  const listStatus = id("task-list-status");
  const target = id("conversation-tasks");
  const detail = id("task-detail-dialog");
  const detailContent = id("task-detail-content");
  const detailStatus = id("task-detail-status");
  const detailForm = id("task-detail-form");
  const detailFields = id("task-detail-fields");
  const scheduleSection = id("task-schedule");
  const scheduleEdit = id("task-schedule-edit");
  const scheduleDisable = id("task-schedule-disable");
  const scheduleDelete = id("task-schedule-delete");
  const runHistory = id("task-run-history");
  const pending = new Map();
  const source = new Map();
  const seenEvents = new Set();
  const inflight = new Set();
  const operations = new Map();
  let state = null;
  let owner = null;
  let library = null;
  let detailTask = null;
  let detailVersion = 0;
  let libraryVersion = 0;
  let sourceVersion = 0;
  let busy = false;
  let historyTimer = null;
  let stopping = null;
  let attachmentChoices = null;

  const proposal = createTaskProposal({
    api, onOpenConversation,
    isCurrent() {
      const active = owner;
      return () => active === owner;
    },
    onUpdate: updateProposal,
  });

  function renderLibrary() {
    const rows = [];
    const weeklyDrafts = [...pending.values()].filter((draft) => draft.parameters.mode === "weekly");
    const scheduled = library?.filter((task) => task.schedule);
    if (weeklyDrafts.length) {
      rows.push(element("h3", "task-list__heading", "待确认"));
      for (const draft of weeklyDrafts) {
        const open = button(draft.parameters.title, () => void proposal.open(draft.id), "sidebar__item sidebar__item-title");
        open.dataset.proposalId = draft.id;
        rows.push(open);
      }
    }
    if (scheduled?.length) {
      for (const task of scheduled) {
        const open = button("", () => void openTask(task.id), "sidebar__item");
        open.dataset.taskId = task.id;
        open.append(element("strong", "sidebar__item-title", task.title));
        if (task.schedule) {
          const metaClass = "sidebar__item-meta task-list__schedule";
          open.append(element("span", metaClass, runTiming(task.schedule)));
          const latest = getSchedule(task.schedule.id)?.latest_run;
          if (latest) {
            const recent = element("span", metaClass, `最近定时运行 · ${PHASE_LABELS[latest.state] ?? latest.state}`);
            recent.title = [
              `计划 ${formatScheduledTime(latest.scheduled_for, task.schedule.timezone)}`,
              latest.started_at && `开始 ${formatScheduledTime(latest.started_at, task.schedule.timezone)}`,
            ].filter(Boolean).join(" · ");
            open.append(recent);
          }
        }
        rows.push(open);
      }
    } else if (library && !rows.length) {
      rows.push(element("p", "panel-message sidebar__notice", "暂无定时任务"));
    }
    list.replaceChildren(...rows);
  }

  function renderTarget(preferConversation = false) {
    const conversationId = state?.conversationId;
    const current = state?.conversation?.tasks ?? [];
    const linked = preferConversation ? current : library?.filter((task) => task.conversation_id === conversationId) ?? current;
    const rows = (state?.ready ? linked : []).map((task) => {
      const row = element("div", "conversation-task");
      const open = button(task.title, () => void openTask(task.id));
      open.dataset.taskId = task.id;
      row.append(open);
      if (task.schedule) row.append(element("p", "panel-message", runTiming(task.schedule)));
      return row;
    });
    target.replaceChildren(...rows);
    target.hidden = !rows.length;
  }

  async function refreshLibrary() {
    if (!state?.ready) return;
    const token = ++libraryVersion;
    if (!library) setStatus(listStatus, "读取任务中…");
    try {
      const [tasks, drafts] = await Promise.all([api.listTasks(), api.listProposals({ status: "pending" })]);
      if (token !== libraryVersion) return;
      library = tasks;
      pending.clear();
      for (const draft of drafts) pending.set(draft.id, draft);
      setStatus(listStatus);
      renderLibrary();
      renderTarget();
    } catch (error) {
      if (token === libraryVersion) setStatus(listStatus, `读取任务失败。${taskError(error)}`, true);
    }
  }

  function updateProposal(draft) {
    const previous = source.get(draft.id) ?? pending.get(draft.id);
    if (draft.status === "pending") pending.set(draft.id, draft);
    else pending.delete(draft.id);
    if (draft.source_conversation_id === state?.conversationId) {
      source.set(draft.id, draft);
      onProposals();
    }
    renderLibrary();
    if (!previous || previous.revision !== draft.revision || previous.status !== draft.status) void refreshLibrary();
    if (draft.status === "confirmed" && previous?.status !== "confirmed") onConfirmed();
  }

  async function refreshSource(conversationId) {
    const token = ++sourceVersion;
    const before = new Map(source);
    try {
      const drafts = await api.listProposals({ conversation_id: conversationId });
      if (token !== sourceVersion) return;
      for (const draft of drafts) {
        if (source.get(draft.id) === before.get(draft.id)) source.set(draft.id, draft);
        seenEvents.add(draft.id);
      }
      onProposals();
    } catch (error) {
      if (token === sourceVersion && error.status !== 404) {
        onProposals(`读取任务提议失败。${taskError(error)}`);
      }
    }
  }

  async function onProposal(id, conversationId) {
    if (seenEvents.has(id) || inflight.has(id)) return;
    const identity = owner;
    inflight.add(id);
    try {
      const draft = await api.getProposal(id);
      if (identity !== owner || state.conversationId !== conversationId) return;
      const firstDisplay = !seenEvents.has(id);
      seenEvents.add(id);
      updateProposal(draft);
      if (firstDisplay && draft.status === "pending" && !document.querySelector("dialog[open]")) {
        void proposal.open(id);
      }
    } catch (error) {
      if (identity === owner && state.conversationId === conversationId && error.status !== 404) {
        onProposals(`读取任务提议失败。${taskError(error)}`);
      }
    } finally {
      inflight.delete(id);
    }
  }

  function sync(next) {
    const identityChanged = owner?.identity !== next.identity;
    const conversationChanged = next.conversationId !== state?.conversationId;
    const becameReady = next.ready && !state?.ready;
    state = next;
    if (identityChanged) {
      owner = { identity: next.identity };
      libraryVersion += 1;
      detailVersion += 1;
      library = null;
      pending.clear();
      operations.clear();
      seenEvents.clear();
      inflight.clear();
      proposal.reset();
      if (detail.open) detail.close();
      detailTask = null;
      detailContent.hidden = true;
      detailForm.reset();
      id("task-detail-title").textContent = "任务详情";
      id("task-detail-schedule").textContent = "";
      id("task-detail-files").replaceChildren();
      runHistory.replaceChildren();
      setStatus(detailStatus);
      renderLibrary();
      setStatus(listStatus);
    }
    if (identityChanged || conversationChanged || becameReady) {
      sourceVersion += 1;
      source.clear();
      if (next.ready && next.conversationId) void refreshSource(next.conversationId);
      renderTarget(true);
    }
    if (next.ready && (identityChanged || becameReady)) void refreshLibrary();

  }

  function updateDetailControls() {
    detailFields.disabled = busy;
    id("task-detail-save").disabled = busy;
    id("task-detail-run").disabled = busy;
    id("task-detail-open").disabled = busy;
    scheduleEdit.disabled = scheduleDisable.disabled = scheduleDelete.disabled = busy;
    for (const control of runHistory.querySelectorAll("button")) {
      control.disabled = busy || control.dataset.waiting === "true";
    }
  }

  function renderSchedule() {
    const plan = detailTask.schedule;
    scheduleSection.hidden = !plan;
    scheduleDisable.hidden = !plan?.enabled;
    setStatus(id("task-detail-schedule"), runTiming(plan));
  }

  function renderHistory(records) {
    const rows = records.map((run) => {
      const row = element("article", "task-history__row");
      const snapshot = element("details");
      const origin = { schedule: "定时", task: "任务", rerun: "重跑" }[run.trigger] ?? "任务";
      const phase = !isTerminal(run.state) && run.cancel_requested_at ? "stopping" : run.state;
      snapshot.append(
        element("summary", null, `${origin} · ${PHASE_LABELS[phase] ?? phase} · ${formatScheduledTime(run.created_at)}`),
        element("p", null, run.task_snapshot?.instruction ?? ""),
      );
      if (run.rerun_of_run_id) snapshot.append(element("small", null, `原运行 ${run.rerun_of_run_id}`));
      row.dataset.runId = run.id;
      row.append(snapshot);
      const actions = element("div", "task-history__actions");
      const trace = button("诊断", () => onTrace?.(run.id));
      trace.dataset.action = "trace-run";
      actions.append(trace);
      if (isTerminal(run.state)) {
        const rerun = button("重跑", () => void queue(run.id, true));
        rerun.dataset.action = "rerun-task";
        actions.append(rerun);
      }
      else {
        const stop = button("停止", () => void stopHistoryRun(run.id));
        stop.dataset.action = "stop-run";
        stop.disabled = Boolean(run.cancel_requested_at || stopping === run.id);
        stop.dataset.waiting = String(stop.disabled);
        actions.append(stop);
      }
      row.append(actions);
      return row;
    });
    runHistory.replaceChildren(...rows);
    if (!rows.length) runHistory.append(element("p", "panel-message", "暂无运行"));
  }

  function refreshRunHistory() {
    clearTimeout(historyTimer);
    if (!detail.open || !detailTask?.runs.some((run) => !isTerminal(run.state))) return;
    const token = detailVersion;
    const taskId = detailTask.id;
    historyTimer = setTimeout(async () => {
      try {
        const latest = await api.getTask(taskId);
        if (token !== detailVersion || !detail.open || stopping) return;
        const before = detailTask.runs;
        const updated = latest.runs;
        const stamp = (rows) => JSON.stringify(rows.map((row) => [row.id, row.state, row.cancel_requested_at]));
        if (stamp(before) !== stamp(updated)) {
          detailTask.runs = updated;
          renderHistory(updated);
          updateDetailControls();
        }
      } catch {
        // 详情保留上一次服务端状态，待下一次刷新。
      } finally {
        if (token === detailVersion) refreshRunHistory();
      }
    }, 1000);
  }

  async function stopHistoryRun(runId) {
    if (stopping || !detailTask) return;
    const token = detailVersion;
    stopping = runId;
    renderHistory(detailTask.runs);
    try {
      const payload = await onStop?.(runId);
      if (!payload || token !== detailVersion || !detail.open) return;
      detailTask.runs = detailTask.runs.map((run) => run.id === runId ? { ...run, ...payload } : run);
    } catch (error) {
      if (token === detailVersion && detail.open) setStatus(detailStatus, taskError(error), true);
    } finally {
      if (token === detailVersion) {
        stopping = null;
        if (detail.open) {
          renderHistory(detailTask.runs);
          updateDetailControls();
          refreshRunHistory();
        }
      }
    }
  }

  async function openTask(taskId) {
    const token = ++detailVersion;
    const valid = () => token === detailVersion && detail.open;
    busy = false;
    stopping = null;
    clearTimeout(historyTimer);
    attachmentChoices = null;
    detailTask = null;
    detailContent.hidden = true;
    id("task-detail-title").textContent = "任务详情";
    id("task-detail-files").replaceChildren();
    if (!detail.open) detail.showModal();
    setStatus(detailStatus, "读取任务中…");
    try {
      const task = await api.getTask(taskId);
      if (!valid()) return;
      detailTask = task;
      id("task-detail-title").textContent = task.title;
      renderSchedule();
      detailForm.elements.title.value = task.title;
      detailForm.elements.instruction.value = task.instruction;
      renderHistory(task.runs);
      refreshRunHistory();
      detailContent.hidden = false;
      updateDetailControls();
      setStatus(detailStatus);
      const choices = await api.listFiles();
      if (!valid()) return;
      attachmentChoices = choices;
      renderTaskAttachments();
    } catch (error) {
      if (valid()) setStatus(detailStatus, taskError(error), true);
    }
  }

  function renderTaskAttachments() {
    const byId = new Map(attachmentChoices.map((file) => [file.id, file]));
    const selected = detailTask.attachment_ids.map((id) => byId.get(id) ?? { id });
    renderAttachmentChoices(id("task-detail-files"), attachmentChoices, selected, "无可选附件");
  }

  async function saveTask() {
    if (!detailTask || busy) return;
    const title = detailForm.elements.title.value.trim();
    const instruction = detailForm.elements.instruction.value;
    if (!title || !instruction.trim()) return setStatus(detailStatus, "请填写任务标题和指令。", true);
    const body = {};
    if (title !== detailTask.title) body.title = title;
    if (instruction !== detailTask.instruction) body.instruction = instruction;
    const attachments = new FormData(detailForm).getAll("attachment").sort();
    if (attachments.length > MAX_ATTACHMENTS) return setStatus(detailStatus, `最多选择 ${MAX_ATTACHMENTS} 份附件。`, true);
    if (attachmentChoices && JSON.stringify(attachments) !== JSON.stringify(detailTask.attachment_ids)) {
      body.attachment_ids = attachments;
    }
    if (!Object.keys(body).length) return setStatus(detailStatus, "没有要保存的修改。");
    const token = detailVersion;
    const identity = owner;
    const taskId = detailTask.id;
    busy = true;
    updateDetailControls();
    try {
      const task = await api.editTask(taskId, body);
      if (identity !== owner) return;
      void refreshLibrary();
      onTaskEdited();
      if (token !== detailVersion || !detail.open) return;
      detailTask = { ...detailTask, ...task };
      if (body.attachment_ids) renderTaskAttachments();
      id("task-detail-title").textContent = task.title;
      detailForm.elements.title.value = task.title;
      renderSchedule();
      setStatus(detailStatus, "已保存，后续运行将使用新定义。");
    } catch (error) {
      if (token === detailVersion && detail.open) setStatus(detailStatus, taskError(error), true);
    } finally {
      if (token === detailVersion) {
        busy = false;
        updateDetailControls();
      }
    }
  }

  async function manageSchedule(remove) {
    const plan = detailTask?.schedule;
    if (!plan || busy) return;
    if (remove && !window.confirm("永久删除这个定时任务？后续触发会停止。会话里的历史回复和报告会保留。")) return;
    const token = detailVersion;
    const identity = owner;
    busy = true;
    updateDetailControls();
    setStatus(detailStatus);
    try {
      const updated = await (remove ? api.deleteSchedule(plan.id) : api.disableSchedule(plan.id));
      if (identity !== owner) return;
      void refreshLibrary();
      onTaskEdited();
      if (token !== detailVersion || !detail.open) return;
      if (remove) detail.close();
      else {
        detailTask.schedule = updated;
        renderSchedule();
        setStatus(detailStatus, "已停用排期。");
      }
    } catch (error) {
      if (token === detailVersion && detail.open) setStatus(detailStatus, taskError(error), true);
    } finally {
      if (token === detailVersion) {
        busy = false;
        updateDetailControls();
      }
    }
  }

  async function queue(sourceId, rerun) {
    if (busy || !sourceId) return;
    const token = detailVersion;
    const identity = owner;
    const operation = `${rerun ? "rerun" : "run"}:${sourceId}`;
    const key = operations.get(operation) ?? newOperationKey();
    operations.set(operation, key);
    busy = true;
    updateDetailControls();
    setStatus(detailStatus, "正在提交运行…");
    try {
      const run = await (rerun ? api.rerunTask(sourceId, key) : api.runTask(sourceId, key));
      if (identity !== owner) return;
      operations.delete(operation);
      if (token !== detailVersion) return;
      if (detail.open) detail.close();
      await onRun(run);
    } catch (error) {
      if (token === detailVersion && detail.open) setStatus(detailStatus, taskError(error), true);
    } finally {
      if (token === detailVersion) {
        busy = false;
        updateDetailControls();
      }
    }
  }


  detail.addEventListener("close", () => clearTimeout(historyTimer));
  id("task-detail-open").addEventListener("click", async () => {
    const token = detailVersion;
    const opened = await onOpenConversation(detailTask.conversation_id);
    if (token !== detailVersion || !detail.open) return;
    if (opened) detail.close();
    else setStatus(detailStatus, "任务会话已删除或当前身份无法查看。", true);
  });
  id("task-detail-run").addEventListener("click", () => void queue(detailTask?.id, false));
  scheduleEdit.addEventListener("click", () => {
    if (busy || !detailTask?.schedule) return;
    const token = detailVersion;
    editSchedule(detailTask.schedule, (plan) => {
      if (token !== detailVersion || !detail.open) return;
      detailTask.schedule = plan;
      renderSchedule();
      setStatus(detailStatus, "已保存排期。");
    });
  });
  scheduleDisable.addEventListener("click", () => void manageSchedule(false));
  scheduleDelete.addEventListener("click", () => void manageSchedule(true));
  detailForm.addEventListener("submit", (event) => { event.preventDefault(); void saveTask(); });

  return {
    sync, onProposal, refreshLibrary, openProposal: proposal.open,
    refreshProposals: () => state?.ready && state.conversationId && refreshSource(state.conversationId),
    forRun: (runId) => [...source.values()].filter((draft) => draft.source_run_id === runId),
  };
}
