import { MAX_ATTACHMENTS } from "../files.js";
import { formatScheduledTime } from "./format.js?v=5";
import { element, setStatus } from "./panel.js?v=3";
import { populateTimeZones } from "./schedules.js?v=11";
import { isProposalAttachment, isWorkspaceAttachment } from "./task-attachments.js";

export function taskError(error) {
  return ({
    task_proposal_revision: "这份草稿已被修改，请核对当前内容后再确认。",
    task_proposal_resolved: "这份草稿已处理。",
    task_file_unavailable: "选中的附件已失效或当前身份无权使用，请检查附件。",
    task_attachment_type: "任务附件仅支持可读的 PDF 或本人已发布的 Markdown 报告，请移除其他附件。",
    task_rerun_unavailable: "只能重跑已结束的任务运行。",
    idempotency_conflict: "该次提交的内容已变化，请重新提交。",
  })[error.code] ?? (error.status === 404 ? "该资源已删除或当前身份无权查看。" :
    error.status === 401 ? "当前身份已失效，请切换身份。" : error.message);
}

export function renderAttachmentChoices(node, choices, selected, emptyText = "无附件", isAttachable = isWorkspaceAttachment) {
  const available = new Map(choices.filter(isAttachable).map((item) => [item.id, item]));
  const all = new Map([...selected.map((item) => [item.id, item]), ...available]);
  const selectedIds = new Set(selected.map((item) => item.id));
  node.replaceChildren(...[...all.values()].map((item) => {
    const label = element("label", "schedule-file-option");
    const input = element("input");
    input.type = "checkbox";
    input.name = "attachment";
    input.value = item.id;
    input.checked = selectedIds.has(item.id);
    const name = item.name ?? item.id;
    const text = available.has(item.id) || (item.available === true && !item.kind && !item.media_type)
      ? name : `${name}（不可用，取消勾选可移除）`;
    label.append(input, element("span", null, text));
    return label;
  }));
  if (!all.size) node.append(element("p", "panel-message", emptyText));
}

export function createTaskProposal({ api, onUpdate, onOpenConversation, isCurrent }) {
  const byId = (name) => document.getElementById(`task-proposal-${name}`);
  const dialog = byId("dialog");
  const form = byId("form");
  const fields = byId("fields");
  const status = byId("status");
  const save = byId("save");
  const confirm = byId("confirm");
  const reject = byId("reject");
  const openTarget = byId("open");
  const controls = form.elements;
  populateTimeZones(controls.timezone);
  const localZone = controls.timezone.value || "UTC";
  let version = 0;
  let current = null;
  let busy = false;
  let choices = [];

  function parameters() {
    // 使用字段的值，在暂时禁用表单时也能计算是否有未保存的修改。
    const body = {
      title: controls.title.value.trim(), instruction: controls.instruction.value,
      attachment_ids: [...form.querySelectorAll("input[name=attachment]:checked")].map((input) => input.value).sort(),
      mode: controls.mode.value,
    };
    if (body.mode === "weekly") {
      body.weekly = { weekday: Number(controls.weekday.value), local_time: controls.local_time.value, timezone: controls.timezone.value };
    }
    return body;
  }

  function sameParameters(left, right) {
    return left.title === right.title && left.instruction === right.instruction && left.mode === right.mode &&
      JSON.stringify(left.attachment_ids) === JSON.stringify(right.attachment_ids) &&
      left.weekly?.weekday === right.weekly?.weekday && left.weekly?.local_time === right.weekly?.local_time &&
      left.weekly?.timezone === right.weekly?.timezone;
  }

  function renderControls() {
    const pending = current?.status === "pending";
    const weekly = controls.mode.value === "weekly";
    const dirty = pending && !sameParameters(parameters(), current.parameters);
    byId("weekly").hidden = !weekly;
    controls.local_time.required = weekly;
    byId("next").hidden = !weekly || !(dirty || current?.next_run_at);
    byId("next").textContent = dirty ? "保存修改后更新下次运行时间。" :
      `下次运行 · ${formatScheduledTime(current?.next_run_at, current?.parameters.weekly?.timezone)}`;
    fields.disabled = busy || !pending;
    save.hidden = !pending;
    save.disabled = busy || !dirty;
    confirm.hidden = reject.hidden = !pending;
    confirm.textContent = current?.parameters.mode === "weekly" ? "确认并启用计划" : "确认并运行";
    confirm.disabled = busy || dirty;
    reject.disabled = busy;
    openTarget.hidden = current?.status !== "confirmed" || !current.target_available;
    openTarget.disabled = busy;
  }

  function showDetails(proposal, initialChoices = []) {
    current = proposal;
    choices = proposal?.available_attachments ?? initialChoices;
    const data = proposal?.parameters;
    form.hidden = false;
    controls.title.value = data?.title ?? "";
    controls.instruction.value = data?.instruction ?? "";
    controls.mode.value = data?.mode ?? "weekly";
    controls.mode.disabled = !proposal.source_run_id && data.mode === "weekly";
    controls.weekday.value = String(data?.weekly?.weekday ?? 1);
    controls.local_time.value = data?.weekly?.local_time ?? "09:00";
    const zone = data?.weekly?.timezone ?? localZone;
    if (![...controls.timezone.options].some((option) => option.value === zone)) controls.timezone.add(new Option(zone, zone));
    controls.timezone.value = zone;
    renderAttachmentChoices(byId("files"), choices, proposal?.attachments ?? [], "无可选附件",
      proposal.source_run_id ? isProposalAttachment : isWorkspaceAttachment);
    byId("target").textContent = proposal?.status === "confirmed" ? "执行位置 · 任务会话" : "执行位置 · 新会话";
    renderControls();
  }

  function resultMessage(proposal) {
    if (proposal.status === "rejected") return "已拒绝此提议。";
    if (proposal.status !== "confirmed") return "";
    if (!proposal.target_available) return "任务会话已删除。";
    if (proposal.run_id) return "任务已提交，可以在任务会话查看进度。";
    if (proposal.next_run_at) return "计划已启用，可在定时任务中查看排期或立即运行。";
    return "提议已确认，当前没有下次运行时间。";
  }

  async function open(id) {
    const token = ++version;
    const valid = () => version === token && dialog.open;
    current = null;
    busy = false;
    choices = [];
    form.hidden = true;
    byId("title").textContent = "任务提议";
    if (!dialog.open) dialog.showModal();
    setStatus(status, "加载中…");
    try {
      const proposal = await api.getProposal(id);
      if (!valid()) return;
      onUpdate(proposal);
      const files = proposal.status === "pending" && !proposal.source_run_id ? await api.listFiles() : [];
      if (!valid()) return;
      showDetails(proposal, files);
      setStatus(status, resultMessage(proposal));
    } catch (error) {
      if (valid()) setStatus(status, taskError(error), true);
    }
  }

  async function submit(action) {
    if (busy || form.hidden) return;
    const original = current;
    const next = parameters();
    if (action === "save") {
      if (!form.reportValidity() || !next.title || !next.instruction.trim()) {
        return setStatus(status, "请填写任务标题和指令。", true);
      }
      if (next.attachment_ids.length > MAX_ATTACHMENTS) {
        return setStatus(status, `最多选择 ${MAX_ATTACHMENTS} 份附件。`, true);
      }
    }
    if (action === "confirm" && !sameParameters(next, original.parameters)) return;
    const token = version;
    const valid = () => token === version && dialog.open;
    const currentOwner = isCurrent();
    busy = true;
    renderControls();
    setStatus(status, "提交中…");
    try {
      let result;
      if (action !== "save") {
        result = await api.resolveProposal(original.id, action, original.revision);
      } else {
        result = await api.editProposal(original.id, { revision: original.revision, parameters: next });
      }
      if (currentOwner()) onUpdate(result);
      if (!valid()) return;
      showDetails(result, choices);
      setStatus(status, resultMessage(result) || "草稿已保存，请核对后确认。");
    } catch (error) {
      if (!valid()) return;
      if (original && ["task_proposal_revision", "task_proposal_resolved"].includes(error.code)) {
        await open(original.id);
      }
      if (dialog.open && currentOwner() && (valid() || current?.id === original?.id)) {
        setStatus(status, taskError(error), true);
      }
    } finally {
      if (valid()) {
        busy = false;
        renderControls();
      }
    }
  }

  form.addEventListener("input", renderControls);
  form.addEventListener("submit", (event) => { event.preventDefault(); void submit("save"); });
  confirm.addEventListener("click", () => void submit("confirm"));
  reject.addEventListener("click", () => void submit("reject"));
  openTarget.addEventListener("click", async () => {
    const token = version;
    const opened = await onOpenConversation(current.conversation_id);
    if (token !== version || !dialog.open) return;
    if (opened) dialog.close();
    else setStatus(status, "任务会话已删除或当前身份无法查看。", true);
  });
  return {
    open,
    reset() {
      version += 1;
      if (dialog.open) dialog.close();
      current = null;
      choices = [];
      form.reset();
      form.hidden = true;
      byId("files").replaceChildren();
      setStatus(status);
    },
  };
}
