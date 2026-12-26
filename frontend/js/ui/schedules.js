import { MAX_ATTACHMENTS, newOperationKey } from "../files.js";
import { shortId } from "./format.js?v=5";
import { element, setStatus } from "./panel.js?v=3";
import { isWorkspaceAttachment } from "./task-attachments.js";

const COMMON_TIME_ZONES = new Map([
  ["Asia/Shanghai", "北京时间（上海）"],
  ["UTC", "UTC（协调世界时）"],
  ["Asia/Hong_Kong", "香港"],
  ["Asia/Taipei", "台北"],
  ["Asia/Tokyo", "东京"],
  ["Asia/Singapore", "新加坡"],
  ["Europe/London", "伦敦"],
  ["America/New_York", "纽约"],
  ["America/Los_Angeles", "洛杉矶"],
]);

export function populateTimeZones(select) {
  const localZone = Intl.DateTimeFormat().resolvedOptions().timeZone || "UTC";
  const common = element("optgroup");
  common.label = "常用时区";
  for (const [zone, label] of COMMON_TIME_ZONES) {
    common.append(new Option(label, zone, zone === localZone));
  }
  const other = element("optgroup");
  other.label = "其他时区";
  const zones = new Set([localZone, ...(Intl.supportedValuesOf?.("timeZone") ?? [])]);
  for (const zone of [...zones].sort()) {
    if (!COMMON_TIME_ZONES.has(zone)) other.append(new Option(zone, zone, zone === localZone));
  }
  select.append(common, other);
  select.value = localZone;
}

export function createSchedules({ api, onRuns, onChange }) {
  const byId = (id) => document.getElementById(id);
  const dialog = byId("schedules-dialog");
  const heading = byId("schedules-title");
  const form = byId("schedule-form");
  const newSchedule = byId("new-schedule");
  const create = byId("schedule-create");
  const attachmentPanel = byId("schedule-attachments");
  const instructionField = byId("schedule-instruction-field");
  const status = byId("schedules-status");
  const loadStatus = byId("schedules-load-status");
  const formStatus = byId("schedule-form-status");
  const fileStatus = byId("schedule-file-status");
  const choices = byId("schedule-file-options");
  const formFields = [...form.querySelectorAll("input, select, textarea")];
  const timezone = form.elements.timezone;
  populateTimeZones(timezone);

  let state = null;
  let owner = null;
  let plans = [];
  let plansRead = false;
  let hasRunData = false;
  let loading = null;
  let fetchingFiles = null;
  let busy = false;
  let operation = null;
  let editing = null;
  let formVersion = 0;

  const current = (scope) => owner === scope;
  const getSchedule = (id) => plans.find((plan) => plan.id === id);
  const conversationName = (id) => state?.history?.find((entry) => entry.id === id)?.title ?? shortId(id);

  function updateForm() {
    const target = editing?.plan.conversation_id ?? state?.conversationId;
    const enabled = Boolean(state?.ready && target) && !busy;
    newSchedule.disabled = !state?.ready || !state?.conversationId || busy;
    newSchedule.title = state?.ready && !state?.conversationId ? "打开一个会话后可以添加定时任务" : "";
    for (const field of formFields) field.disabled = !enabled;
    form.elements.instruction.disabled = !enabled || Boolean(editing);
    for (const field of choices.querySelectorAll("input")) field.disabled = !enabled || Boolean(editing);
    create.disabled = !enabled;
    create.textContent = editing ? (busy ? "正在保存…" : "保存排期") : (busy ? "正在创建…" : "创建计划");
    heading.textContent = editing ? "编辑排期" : "新建定时任务";
    instructionField.hidden = Boolean(editing);
    attachmentPanel.hidden = Boolean(editing);
    byId("schedule-conversation").textContent = target
      ? `投递到：${conversationName(target)}` : "打开一个会话后可以创建计划。";
  }

  function resetForm() {
    formVersion++;
    editing = null;
    operation = null;
    form.reset();
    attachmentPanel.open = false;
  }

  function edit(plan, onSaved) {
    if (busy || !state?.ready) return;
    formVersion++;
    editing = { plan, onSaved };
    fetchingFiles?.abort();
    for (const name of ["weekday", "local_time"]) {
      form.elements[name].value = plan[name];
    }
    if (![...timezone.options].some((option) => option.value === plan.timezone)) {
      timezone.add(new Option(plan.timezone, plan.timezone));
    }
    timezone.value = plan.timezone;
    updateForm();
    setStatus(formStatus);
    dialog.showModal();
    form.elements.weekday.focus();
  }

  function sync(next) {
    const identityChanged = next.identity !== owner?.identity;
    const conversationChanged = next.conversationId !== state?.conversationId;
    const wasReady = state?.ready;
    state = next;
    if (identityChanged) {
      owner = { identity: next.identity };
      loading?.abort();
      loading = null;
      plans = [];
      plansRead = false;
      hasRunData = false;
      busy = false;
      setStatus(status);
      setStatus(loadStatus);
    }
    if (identityChanged || conversationChanged) {
      if (dialog.open) dialog.close();
      resetForm();
      fetchingFiles?.abort();
      fetchingFiles = null;
      choices.replaceChildren();
    }
    if (next.ready && (!wasReady || identityChanged || conversationChanged)) void refresh({ replace: true });
    if (identityChanged || conversationChanged || wasReady !== next.ready) updateForm();
  }

  function openCreate() {
    if (newSchedule.disabled) return;
    if (editing) resetForm();
    updateForm();
    setStatus(status);
    setStatus(formStatus);
    dialog.showModal();
    form.elements.instruction.focus();
    void refreshFiles();
  }

  async function refresh({ replace = false } = {}) {
    if (!owner || (loading && !replace)) return;
    loading?.abort();
    const request = new AbortController();
    loading = request;
    const scope = owner;
    try {
      const records = await api.listSchedules(request.signal);
      if (!current(scope) || request.signal.aborted) return;
      const listChanged = !plansRead || JSON.stringify(records) !== JSON.stringify(plans);
      plans = records;
      plansRead = true;
      if (listChanged) onChange();
      setStatus(loadStatus);
      if (state.ready && (hasRunData || plans.some((plan) => plan.latest_run))) {
        hasRunData = true;
        await onRuns(plans);
      }
    } catch (error) {
      if (current(scope) && !request.signal.aborted) setStatus(loadStatus, `读取排期失败。${error.message}`, true);
    } finally {
      if (loading === request) loading = null;
    }
  }

  async function refreshFiles() {
    fetchingFiles?.abort();
    const request = new AbortController();
    fetchingFiles = request;
    setStatus(fileStatus, "正在读取工作区文件…");
    try {
      const files = (await api.listFiles({ signal: request.signal })).filter(isWorkspaceAttachment);
      if (request.signal.aborted) return;
      const checked = new Set([...choices.querySelectorAll("input:checked")].map((input) => input.value));
      choices.replaceChildren(...files.map((file) => {
        const label = element("label", "file-option");
        const input = element("input");
        input.type = "checkbox";
        input.name = "attachment";
        input.value = file.id;
        input.checked = checked.has(file.id);
        label.append(input, element("span", "resource-name", file.name));
        return label;
      }));
      updateForm();
      setStatus(fileStatus, files.length ? "" : "工作区里还没有可附加的文件。");
    } catch (error) {
      if (!request.signal.aborted) setStatus(fileStatus, error.message, true);
    }
  }

  async function submit() {
    if (busy || !state?.ready || !(editing || state.conversationId)) return;
    const fields = new FormData(form);
    const payload = {
      weekday: Number(fields.get("weekday")), local_time: fields.get("local_time"),
      timezone: String(fields.get("timezone") ?? "").trim(),
    };
    const original = editing;
    const changes = original && Object.fromEntries(Object.entries(payload)
      .filter(([name, value]) => value !== original.plan[name]));
    if (original) {
      if (!Object.keys(changes).length) return setStatus(formStatus, "排期没有修改。");
    } else {
      const instruction = String(fields.get("instruction") ?? "").trim();
      if (!instruction) return setStatus(formStatus, "请填写任务指令。", true);
      const attachments = fields.getAll("attachment").sort();
      if (attachments.length > MAX_ATTACHMENTS) return setStatus(formStatus, `一个计划最多添加 ${MAX_ATTACHMENTS} 份附件。`, true);
      Object.assign(payload, { conversation_id: state.conversationId, instruction, attachment_ids: attachments });
      const fingerprint = JSON.stringify(payload);
      if (operation?.fingerprint !== fingerprint) operation = { fingerprint, key: newOperationKey() };
    }
    const scope = owner;
    const version = formVersion;
    busy = true;
    updateForm();
    setStatus(formStatus);
    try {
      const plan = original ? await api.editSchedule(original.plan.id, changes) :
        await api.createSchedule(payload, operation.key);
      if (!current(scope)) return;
      if (formVersion === version) {
        if (dialog.open) dialog.close();
        resetForm();
      }
      plans = [plan, ...plans.filter((item) => item.id !== plan.id)];
      plansRead = true;
      if (original) original.onSaved(plan);
      else setStatus(status, "已创建定时任务。");
      onChange();
      void refresh({ replace: true });
    } catch (error) {
      if (current(scope)) {
        const destination = formVersion === version && dialog.open ? formStatus : status;
        setStatus(destination, `${original ? "保存" : "创建"}失败：${error.message}`, true);
      }
    } finally {
      if (current(scope)) {
        busy = false;
        updateForm();
      }
    }
  }

  form.addEventListener("submit", (event) => {
    event.preventDefault();
    void submit();
  });
  newSchedule.addEventListener("click", openCreate);
  function refreshVisible() {
    if (!document.hidden && state?.ready) void refresh();
  }
  document.addEventListener("visibilitychange", refreshVisible);
  window.addEventListener("focus", refreshVisible);
  updateForm();
  return { sync, edit, getSchedule, reload: () => refresh({ replace: true }) };
}
