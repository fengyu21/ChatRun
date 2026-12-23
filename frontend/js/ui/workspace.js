import { MAX_ATTACHMENTS, MAX_PDF_BYTES, formatSize, newOperationKey, pdfDigest } from "../files.js";
import { renderMarkdown } from "./markdown.js";
import { button, element, setStatus } from "./panel.js?v=3";
import { createPdfSharing } from "./pdf-sharing.js";

const UPLOAD_ERRORS = {
  upload_in_progress: "上传仍在处理中，请稍后重试。",
  idempotency_conflict: "这次上传的内容已变化，请移除后重新选择文件。",
  file_too_large: "单个 PDF 最多 10 MB。",
  body_too_large: "上传内容超出服务端限制。",
  file_quota_exceeded: "工作区容量已达上限。",
  unsupported_media_type: "请选择 PDF 文件。",
  upload_integrity: "文件校验失败，请重新选择。",
  invalid_pdf: "PDF 无法解析。",
  encrypted_pdf: "请选择未加密的 PDF。",
  pdf_timeout: "解析 PDF 超时。",
};

export function createWorkspace({ api, onChange, onError }) {
  const byId = (id) => document.getElementById(id);
  const dialog = byId("workspace-dialog");
  const preview = byId("file-preview");
  const picker = byId("pdf-picker");
  const selectedRoot = byId("composer-attachments");
  const jobsRoot = byId("workspace-upload-state");
  const listRoot = byId("workspace-files");
  const listStatus = byId("workspace-status");
  const previewStatus = byId("report-status");
  const previewContent = byId("report-content");
  const attachButton = byId("attach-pdf");
  const allButton = byId("files-all");
  const conversationButton = byId("files-conversation");
  const sharing = createPdfSharing(api);

  let context = null;
  let identityScope = null;
  let ready = false;
  let catalog = new Map();
  let selected = [];
  let jobs = [];
  let scope = "all";
  let listRequest = 0;
  let previewRequest = null;
  let pickerContext = null;
  let pickerTarget = null;
  let lastMessages = null;
  let listFiles = [];

  const current = (owner) => owner === context;
  const getFile = (id) => catalog.get(id);
  const remember = (files) => files.forEach((file) => catalog.set(file.id, file));
  const getSelection = () => selected.filter((entry) => entry.id).map((entry) => entry.id);
  const unavailableSelection = () => selected.filter((entry) => entry.unavailable).map((entry) => entry.id);
  const canSubmit = () => selected.length <= MAX_ATTACHMENTS && selected.every((entry) => entry.id && !entry.unavailable);

  function changed() {
    renderChips(selectedRoot, selected, true);
    renderChips(jobsRoot, jobs, false);
    onChange?.();
  }

  function sync(state) {
    const reset = state.identity !== context?.identity || state.conversationId !== context?.conversationId;
    const wasReady = ready;
    ready = state.ready;
    attachButton.disabled = !ready;
    conversationButton.disabled = !ready;
    if (reset) {
      if (context?.identity !== state.identity) {
        identityScope = { identity: state.identity };
        catalog = new Map();
        jobs = [];
        listFiles = [];
        listRoot.replaceChildren();
        previewContent.replaceChildren();
        picker.value = "";
        setStatus(listStatus);
        setStatus(previewStatus);
        if (dialog.open) dialog.close();
        sharing.reset();
      }
      context = { identity: state.identity, identityScope, conversationId: state.conversationId };
      selected = [];
      listRequest += 1;
      if (preview.open) preview.close();
      changed();
    }
    if (ready && (reset || !wasReady)) {
      const owner = context;
      void api.listFiles({ conversationId: owner.conversationId }).then((files) => {
        if (current(owner)) {
          remember(files);
          onChange?.();
        }
      }).catch((error) => {
        if (current(owner) && !error.isNotFound && dialog.open) {
          setStatus(listStatus, `读取会话文件失败：${error.message}`, true);
        }
      });
    }
    if (dialog.open && (reset || lastMessages !== state.messages)) void refreshList();
    lastMessages = state.messages;
  }

  function open() {
    if (!dialog.open) dialog.showModal();
    void refreshList();
  }

  async function refreshList() {
    const owner = context;
    const request = ++listRequest;
    const conversationId = scope === "conversation" ? owner?.conversationId : null;
    allButton.setAttribute("aria-pressed", String(scope === "all"));
    conversationButton.setAttribute("aria-pressed", String(scope === "conversation"));
    listFiles = [];
    listRoot.replaceChildren();
    if (scope === "conversation" && !conversationId) {
      setStatus(listStatus, "请先打开一个会话。");
      return;
    }
    setStatus(listStatus, "正在读取文件…");
    try {
      const files = await api.listFiles({ conversationId });
      if (!current(owner) || request !== listRequest) return;
      listFiles = files;
      if (!conversationId) {
        const visible = new Set(files.map((file) => file.id));
        for (const [id, file] of catalog) {
          if (["member", "tenant"].includes(file.access) && !visible.has(id)) catalog.delete(id);
        }
      }
      remember(files);
      renderFiles();
      setStatus(listStatus, files.length ? "" : "这里还没有文件。");
      onChange?.();
    } catch (error) {
      if (current(owner) && request === listRequest) setStatus(listStatus, error.message, true);
    }
  }

  function renderFiles() {
    const cards = listFiles.map((file) => {
      const card = element("article", "resource-card");
      const info = element("div", "resource-card__info");
      const source = {
        member: "共享给我", tenant: "团队共享",
      }[file.access] ?? (file.kind === "artifact" ? "生成的报告" : "上传的 PDF");
      info.append(element("strong", "resource-name", file.name),
        element("span", "resource-meta", [source, formatSize(file.size_bytes)].filter(Boolean).join(" · ")));
      const actions = element("div", "resource-actions");
      if (file.kind === "artifact") actions.append(button("预览", () => openPreview(file)));
      const pdf = file.kind === "upload" && file.media_type === "application/pdf";
      const ownReport = file.kind === "artifact" && file.media_type === "text/markdown" && file.access === "owner";
      if (ready && (pdf || ownReport)) actions.append(button("添加到消息", () => {
        if (selectFile(file)) dialog.close();
      }));
      if (file.access === "owner" && pdf) {
        actions.append(button("共享", () => void sharing.open(file)));
      }
      actions.append(button("下载", () => void download(file)));
      card.append(info, actions);
      return card;
    });
    listRoot.replaceChildren(...cards);
  }

  function selectFile(file) {
    const existing = selected.find((entry) => entry.id === file.id);
    if (existing) {
      if (existing.unavailable) {
        selected = selected.map((entry) => entry === existing ? { id: file.id, name: file.name } : entry);
        changed();
      }
      return true;
    }
    if (selected.length >= MAX_ATTACHMENTS) {
      setStatus(listStatus, `一条消息最多添加 ${MAX_ATTACHMENTS} 份附件。`, true);
      return false;
    }
    selected = [...selected, { id: file.id, name: file.name }];
    changed();
    return true;
  }

  function restoreSelection(ids = [], unavailable = [], append = false) {
    const missing = new Set(unavailable);
    const previous = append ? selected : [];
    const known = new Set(previous.map((entry) => entry.id));
    selected = [
      ...previous.map((entry) => missing.has(entry.id)
        ? { ...entry, name: "文件已失效", unavailable: true } : entry),
      ...ids.filter((id) => !known.has(id)).map((id) => ({
        id, name: missing.has(id) ? "文件已失效" : getFile(id)?.name ?? id,
        unavailable: missing.has(id),
      })),
    ];
    changed();
  }

  function choosePdf(target) {
    pickerContext = context;
    pickerTarget = target;
    picker.click();
  }

  function prepare(file, attach) {
    const owner = context;
    if (attach && selected.length >= MAX_ATTACHMENTS) {
      onError(`一条消息最多添加 ${MAX_ATTACHMENTS} 份附件。`);
      return;
    }
    const entry = { file, name: file.name, key: newOperationKey(), owner, attach };
    if (attach) selected = [...selected, entry];
    else jobs = [...jobs, entry];
    void upload(entry);
  }

  async function upload(entry) {
    const owner = entry.owner;
    const stillOwned = () => entry.attach ? current(owner) : owner?.identityScope === identityScope;
    entry.busy = true;
    entry.error = "";
    changed();
    try {
      if (!/\.pdf$/i.test(entry.file.name) && entry.file.type !== "application/pdf") {
        throw new Error("请选择 PDF 文件。");
      }
      if (!entry.file.size || entry.file.size > MAX_PDF_BYTES) throw new Error("请选择 10 MB 以内的非空 PDF。");
      entry.sha256 ??= await pdfDigest(entry.file);
      if (!stillOwned()) return;
      const file = await api.uploadFile({ file: entry.file, sha256: entry.sha256, idempotencyKey: entry.key });
      if (!stillOwned()) return;
      remember([file]);
      entry.id = file.id;
      entry.file = null;
      entry.warnings = file.warnings ?? [];
      if (dialog.open) void refreshList();
    } catch (error) {
      if (!stillOwned()) return;
      entry.error = UPLOAD_ERRORS[error.code] ?? error.message;
      entry.retry = error.isNetwork || error.code === "upload_in_progress" || error.status >= 500;
    } finally {
      entry.busy = false;
      if (stillOwned()) changed();
    }
  }

  function renderChips(root, entries, attach) {
    root.hidden = entries.length === 0;
    root.replaceChildren(...entries.map((entry) => {
      const chip = element("span", "file-chip");
      chip.append(element("span", "file-chip__name", entry.name));
      if (entry.busy) chip.append(element("span", "resource-meta", "上传中…"));
      else if (entry.error) chip.append(element("span", "file-chip__error", entry.error));
      else if (!attach) chip.append(element("span", "resource-meta", "已上传"));
      if (entry.warnings?.length) {
        const warning = element("span", "file-chip__warning", "部分页面无法提取文字");
        warning.title = entry.warnings.join("\n");
        chip.append(warning);
      }
      if (entry.error && entry.retry) chip.append(button("重试上传", () => void upload(entry), "link-button"));
      if (!entry.busy) {
        const remove = button("×", () => {
          if (attach) selected = selected.filter((item) => item !== entry);
          else jobs = jobs.filter((item) => item !== entry);
          changed();
        }, "file-chip__remove");
        remove.setAttribute("aria-label", `${attach ? "移除附件" : "关闭上传状态"} ${entry.name}`);
        chip.append(remove);
      }
      return chip;
    }));
  }

  async function download(file) {
    const scope = identityScope;
    try {
      const blob = await api.getFileContent(file.id);
      if (identityScope !== scope) return;
      const url = URL.createObjectURL(blob);
      const link = element("a");
      link.href = url;
      link.download = file.name;
      document.body.append(link);
      link.click();
      link.remove();
      setTimeout(() => URL.revokeObjectURL(url), 1000);
    } catch (error) {
      if (identityScope !== scope) return;
      const message = `下载失败：${error.isNotFound ? "文件对当前身份不可见。" : error.message}`;
      if (dialog.open) setStatus(listStatus, message, true);
      else onError(message);
    }
  }

  function openPreview(file) {
    previewRequest?.abort();
    const controller = new AbortController();
    previewRequest = controller;
    byId("report-title").textContent = file.name;
    previewContent.replaceChildren();
    setStatus(previewStatus, "正在读取报告…");
    if (!preview.open) preview.showModal();
    void api.getFileContent(file.id, controller.signal).then((blob) => blob.text()).then((text) => {
      if (previewRequest !== controller || controller.signal.aborted) return;
      previewContent.innerHTML = renderMarkdown(text);
      setStatus(previewStatus);
    }).catch((error) => {
      if (previewRequest === controller && !controller.signal.aborted) {
        setStatus(previewStatus, `读取报告失败：${error.isNotFound ? "文件对当前身份不可见。" : error.message}`, true);
      }
    });
  }

  preview.addEventListener("close", () => {
    if (preview.open) return;
    previewRequest?.abort();
    previewRequest = null;
    previewContent.replaceChildren();
  });
  attachButton.addEventListener("click", () => choosePdf("composer"));
  byId("workspace-upload").addEventListener("click", () => choosePdf("workspace"));
  picker.addEventListener("change", () => {
    const [file] = picker.files;
    picker.value = "";
    if (file && current(pickerContext)) prepare(file, pickerTarget === "composer");
  });
  allButton.addEventListener("click", () => { scope = "all"; void refreshList(); });
  conversationButton.addEventListener("click", () => { scope = "conversation"; void refreshList(); });

  return { sync, open, getFile, getSelection, unavailableSelection, canSubmit, restoreSelection, download, openPreview,
    reload: () => dialog.open && refreshList() };
}
