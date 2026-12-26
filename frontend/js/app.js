/**
 * Application entry point: builds the modules, wires the DOM, renders on change.
 * All configuration comes from js/config.js — nothing here hardcodes an API URL,
 * an identity or a timing.
 */

import { config, identityScope, storageKeys } from "./config.js?v=6";
import { createApi } from "./api.js?v=18";
import { createStorage } from "./storage.js?v=14";
import { createStore } from "./store.js";
import { isTerminal } from "./runs.js?v=15";
// 静态服务器按 URL 缓存模块，变更的模块和页面入口一起更新版本。
import { createSession } from "./session.js?v=24";
import { createAuthView } from "./ui/auth-view.js";
import { createTeamsView } from "./ui/teams.js";
import { createChatView } from "./ui/chat-view.js?v=18";
import { createComposer } from "./ui/composer.js?v=10";
import { createDebugPanel } from "./ui/debug-panel.js?v=11";
import { createSidebar } from "./ui/sidebar.js?v=7";
import { createWorkspace } from "./ui/workspace.js?v=5";
import { createSchedules } from "./ui/schedules.js?v=11";
import { createTasks } from "./ui/tasks.js?v=9";

const keys = storageKeys(config);
const storage = createStorage({
  keys,
  config,
  onError: (error) => console.warn("localStorage 不可用，刷新后不会恢复状态：", error),
});

const store = createStore({
  identity: null,
  conversationId: null,
  conversation: null,
  messages: [],
  runs: [],
  pending: [],
  events: [],
  turns: [],
  history: [],
  activeRunId: null,
  stream: { status: "idle", cursor: 0, paused: false, attempt: 0, autoReconnect: config.stream.autoReconnect },
  banner: null,
  ready: false,
});

let principal = null;
let draftContext = null;
const api = createApi({
  baseUrl: config.apiBase,
  getPrincipal: () => principal,
  onIdentityProblem: () => void authView.refresh(),
  timeoutMs: config.apiTimeoutMs,
});

const dom = {
  newConversation: document.getElementById("new-conversation"),
  toggleDebug: document.getElementById("toggle-debug"),
  toggleSidebar: document.getElementById("toggle-sidebar"),
  sidebarHistory: document.getElementById("sidebar-history"),
  banner: document.getElementById("banner"),
  bannerText: document.getElementById("banner-text"),
  bannerDismiss: document.getElementById("banner-dismiss"),
  messages: document.getElementById("messages"),
  composerForm: document.getElementById("composer-form"),
  composerInput: document.getElementById("composer-input"),
  composerSend: document.getElementById("composer-send"),
  composerCounter: document.getElementById("composer-counter"),
  composerHint: document.getElementById("composer-hint"),
  debugPane: document.getElementById("debug-pane"),
};

const composer = createComposer({
  form: dom.composerForm,
  textarea: dom.composerInput,
  button: dom.composerSend,
  counter: dom.composerCounter,
  hint: dom.composerHint,
  maxLength: config.maxMessageLength,
  onEdit: saveComposerDraft,
  onSubmit: (text) => {
    if (!workspace.canSubmit() || !session.sendMessage(text, workspace.getSelection())) return false;
    workspace.restoreSelection();
    return true;
  },
});

const chatView = createChatView({
  root: dom.messages,
  onRetryPending: (key) => key && session.retryPending(key),
  onDiscardPending: (key) => key && session.discardPending(key),
  onResend: (text, ids) => restoreDraft(text, ids),
  onRestoreUnexecuted: (id) => void session.restoreUnexecuted(id),
  onExample: (text) => { composer.setValue(text); saveComposerDraft(); },
  getFile: (id) => workspace.getFile(id),
  onDownload: (file) => workspace.download(file),
  onPreview: (file) => workspace.openPreview(file),
  getSchedule: (id) => schedules.getSchedule(id),
  getProposals: (id) => tasks.forRun(id),
  onOpenProposal: (id) => void tasks.openProposal(id),
  onStop: (id) => session.cancelRun(id),
  onTrace: (id) => void debugPanel.openTrace(id),
});

const debugPanel = createDebugPanel({
  root: dom.debugPane,
  apiBase: config.apiBase,
  onPause: () => session.pauseStream(),
  onResume: () => session.resumeStream(),
  onAdoptConversation: (id) => session.adoptConversation(id),
  onAdoptRun: (id) => session.adoptRun(id),
  onClearEvents: () => session.clearEvents(),
  getTrace: (id, signal) => api.getRunTrace(id, signal),
  getIdentity: () => store.getState().identity,
});

const sidebar = createSidebar({
  root: dom.sidebarHistory,
  onOpen: (id) => {
    closeDrawerIfNarrow();
    void session.openConversation(id);
  },
  onDelete: async (id) => {
    if (await session.deleteConversation(id)) {
      void schedules.reload();
      void workspace.reload();
      void tasks.refreshLibrary();
      void tasks.refreshProposals();
    }
  },
});

const session = createSession({
  api,
  storage,
  config,
  store,
  hooks: {
    onRestoreDraft: restoreDraft, onDiscardDraft: () => restoreDraft("", []),
    onTaskProposal: (id, conversationId) => void tasks.onProposal(id, conversationId),
    verifySubscription: (signal) => authView.verifySubscription(signal),
  },
});

function restoreDraft(text, ids, unavailable = [], append = false) {
  const draft = append ? dom.composerInput.value : "";
  composer.setValue([draft, text].filter(Boolean).join("\n\n"));
  workspace.restoreSelection([...new Set(ids)], unavailable, append);
}

function draftKey(state) {
  return state.ready && state.conversationId ? JSON.stringify([state.identity, state.conversationId]) : null;
}

function saveComposerDraft() {
  const state = store.getState();
  if (draftContext && draftContext === draftKey(state)) {
    storage.saveDraft(state.identity, state.conversationId, dom.composerInput.value,
      workspace.getSelection(), workspace.unavailableSelection());
  }
}

function renderComposerDraft(state) {
  const current = draftKey(state);
  if (current === draftContext) return;
  draftContext = current;
  const draft = current ? storage.loadDraft(state.identity, state.conversationId) : null;
  composer.setValue(draft?.text ?? "", false);
  workspace.restoreSelection(draft?.attachments ?? [], draft?.unavailable ?? []);
}

function renderChatAndComposer(state = store.getState()) {
  safeRender("消息列表", () => chatView.render(state));
  safeRender("输入框", () => composer.render(state, workspace.canSubmit()));
}

const workspace = createWorkspace({
  api, onChange: () => { saveComposerDraft(); renderChatAndComposer(); },
  onError: (text) => store.setState((state) => ({ ...state, banner: { kind: "error", text } })),
});

const schedules = createSchedules({
  api,
  onRuns: (plans) => session.discoverScheduledRuns(plans),
  onChange: () => {
    safeRender("消息列表", () => chatView.render(store.getState()));
    void tasks.refreshLibrary();
  },
});

const tasks = createTasks({
  api,
  getSchedule: schedules.getSchedule,
  editSchedule: schedules.edit,
  onOpenConversation: (id) => {
    closeDrawerIfNarrow();
    return session.openConversation(id);
  },
  onRun: async (run) => {
    closeDrawerIfNarrow();
    if (await session.openConversation(run.conversation_id)) {
      await session.adoptRun(run.id);
    }
  },
  onProposals: (error) => {
    if (error) store.setState((state) => ({ ...state, banner: { kind: "error", text: error } }));
    else safeRender("消息列表", () => chatView.render(store.getState()));
  },
  onConfirmed: () => { void schedules.reload(); void session.refreshHistory(); },
  onTaskEdited: () => { void schedules.reload(); void session.refreshHistory(); },
  onStop: (id) => session.cancelRun(id),
  onTrace: (id) => void debugPanel.openTrace(id),
});

const authView = createAuthView({
  api, signalKey: keys.loginChange, getPrincipal: () => principal,
  onClear(purgeAll) {
    const previous = identityScope(principal);
    principal = null;
    api.invalidate();
    session.clearIdentity();
    if (purgeAll) storage.retainScope(null);
    else if (previous) storage.removeScope(previous);
  },
  onReady(view) {
    principal = view;
    const identity = identityScope(view);
    storage.retainScope(identity);
    void session.init({ identity });
  },
});
const teams = createTeamsView({ api, refreshIdentity: () => authView.refresh() });

// ------------------------------------------------------------------- controls

dom.newConversation.addEventListener("click", () => void session.newConversation());
let focusSync;
function syncVisibleConversation() {
  if (document.visibilityState !== "visible" || focusSync) return;
  focusSync = session.syncConversation().finally(() => { focusSync = null; });
}
document.addEventListener("visibilitychange", syncVisibleConversation);
window.addEventListener("focus", syncVisibleConversation);
dom.bannerDismiss.addEventListener("click", () => session.dismissBanner());
document.getElementById("open-workspace").addEventListener("click", () => {
  closeDrawerIfNarrow();
  workspace.open();
});
const sidebarViews = [
  document.getElementById("show-conversations"),
  document.getElementById("open-tasks"),
];
for (const view of sidebarViews) view.addEventListener("click", () => {
  for (const button of sidebarViews) {
    const selected = button === view;
    button.setAttribute("aria-pressed", String(selected));
    document.getElementById(button.getAttribute("aria-controls")).hidden = !selected;
  }
  if (view.id === "open-tasks") void tasks.refreshLibrary();
});

let debugOpen = storage.loadDebugOpen() ?? config.debug.defaultOpen;
function applyDebugOpen() {
  document.body.dataset.debugOpen = debugOpen && config.debug.enabled ? "true" : "false";
  dom.toggleDebug.setAttribute("aria-expanded", String(debugOpen));
}
dom.toggleDebug.addEventListener("click", () => {
  debugOpen = !debugOpen;
  storage.saveDebugOpen(debugOpen);
  applyDebugOpen();
});

/**
 * The sidebar is a column on a wide window and an overlay drawer on a narrow one,
 * so it keeps two pieces of state: the remembered desktop preference, and whether
 * the drawer happens to be open right now. Only the first is persisted — the
 * drawer closing on selection is a transient thing, not a preference.
 */
const narrowQuery = globalThis.matchMedia("(max-width: 960px)");
let sidebarWanted = storage.loadSidebarOpen() ?? true;
let drawerOpen = false;

const isNarrow = () => narrowQuery.matches;

function applySidebar() {
  const open = isNarrow() ? drawerOpen : sidebarWanted;
  setData(document.body, "sidebarOpen", open ? "true" : "false");
  dom.toggleSidebar.setAttribute("aria-expanded", String(open));
  dom.toggleSidebar.setAttribute("aria-label", open ? "隐藏侧边栏" : "显示侧边栏");
}

/** Picking a conversation closes the drawer, but must not collapse the column. */
function closeDrawerIfNarrow() {
  if (!isNarrow()) return;
  drawerOpen = false;
  applySidebar();
}

dom.toggleSidebar.addEventListener("click", () => {
  if (isNarrow()) {
    drawerOpen = !drawerOpen;
  } else {
    sidebarWanted = !sidebarWanted;
    storage.saveSidebarOpen(sidebarWanted);
  }
  applySidebar();
});
narrowQuery.addEventListener("change", () => {
  if (!isNarrow()) drawerOpen = false;
  applySidebar();
});
applySidebar();

if (!config.debug.enabled) {
  dom.toggleDebug.hidden = true;
  dom.debugPane.hidden = true;
}
applyDebugOpen();

// --------------------------------------------------------------------- render

/**
 * A live Run shows elapsed time, so "no output yet" is visibly still working
 * rather than looking frozen. The ticker only runs while something is live.
 */
let ticker = null;
function syncTicker(state) {
  const live = (state.runs ?? []).some((run) => !isTerminal(run.state) && !run.unreachable);
  if (live && ticker === null) {
    // Refresh the elapsed labels only. Re-rendering the whole page every second
    // made the transcript and the debug pane visibly flicker while a Run was live.
    ticker = setInterval(
      () => safeRender("计时", () => chatView.renderElapsed(store.getState())),
      1000,
    );
  } else if (!live && ticker !== null) {
    clearInterval(ticker);
    ticker = null;
  }
}

function setText(node, value) {
  const next = value ?? "";
  if (node.textContent !== next) node.textContent = next;
}

function setData(node, name, value) {
  const next = value ?? "";
  if (node.dataset[name] !== next) node.dataset[name] = next;
}

function render(state) {
  debugPanel.syncIdentity(state.identity);

  const banner = state.banner ?? (state.stream.statusUnavailable ? {
    kind: "info", text: "暂时无法确认任务状态，正在重新同步。",
  } : state.stream.degraded ? {
    kind: "info", text: "流式显示暂时中断，任务仍在执行，正在重新同步。",
  } : null);
  if (dom.banner.hidden !== !banner) dom.banner.hidden = !banner;
  dom.bannerDismiss.hidden = !state.banner;
  if (banner) {
    setData(dom.banner, "kind", banner.kind);
    setText(dom.bannerText, banner.text);
  }

  setData(document.body, "ready", state.ready ? "true" : "false");
  // One broken view must not freeze the whole page silently: report and continue.
  safeRender("会话列表", () => sidebar.render(state));
  safeRender("工作区", () => workspace.sync(state));
  safeRender("团队", () => teams.sync(state.identity));
  safeRender("输入草稿", () => renderComposerDraft(state));
  safeRender("定时排期", () => schedules.sync(state));
  safeRender("定时任务", () => tasks.sync(state));
  renderChatAndComposer(state);
  if (config.debug.enabled) safeRender("调试面板", () => debugPanel.render(state));
  syncTicker(state);
}

let lastRenderError = null;
/**
 * One broken view must not freeze the page silently. The error goes straight to
 * the banner DOM — never back through the store, which would re-enter render and
 * could turn a repeating failure into a loop.
 */
function safeRender(part, fn) {
  try {
    fn();
    if (lastRenderError === part) lastRenderError = null;
  } catch (error) {
    console.error(`[p0] ${part}渲染失败`, error);
    if (lastRenderError === part) return;
    lastRenderError = part;
    dom.banner.hidden = false;
    dom.banner.dataset.kind = "error";
    dom.bannerText.textContent = `${part}渲染失败：${error?.message ?? error}`;
  }
}

store.subscribe(render);
render(store.getState());
void authView.refresh();

// Handy for the multi-tenant experiments: inspect state from the console.
globalThis.p0 = { config, api, storage, store, session };
