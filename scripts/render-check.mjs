/**
 * View-layer regression check: real page, real modules, a real browser.
 *
 *   node scripts/render-check.mjs [frontendBase] [--screenshot <path>] [--dark] [--folded]
 *
 * `--screenshot` also writes a picture of the seeded states; `--dark` renders that
 * screenshot with the stylesheet's own dark-mode tokens applied; `--folded` puts
 * both side panes away first. The window is 1400x900 unless P0_WINDOW_SIZE says
 * otherwise — set it to 600,900 to check the narrow-window layout instead.
 *
 * The script serves a check page next to the app; the page seeds localStorage,
 * injects the real index.html markup and imports the real app.js; the browser's
 * dumped DOM is then asserted on. It is self-contained: `fetch` is stubbed to fail
 * fast inside the page, so no Conversation is created, no Run is submitted, no
 * model is called and no SSE stream stays open.
 *
 * Two environment lessons are baked in, both found the hard way:
 *  - the browser is launched through a shell with stdout redirected to a file.
 *    Under spawnSync with piped stdio, `--dump-dom` reliably returned zero bytes
 *    here (while the same command from a shell returned the whole DOM).
 *  - every launch gets its own profile directory, and nothing is written back to
 *    the script over the network: an in-flight request keeps the renderer busy and
 *    the page then never reaches the idle state the browser waits for.
 *
 * Why this exists: two view-layer bugs shipped that every state-level test passed.
 * One appended the turn wrapper object instead of its element, so every message
 * rendered as "[object Object]"; the other threw while updating a turn, which
 * silently stopped the whole page from rendering. Only a real DOM shows either.
 */

import { spawnSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import process from "node:process";

const args = process.argv.slice(2);
// The screenshot path is a flag value, not a positional: only a URL counts as
// the frontend base.
const frontendBase = (args.find((arg) => /^https?:\/\//.test(arg)) ?? "http://127.0.0.1:8000").replace(/\/+$/, "");
const screenshotIndex = args.indexOf("--screenshot");
const screenshotPath = screenshotIndex >= 0 ? args[screenshotIndex + 1] : null;
const darkScreenshot = args.includes("--dark");
// `--folded` photographs the quiet layout: conversation column and debug pane
// both put away, which is what a reader of the app (rather than of the debug
// data) would normally look at.
const foldedScreenshot = args.includes("--folded");

const projectRoot = path.resolve(import.meta.dirname, "..");
const checkPage = path.join(projectRoot, "frontend", "__render-check.html");

let failures = 0;
function report(name, ok, extra = "") {
  if (!ok) failures += 1;
  console.log(`${ok ? "PASS" : "FAIL"}  ${name}${extra ? ` — ${extra}` : ""}`);
}

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

const BROWSERS = {
  win32: [
    "C:/Program Files (x86)/Microsoft/Edge/Application/msedge.exe",
    "C:/Program Files/Microsoft/Edge/Application/msedge.exe",
    "C:/Program Files/Google/Chrome/Application/chrome.exe",
  ],
  darwin: [
    "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
    "/Applications/Microsoft Edge.app/Contents/MacOS/Microsoft Edge",
  ],
  linux: ["/usr/bin/google-chrome", "/usr/bin/chromium", "/usr/bin/chromium-browser"],
};

function findBrowser() {
  const override = process.env.P0_BROWSER_PATH;
  if (override && fs.existsSync(override)) return override;
  return (BROWSERS[process.platform] ?? []).find((candidate) => fs.existsSync(candidate)) ?? null;
}

/**
 * Launch through a shell with stdout/stderr redirected to files, like an
 * interactive run would. Returns the dumped DOM (empty unless `--dump-dom`).
 */
function launchBrowser(browser, url, extraArgs = []) {
  const tag = `${process.pid}-${Math.random().toString(16).slice(2)}`;
  const profileDir = path.join(os.tmpdir(), `p0-render-check-${tag}`);
  const domFile = path.join(os.tmpdir(), `p0-render-dom-${tag}.html`);
  const errFile = path.join(os.tmpdir(), `p0-render-err-${tag}.log`);
  // The width decides the layout under test: a wide window gets the foldable
  // conversation column, a narrow one the overlay drawer. Run the check at 600px
  // (P0_WINDOW_SIZE=600,900) to exercise the drawer branch.
  const windowSize = process.env.P0_WINDOW_SIZE ?? "1400,900";
  try {
    const args = [
      "--headless=new",
      "--disable-gpu",
      "--no-first-run",
      "--disable-extensions",
      `--user-data-dir=${profileDir.replace(/\\/g, "/")}`,
      "--virtual-time-budget=15000",
      `--window-size=${windowSize}`,
      ...extraArgs,
      url,
    ];
    const command = `"${browser}" ${args.map((arg) => `"${arg}"`).join(" ")} > "${domFile}" 2> "${errFile}"`;
    spawnSync(command, { shell: true, timeout: 90000, encoding: "utf8" });
    return {
      dom: fs.existsSync(domFile) ? fs.readFileSync(domFile, "utf8") : "",
      stderr: fs.existsSync(errFile) ? fs.readFileSync(errFile, "utf8") : "",
    };
  } finally {
    fs.rmSync(profileDir, { recursive: true, force: true });
    fs.rmSync(domFile, { force: true });
    fs.rmSync(errFile, { force: true });
  }
}

async function renderPage(browser, { attempts = 3 } = {}) {
  const checkUrl = `${frontendBase}/__render-check.html`;
  for (let attempt = 1; attempt <= attempts; attempt += 1) {
    const { dom, stderr } = launchBrowser(browser, checkUrl, ["--dump-dom"]);
    if (dom.includes("ChatRun") && dom.includes('id="messages"')) return dom;
    if (attempt < attempts) {
      await sleep(600);
    } else {
      console.error("      browser produced no usable DOM:");
      console.error(`      ${dom.length} bytes dumped`);
      console.error(`      stderr: ${stderr.split("\n").slice(0, 3).join(" | ")}`);
    }
  }
  return "";
}

function checkMarkup(state) {
  return `<!doctype html>
<html lang="zh-CN"><head><meta charset="utf-8"><title>render check</title></head>
<body>
<script type="module">
const state = ${JSON.stringify(state)};
const { config, identityScope, storageKeys } = await import("./js/config.js?v=6");
const principal = { user_id: "render-user", username: "render", tenant_id: "render-tenant",
  tenants: [{ id: "render-tenant", name: "Render fixture" }] };
const keys = storageKeys(config);
const scope = identityScope(principal);
// ?folded=1 photographs the app with both side panes put away.
if (location.search.includes("folded=1")) {
  localStorage.setItem("p0chat:sidebar-open", "false");
  localStorage.setItem("p0chat:debug-open", "false");
}
const { createStorage } = await import("./js/storage.js?v=14");
const storage = createStorage({ keys, config });
storage.saveConversationState(scope, state);
for (const item of state.pending) storage.saveMessageSubmission(scope, state.conversationId, item);
localStorage.setItem(keys.conversations(scope), JSON.stringify([
  { id: state.conversationId, title: "渲染检查会话", createdAt: state.savedAt, lastUsedAt: state.savedAt, unavailable: false },
  { id: "conv_render_other", title: "另一个本机会话", createdAt: state.savedAt, lastUsedAt: state.savedAt, unavailable: true },
]));

// Real fetch first, so this page can still load the app markup...
const source = await fetch("./index.html", { cache: "no-store" }).then((response) => response.text());

// ?dark=1 wants the stylesheet's own dark-mode token block applied
// unconditionally: a headless browser will not switch prefers-color-scheme on its
// own, and building the palette from app.css keeps this screenshot honest about
// the real tokens. The text is read now but injected after the real stylesheet
// below — equal-specificity rules are decided by document order, so a <style>
// that comes first would simply lose to app.css.
let darkTokens = null;
if (location.search.includes("dark=1")) {
  const css = await (await fetch("./app.css", { cache: "no-store" })).text();
  const marker = css.indexOf("@media (prefers-color-scheme: dark)");
  if (marker !== -1) {
    const open = css.indexOf("{", marker);
    let depth = 0;
    let index = open;
    for (; index < css.length; index += 1) {
      if (css[index] === "{") depth += 1;
      else if (css[index] === "}") {
        depth -= 1;
        if (depth === 0) break;
      }
    }
    darkTokens = css.slice(open + 1, index);
  }
}

// 用合成的 me 响应进入应用，其余请求走离线测试分支。
window.fetch = (url) => new URL(url, location.href).pathname === "/api/auth/me"
  ? Promise.resolve(Response.json(principal))
  : Promise.reject(new Error("render-check: network disabled"));

const parsed = new DOMParser().parseFromString(source, "text/html");
document.head.append(...[...parsed.head.children].filter((node) => node.tagName !== "SCRIPT"));
if (darkTokens !== null) {
  const style = document.createElement("style");
  style.id = "forced-dark";
  style.textContent = darkTokens;
  document.head.append(style);
}
document.body.replaceChildren(...parsed.body.childNodes);
await import(parsed.querySelector('script[type="module"][src]').getAttribute("src"));

// Let init, the error banner and one ticker interval settle.
await new Promise((resolve) => setTimeout(resolve, 1600));

// Churn probes. A live Run re-renders on every SSE event while the one-second
// ticker updates the elapsed labels; the same DOM nodes must survive that, the
// node count must not grow, and nothing but the durations may change. This is the
// "[object Object]"-era bug class in its modern form: an expensive re-render that
// rebuilds nodes it did not need to touch, which the user sees as flicker.
const normalize = (markup) => markup.replace(/\\d+ 分 \\d+ 秒|\\d+ 秒/g, "T");
const firstHtml = normalize(document.documentElement.outerHTML);
const probes = {
  turn: document.querySelector("article.turn"),
  assistantText: document.querySelector(".bubble--assistant .bubble__text"),
  runRow: document.querySelector(".debug__row"),
  eventRow: document.querySelector(".event-log li"),
  sidebarItem: document.querySelector('.sidebar__item[data-active="true"]'),
  count: document.querySelectorAll("*").length,
};
const timerBefore = document.querySelector(".run-status__timer").textContent;
await new Promise((resolve) => setTimeout(resolve, 1600));
const report = {
  turnNodeStable: probes.turn === document.querySelector("article.turn") && probes.turn.isConnected,
  assistantTextStable: probes.assistantText === document.querySelector(".bubble--assistant .bubble__text"),
  runRowStable: probes.runRow === document.querySelector(".debug__row"),
  eventRowStable: probes.eventRow === document.querySelector(".event-log li"),
  sidebarItemStable: probes.sidebarItem === document.querySelector('.sidebar__item[data-active="true"]'),
  nodeCountStable: probes.count === document.querySelectorAll("*").length,
  htmlStable: firstHtml === normalize(document.documentElement.outerHTML),
  timerTicked: timerBefore !== document.querySelector(".run-status__timer").textContent,
};

// 推送同一条回复的草稿和终态，复用生产消息视图。
const { createChatView } = await import("./js/ui/chat-view.js?v=17");
const markdownRoot = document.createElement("div");
const markdownView = createChatView({ root: markdownRoot });
const longCode = "const value = 42; // " + "code".repeat(56);
const historyText = [
  "## 历史回复", "", "- **列表**", "", "> 引用", "",
  "| 一 | 二 | 三 | 四 | 五 | 六 |", "| --- | --- | --- | --- | --- | --- |", "| 左 | 右 | 3 | 4 | 5 | 6 |", "",
  "~~~js", longCode, "~~~", "",
  "[来源](https://example.com/reference) [不安全](javascript:void(0))", "",
  "<b data-raw-html>原始标签</b> ![替代文字](https://example.com/image.png)",
].join("\\n");
const historyTurn = {
  key: "history", userMessage: { content: "**原始用户文本**" },
  supplements: [{ id: "supplement", content: "补充背景", input_state: "pending" }],
  assistantMessage: { content: historyText },
};
const draftRun = { ...state.runs[0], draft: "## 草稿标题\\n\\n第一段 **加" };
const liveTurn = { key: "live", run: draftRun };
const renderMarkdownTurns = (turn = liveTurn) =>
  markdownView.render({ identity: "user-a", turns: [historyTurn, turn] });
renderMarkdownTurns();
const historyNode = markdownRoot.querySelector('[data-turn-key="history"]');
const liveNode = markdownRoot.querySelector('[data-turn-key="live"]');
const historyBody = historyNode.querySelector(".reply-content");
const liveBody = liveNode.querySelector(".reply-content");
const historyHeading = historyBody.querySelector("h2");
const supplementRow = historyNode.querySelector('.turn-supplements .row--user');
report.supplementVisible = supplementRow?.querySelector(".bubble__text")?.textContent === "补充背景" &&
  supplementRow.querySelector(".supplement-label")?.textContent === "补充 · 等待处理" &&
  !supplementRow.closest(".turn-supplements").hidden;
report.markdownHistory = historyHeading?.textContent === "历史回复" &&
  historyBody.querySelector("ul li strong")?.textContent === "列表" &&
  historyBody.querySelector("blockquote p")?.textContent === "引用" &&
  historyBody.querySelector(".markdown-table table td")?.textContent === "左" &&
  historyBody.querySelector("pre code.language-js")?.textContent.trim() === longCode;
markdownRoot.style.cssText = "position: fixed; width: 320px; visibility: hidden";
document.body.append(markdownRoot);
report.markdownOverflow = [historyBody.querySelector("pre"), historyBody.querySelector(".markdown-table")]
  .every((node) => node && node.clientWidth <= markdownRoot.clientWidth && node.scrollWidth > node.clientWidth) &&
  markdownRoot.scrollWidth === markdownRoot.clientWidth;
markdownRoot.remove();
report.markdownSafe = historyBody.querySelectorAll("a").length === 1 &&
  historyBody.querySelector("a").href === "https://example.com/reference" &&
  !historyBody.querySelector("[data-raw-html], img") &&
  historyBody.textContent.includes("<b data-raw-html>原始标签</b> 替代文字") &&
  historyNode.querySelector(".row--user .bubble__text").textContent === "**原始用户文本**";
report.markdownFirstChunk = liveBody.querySelector("h2")?.textContent === "草稿标题" &&
  liveBody.textContent.includes("第一段 **加");

const renderDraft = (draft) => renderMarkdownTurns({ ...liveTurn, run: { ...draftRun, draft } });
let writes = 0;
const observer = new MutationObserver((records) => { writes += records.length; });
observer.observe(liveBody, { childList: true });
renderDraft(draftRun.draft + "粗");
renderDraft(draftRun.draft + "粗**");
renderDraft(draftRun.draft + "粗**内容");
const stillBatched = !liveBody.querySelector("strong");
await new Promise((resolve) => setTimeout(resolve, 120));
observer.disconnect();
report.markdownBatched = stillBatched && writes === 1 &&
  liveBody.querySelector("strong")?.textContent === "加粗" && liveBody.textContent.includes("内容");

const finalText = "## 最终标题\\n\\n[最终来源](https://example.com/final)";
renderDraft(draftRun.draft + " 草稿尾巴");
renderMarkdownTurns({
  ...liveTurn, run: { ...draftRun, state: "succeeded" }, assistantMessage: { content: finalText },
});
await new Promise((resolve) => setTimeout(resolve, 120));
report.markdownFinal = liveNode === markdownRoot.querySelector('[data-turn-key="live"]') &&
  liveBody.querySelector("h2")?.textContent === "最终标题" &&
  liveBody.querySelector("a")?.href === "https://example.com/final" &&
  liveNode.querySelector(".caret").hidden && historyHeading === historyBody.querySelector("h2");

let copied = null;
Object.defineProperty(navigator, "clipboard", {
  configurable: true,
  value: { writeText: async (text) => { copied = text; } },
});
const copyButton = liveNode.querySelector(".copy-button");
report.copyIcon = Boolean(copyButton?.querySelector("svg[aria-hidden=true] rect")) &&
  !copyButton.textContent.trim() && copyButton.getAttribute("aria-label") === "复制回复";
copyButton.click();
await Promise.resolve();
delete navigator.clipboard;
report.markdownCopy = copied === finalText;
report.copyFeedback = copyButton.dataset.copied === "true" && copyButton.title === "已复制" &&
  getComputedStyle(copyButton.querySelector(".copy-button__check")).display !== "none";

const partial = "**未完成";
renderDraft(draftRun.draft + " 另一段草稿");
renderMarkdownTurns({ ...liveTurn, run: { ...draftRun, state: "failed", draft: "", partial } });
await new Promise((resolve) => setTimeout(resolve, 120));
report.markdownInterrupted = liveBody.textContent === partial && !liveBody.firstElementChild &&
  !liveNode.querySelector(".bubble__foot .tag").hidden;

// Sidebar collapse. On a wide window the header button folds the column and puts
// it back. Transitions are switched off first: their progress under the browser's
// virtual clock is not something a fixed sleep can be trusted to outlast, and a
// fold that is measured mid-animation reads as a flake, not as a behaviour.
const noMotion = document.createElement("style");
noMotion.textContent = "*,*::before,*::after{transition:none !important;animation:none !important}";
document.head.append(noMotion);
const composerInput = document.getElementById("composer-input");
const composerBox = composerInput.closest(".composer__box");
const unfocusedShadow = getComputedStyle(composerBox).boxShadow;
const wasDisabled = composerInput.disabled;
composerInput.disabled = false;
composerInput.focus();
report.composerFocusRing = composerInput.matches(":focus-visible") &&
  getComputedStyle(composerInput).outlineStyle === "none" &&
  getComputedStyle(composerBox).boxShadow !== unfocusedShadow;
composerInput.blur();
composerInput.disabled = wasDisabled;

const sidebar = document.querySelector(".sidebar");
const sidebarToggle = document.getElementById("toggle-sidebar");
const settle = () => new Promise((resolve) => setTimeout(resolve, 60));
const widthOf = () => Math.round(sidebar.getBoundingClientRect().width);
report.viewportWidth = window.innerWidth;
report.bodySidebarOpenAtLoad = document.body.dataset.sidebarOpen === "true";
report.sidebarWidthOpen = widthOf();
report.expandedAtLoad = sidebarToggle.getAttribute("aria-expanded") === "true";
sidebarToggle.click();
await settle();
report.sidebarWidthClosed = widthOf();
report.expandedWhileClosed = sidebarToggle.getAttribute("aria-expanded") === "true";
report.openAfterFirstClick = document.body.dataset.sidebarOpen === "true";
sidebarToggle.click();
await settle();
report.sidebarWidthReopened = widthOf();
report.openAfterSecondClick = document.body.dataset.sidebarOpen === "true";

const marker = document.createElement("div");
marker.id = "render-churn";
marker.dataset.result = Object.entries(report)
  .map(([key, value]) => key + "=" + (typeof value === "boolean" ? (value ? 1 : 0) : value))
  .join(",");
document.body.append(marker);
</script>
</body></html>
`;
}

function seededState() {
  const now = Date.now();
  return {
    conversationId: "conv_render_check",
    runs: [
      {
        id: "run_check_streaming",
        message: "seeded streaming message",
        submittedAt: new Date(now - 75000).toISOString(),
        state: "running",
        phase: "generating",
        cursor: 12,
        draft: "流式草稿：**这是已经收到的部分回复。**",
      },
      {
        id: "run_check_failed",
        message: "seeded failed message",
        submittedAt: new Date(now - 240000).toISOString(),
        state: "failed",
        phase: "failed",
        cursor: 6,
        partial: "已经收到的部分回复（未完成）",
        error: {
          category: "upstream_transient",
          code: "model_timeout",
          message: "Model timed out",
          source: "model",
          retryable: true,
        },
      },
    ],
    pending: [
      {
        key: "render-check-pending",
        message: "seeded pending message",
        createdAt: new Date(now - 5000).toISOString(),
        unconfirmed: true,
      },
    ],
    savedAt: new Date().toISOString(),
  };
}

function assertDom(html) {
  report("the page actually rendered", html.includes("ChatRun") && html.includes('id="messages"'));
  report(
    "no wrapper object leaked into the DOM (the [object Object] regression)",
    !html.includes("object Object"),
    `${(html.match(/object Object/g) ?? []).length} occurrence(s)`,
  );

  const turns = (html.match(/<article class="turn[^"]*"/g) ?? []).length;
  report("one turn element per seeded record", turns === 3, `${turns} turn(s)`);
  report("the transcript is not in the empty state", html.includes('data-empty="false"'));

  report("the page formats Markdown in a restored streaming draft", html.includes("流式草稿：<strong>这是已经收到的部分回复。</strong>"));
  report("the streaming turn shows its phase", html.includes("生成中"));
  // The resume cursor is real state, but it is debug detail: it belongs in the
  // debug pane, not in the middle of the conversation.
  report("the transcript no longer repeats the raw SSE cursor", !html.includes("run-status__cursor"));
  report("the debug pane still shows the cursor", html.includes("pg_seq=12"));
  report("the live turn shows elapsed time", /用时 \d+ 分 \d+ 秒|用时 \d+ 秒/.test(html), firstMatch(html, /用时 [^<]*/));

  report("the failed turn keeps its state label", html.includes("失败"));
  report("the failed turn renders the classified error", html.includes("model_timeout（model）: Model timed out"));
  report("a retryable failure offers a resend action", html.includes("重发这条消息"));
  report(
    "a failed Run keeps the text it already streamed",
    html.includes("已经收到的部分回复（未完成）"),
  );
  report("that text is labelled as interrupted", html.includes("已中断"));
  report("and can be copied out before it is lost", html.includes("复制"));

  report("the unacknowledged submission is visible", html.includes("seeded pending message"));
  report("and offers the same idempotency key retry", html.includes("未确认") && html.includes("用同一幂等键重试"));

  report("an unreachable backend is reported instead of failing silently", html.includes("无法连接后端"));
  report("the banner is actually visible", /id="banner"[^>]*data-kind="error"/.test(html) && !/id="banner"[^>]*hidden/.test(html));

  report("message bubbles omit visible sender labels and timestamps", !/avatar--|bubble__meta|你 · /.test(html));
  report("the streaming bubble shows a caret", html.includes('class="caret"'));

  // Sidebar: the local conversation record.
  report("the sidebar has a new-chat control", html.includes("新对话"));
  report("the sidebar keeps cached conversations while offline", html.includes("渲染检查会话") && html.includes("另一个本机会话"));
  report("the active conversation is highlighted", /class="sidebar__item" data-active="true"/.test(html));
  report("an entry the API refused is marked unavailable", html.includes("不可用"));
  report("the sidebar navigation identifies the conversation list", html.includes('aria-label="会话记录"'));
  report("an assistant reply offers a copy action", html.includes("复制"));

  // Layout: the header is chrome only — the session facts belong in the debug pane.
  report("the chat header carries no session metadata", !html.includes("session-meta"));
  report("the debug pane displays the same-origin API", html.includes(`data-field="api">${new URL("/api", frontendBase)}<`));

  // Re-render churn + layout probes: the page's own report (see the check page).
  const churnMatch = /id="render-churn" data-result="([^"]*)"/.exec(html);
  const churn = Object.fromEntries(
    (churnMatch ? churnMatch[1] : "").split(",").filter(Boolean).map((pair) => {
      const at = pair.indexOf("=");
      return [pair.slice(0, at), pair.slice(at + 1)];
    }),
  );
  report("the page reported its probes", Boolean(churnMatch), churnMatch ? churnMatch[1] : "");
  for (const probe of [
    "turnNodeStable",
    "assistantTextStable",
    "runRowStable",
    "eventRowStable",
    "sidebarItemStable",
    "nodeCountStable",
    "htmlStable",
  ]) {
    report(`no re-render churn: ${probe}`, churn[probe] === "1");
  }
  report("the elapsed label still ticks", churn.timerTicked === "1");
  report("focusing the composer highlights only its outer box", churn.composerFocusRing === "1");
  report("history renders headings, lists, quotes, tables and fenced code", churn.markdownHistory === "1");
  report("pending supplements appear beside their Run", churn.supplementVisible === "1");
  report("wide code and tables scroll inside the reply", churn.markdownOverflow === "1");
  report("Markdown filters raw HTML, images and unsafe links", churn.markdownSafe === "1");
  report("the first chunk renders immediately", churn.markdownFirstChunk === "1");
  report("successive chunks are batched and complete inline formatting", churn.markdownBatched === "1");
  report("the persisted reply wins over queued drafts and leaves history intact", churn.markdownFinal === "1");
  report("the copy action returns the original Markdown", churn.markdownCopy === "1");
  report("the copy button uses an icon and an accessible name", churn.copyIcon === "1");
  report("a successful copy shows a check mark", churn.copyFeedback === "1");
  report("an interruption keeps the incomplete source text", churn.markdownInterrupted === "1");

  // The header button has one control and two layouts behind it: it folds the
  // conversation column on a wide window, and opens the overlay drawer on a
  // narrow one. Both are asserted here, against whichever window is in play.
  const viewport = Number(churn.viewportWidth);
  if (viewport >= 961) {
    report("a wide window starts with the conversation column open", churn.sidebarWidthOpen === "266", `viewport ${viewport}px, width ${churn.sidebarWidthOpen}px`);
    report("the fold control reports its state at load", churn.expandedAtLoad === "1");
    report("the header button folds the sidebar column", churn.sidebarWidthClosed === "0", `width ${churn.sidebarWidthClosed}px`);
    report("and the control reports the folded state", churn.expandedWhileClosed === "0");
    report("and puts the column back", churn.sidebarWidthReopened === "266", `width ${churn.sidebarWidthReopened}px`);
  } else {
    report("a narrow window starts with the conversation drawer closed", churn.bodySidebarOpenAtLoad === "0", `viewport ${viewport}px`);
    report("the header button opens the drawer", churn.openAfterFirstClick === "1");
    report("and closes it again", churn.openAfterSecondClick === "0");
  }
  report("the layout under test matches the window width", viewport > 0, `viewport ${viewport}px (set P0_WINDOW_SIZE to switch layouts)`);
}

function firstMatch(html, pattern) {
  return (html.match(pattern) ?? [""])[0].slice(0, 60);
}

async function main() {
  const browser = findBrowser();
  if (!browser) {
    console.log("SKIP  no local Chrome/Edge found; set P0_BROWSER_PATH to run this check");
    return;
  }
  console.log(`browser: ${browser}`);
  console.log("mode:    self-contained (no backend, no model call, network disabled in-page)");

  fs.writeFileSync(checkPage, checkMarkup(seededState()), "utf8");
  try {
    if (screenshotPath) {
      const target = path.resolve(screenshotPath);
      fs.rmSync(target, { force: true });
      const screenshotParams = [];
      if (darkScreenshot) screenshotParams.push("dark=1");
      if (foldedScreenshot) screenshotParams.push("folded=1");
      const query = screenshotParams.length > 0 ? `?${screenshotParams.join("&")}` : "";
      launchBrowser(browser, `${frontendBase}/__render-check.html${query}`, [
        `--screenshot=${target}`,
        "--window-size=1400,900",
        "--hide-scrollbars",
      ]);
      report("screenshot written", fs.existsSync(target), target);
    }

    const html = await renderPage(browser);
    if (!html) {
      report("the page rendered a DOM to assert on", false);
      return;
    }
    report("the page rendered a DOM to assert on", true, `${html.length} bytes`);
    assertDom(html);
  } finally {
    fs.rmSync(checkPage, { force: true });
  }
}

try {
  await main();
} catch (error) {
  failures += 1;
  console.error(`FAIL  unexpected error: ${error?.stack ?? error}`);
}

console.log(failures === 0 ? "\nview-layer render check passed" : `\n${failures} check(s) failed`);
process.exitCode = failures === 0 ? 0 : 1;
