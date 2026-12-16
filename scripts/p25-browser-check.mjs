import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { existsSync } from "node:fs";
import { mkdtemp, readFile } from "node:fs/promises";
import path from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { loginBrowser } from "./browser-fixture.mjs";

const [base, temporary, deleted, retained, instruction] = process.argv.slice(2);
const browser = process.env.P0_BROWSER_PATH ?? [
  "C:/Program Files (x86)/Microsoft/Edge/Application/msedge.exe",
  "C:/Program Files/Google/Chrome/Application/chrome.exe",
  "/usr/bin/chromium",
  "/usr/bin/google-chrome",
].find(existsSync);
assert(browser, "Set P0_BROWSER_PATH to a Chromium browser");
const profile = await mkdtemp(path.join(temporary, "p25-browser-"));
const child = spawn(browser, [
  "--headless=new", "--disable-gpu", "--no-first-run", "--disable-extensions",
  "--window-size=1280,900", "--remote-debugging-port=0", `--user-data-dir=${profile}`, "about:blank",
], { windowsHide: true, stdio: "ignore" });

async function until(label, probe) {
  const deadline = Date.now() + 14000;
  while (Date.now() < deadline) {
    const result = await probe();
    if (result) return result;
    await delay(100);
  }
  throw new Error(`Timed out: ${label}`);
}

let socket;
try {
  const port = await until("DevTools port", async () => {
    try { return Number((await readFile(path.join(profile, "DevToolsActivePort"), "utf-8")).split("\n")[0]); }
    catch (error) { if (error.code === "ENOENT") return null; throw error; }
  });
  const tabs = await (await fetch(`http://127.0.0.1:${port}/json/list`)).json();
  socket = new WebSocket(tabs.find((tab) => tab.type === "page").webSocketDebuggerUrl);
  await new Promise((resolve, reject) => {
    socket.addEventListener("open", resolve, { once: true });
    socket.addEventListener("error", reject, { once: true });
  });
  let nextId = 0;
  const pending = new Map();
  socket.addEventListener("message", ({ data }) => {
    const reply = JSON.parse(data);
    const call = pending.get(reply.id);
    if (!call) return;
    pending.delete(reply.id);
    if (reply.error) call.reject(new Error(reply.error.message));
    else call.resolve(reply.result);
  });
  const send = (method, params = {}) => new Promise((resolve, reject) => {
    const id = ++nextId;
    pending.set(id, { resolve, reject });
    socket.send(JSON.stringify({ id, method, params }));
  });
  const evaluate = async (expression) => {
    const result = await send("Runtime.evaluate", { expression, returnByValue: true, awaitPromise: true });
    if (result.exceptionDetails) throw new Error(result.exceptionDetails.exception?.description ?? expression);
    return result.result?.value;
  };
  const waitFor = (label, expression) => until(label, async () => {
    try { return await evaluate(expression); }
    catch (error) { if (error.message.includes("context")) return false; throw error; }
  });
  const click = (selector) => evaluate(`document.querySelector(${JSON.stringify(selector)}).click()`);
  const q = (selector) => `document.querySelector(${JSON.stringify(selector)})`;
  const fill = (selector, value) => evaluate(`${q(selector)}.value = ${JSON.stringify(value)}`);
  const clickMoreAction = async (row, label) => {
    const menu = row + " .sidebar__menu";
    const isOpen = `document.querySelector(${JSON.stringify(menu)})?.matches(":popover-open")`;
    assert.equal(await evaluate(isOpen), false);
    assert.equal(await evaluate(`document.querySelector(${JSON.stringify(menu)}).getClientRects().length`), 0);
    await click(row + " .sidebar__more");
    await waitFor("opened More menu", isOpen);
    await evaluate(`Array.from(document.querySelectorAll(${JSON.stringify(menu + ":popover-open button")}))
      .find(button => button.textContent === ${JSON.stringify(label)}).click()`);
  };
  const selected = (id) => `document.querySelector('.sidebar__item[data-active="true"]')?.title === ${JSON.stringify(id)}`;
  const reload = async (id) => {
    const previous = await evaluate("window.__p25Page");
    await send("Page.reload");
    await waitFor("fresh conversation view", `window.__p25Page !== ${JSON.stringify(previous)} && (${selected(id)})`);
  };

  await send("Page.enable");
  await send("Page.addScriptToEvaluateOnNewDocument", { source: `
    window.__p25Page = crypto.randomUUID();
    window.confirm = () => true;
  ` });
  await send("Page.navigate", { url: base });
  await loginBrowser({ wait: waitFor, q, click, fill }, "user-a");
  await waitFor("initial conversation", selected(deleted));
  await waitFor("composer ready", "!document.querySelector('#composer-send').disabled");
  await evaluate(`(() => {
    const input = document.querySelector("#composer-input");
    input.value = "A draft";
    input.dispatchEvent(new Event("input", { bubbles: true }));
    const original = window.fetch;
    const gate = Promise.withResolvers();
    window.releaseDetails = () => { window.fetch = original; gate.resolve(); };
    window.fetch = async (url, options) => {
      if (String(url).endsWith("/conversations/" + ${JSON.stringify(retained)})) {
        await gate.promise;
      }
      return original(url, options);
    };
  })()`);
  await click(`.sidebar__item[title="${retained}"]`);
  await waitFor("send blocked while loading B", "document.querySelector('#composer-send').disabled");
  assert.equal(await evaluate(selected(deleted)), true);
  assert.equal(await evaluate("document.querySelector('#composer-input').value"), "A draft");
  await evaluate("window.releaseDetails()");
  await waitFor("B ready", selected(retained) + " && !document.querySelector('#composer-send').disabled");
  assert.equal(await evaluate("document.querySelector('#composer-input').value"), "");
  await click(`.sidebar__item[title="${deleted}"]`);
  await waitFor("A draft restored", selected(deleted) + " && document.querySelector('#composer-input').value === 'A draft'");
  const fullStorage = await evaluate(`(() => {
    const write = Storage.prototype.setItem;
    const original = window.fetch;
    let posts = 0;
    try {
      Storage.prototype.setItem = () => { throw new DOMException("full", "QuotaExceededError"); };
      window.fetch = (url, options) => {
        if (options?.method === "POST") { posts++; return Promise.reject(new Error("unexpected POST")); }
        return original(url, options);
      };
      document.querySelector("#composer-send").click();
      return [posts, document.querySelector("#composer-input").value, p0.store.getState().banner?.text];
    } finally {
      Storage.prototype.setItem = write;
      window.fetch = original;
    }
  })()`);
  assert.deepEqual(fullStorage.slice(0, 2), [0, "A draft"]);
  assert.match(fullStorage[2], /消息未发送/);
  await waitFor("historical instruction", `document.querySelector(".schedule-instruction-detail p")?.textContent === ${JSON.stringify(instruction)}`);
  const conversationRow = ".sidebar__row:has(.sidebar__item[data-active='true'])";
  const more = `document.querySelector(${JSON.stringify(conversationRow + " .sidebar__more")})`;
  const moreOpacity = `getComputedStyle(${more}).opacity`;
  assert.equal(await evaluate(moreOpacity), "0");
  const rowCenter = await evaluate(`(() => {
    const rect = document.querySelector(${JSON.stringify(conversationRow)}).getBoundingClientRect();
    return {x: rect.left + rect.width / 2, y: rect.top + rect.height / 2};
  })()`);
  await send("Input.dispatchMouseEvent", { type: "mouseMoved", ...rowCenter });
  await waitFor("conversation More on hover", `${moreOpacity} === "1"`);
  await send("Input.dispatchMouseEvent", { type: "mouseMoved", x: 400, y: 60 });
  await waitFor("conversation More after moving away", `${moreOpacity} === "0"`);
  await evaluate(`${more}.focus()`);
  assert.equal(await evaluate(moreOpacity), "1");
  await evaluate(`${more}.blur()`);

  const appErrors = () => evaluate(`document.querySelector('[data-kind="error"]:not([hidden])')?.textContent ?? ""`);
  const timezoneField = 'document.querySelector(\'#schedule-form [name="timezone"]\')';
  const taskCard = "#task-list [data-task-id]";
  const taskTitle = `${taskCard} .sidebar__item-title`;
  const taskTitleText = `document.querySelector(${JSON.stringify(taskTitle)})?.textContent`;
  await click("#open-tasks");
  await waitFor("scheduled task in library", `${taskTitleText} === ${JSON.stringify(instruction)}`);
  assert.equal(await evaluate('document.querySelector("#task-pane").hidden'), false);
  assert.equal(await evaluate('document.querySelector("#conversation-pane").hidden'), true);
  assert.equal(await evaluate('document.querySelector("#open-schedules")'), null);
  assert.equal(await evaluate(`document.querySelectorAll(${JSON.stringify(taskCard)}).length`), 1);
  assert.match(await evaluate(`document.querySelector(${JSON.stringify(taskCard)}).textContent`), /下次 .+/);
  await click(taskCard);
  await waitFor("one task detail with schedule and run history", `!document.getElementById("task-schedule").hidden && document.querySelector("#task-run-history [data-run-id]")`);
  await click("#task-schedule-edit");
  assert.equal(await evaluate('document.querySelector("#schedules-dialog").open'), true);
  assert.equal(await evaluate('document.querySelector("#schedule-instruction-field").hidden'), true);
  assert.equal(await evaluate(`document.getElementById("schedule-attachments").hidden`), true);
  assert.equal(await evaluate(`${timezoneField}.tagName`), "SELECT");
  assert.equal(await evaluate(`${timezoneField}.value`), "Etc/UTC");
  await evaluate(`(() => {
    const fields = document.getElementById("schedule-form").elements;
    fields.weekday.value = "1";
    fields.local_time.value = "12:30";
  })()`);
  await click("#schedule-create");
  await waitFor("saved plan inside the task detail", 'document.getElementById("task-detail-dialog").open && !document.getElementById("schedules-dialog").open && document.getElementById("task-detail-schedule").textContent.includes("周一 12:30")');
  await evaluate('document.getElementById("task-detail-form").elements.instruction.value = "Security updates only"');
  await click("#task-detail-save");
  await waitFor("saved task definition", `${taskTitleText} === "Security updates only"`);
  assert.equal(await evaluate('document.getElementById("task-detail-form").elements.title.value'), "Security updates only");
  await reload(deleted);
  await waitFor("original instruction after editing", `document.querySelector(".schedule-instruction-detail p")?.textContent === ${JSON.stringify(instruction)}`);
  await click("#open-tasks");
  await waitFor("edited plan after refresh", `${taskTitleText} === "Security updates only" && document.querySelector(${JSON.stringify(taskCard)}).textContent.includes("Etc/UTC")`);
  await click(taskCard);
  await waitFor("active plan controls", '!document.getElementById("task-detail-content").hidden && !document.getElementById("task-schedule-disable").hidden');
  await click("#task-schedule-disable");
  await waitFor("disabled plan on the same task", 'document.getElementById("task-detail-schedule").textContent.includes("已停用") && !document.getElementById("task-schedule-delete").disabled');
  assert.equal(await evaluate('document.getElementById("task-detail-run").disabled'), false);
  await click("#task-schedule-delete");
  await waitFor("removed task", 'document.getElementById("task-list").textContent.includes("暂无定时任务") && !document.getElementById("task-detail-dialog").open');
  assert.equal(await evaluate('document.querySelector(".schedule-instruction-detail p").textContent'), instruction);
  await click("#new-schedule");
  assert.equal(await evaluate('document.querySelector("#schedules-dialog").open'), true);
  assert.equal(await evaluate('document.querySelector("#schedules-title").textContent'), "新建定时任务");
  assert.equal(await evaluate(`${timezoneField}.value`), await evaluate('Intl.DateTimeFormat().resolvedOptions().timeZone || "UTC"'));
  assert.equal(await evaluate(`${timezoneField}.querySelectorAll("optgroup").length`), 2);
  await evaluate(`(() => {
    document.querySelector('#schedule-form [name="instruction"]').value = "New sidebar task";
    ${timezoneField}.value = "America/New_York";
  })()`);
  await click("#schedule-create");
  await waitFor("created scheduled task in library", `${taskTitleText} === "New sidebar task"`);
  assert.match(await evaluate(`document.querySelector(${JSON.stringify(taskCard)}).textContent`), /America\/New_York/);
  assert.equal(await evaluate(`p0.api.listSchedules().then(([plan]) => plan.conversation_id)`), deleted);
  await click("#show-conversations");
  assert.equal(await evaluate('document.querySelector("#task-pane").hidden'), true);
  const cacheKey = await evaluate(`import("./js/config.js").then(({config, storageKeys}) => {
    const key = storageKeys(config).conversationRecord(p0.store.getState().identity, ${JSON.stringify(deleted)});
    localStorage.setItem(key, JSON.stringify({version: config.storageVersion, conversationId: ${JSON.stringify(deleted)},
      pending: [{key: "stale-key", message: "stale retry"}]}));
    return key;
  })`);
  await evaluate(`document.getElementById("composer-input").value = "draft to clear"`);
  await evaluate(`${more}.focus()`);
  await clickMoreAction(conversationRow, "删除会话");
  await waitFor("surviving conversation", selected(retained));
  assert.equal(await evaluate(`localStorage.getItem(${JSON.stringify(cacheKey)})`), null);
  assert.equal(await evaluate(`document.getElementById("composer-input").value`), "");
  await reload(retained);
  assert.equal(await evaluate(`Array.from(document.querySelectorAll(".sidebar__item")).some(button => button.title === ${JSON.stringify(deleted)})`), false);
  await send("Emulation.setDeviceMetricsOverride", { width: 600, height: 900, deviceScaleFactor: 1, mobile: false });
  await waitFor("narrow drawer closed", 'document.body.dataset.sidebarOpen === "false"');
  await click("#toggle-sidebar");
  await send("Emulation.setTouchEmulationEnabled", { enabled: true, maxTouchPoints: 1 });
  await waitFor("conversation More on touch", `${moreOpacity} === "1"`);
  await click("#open-tasks");
  assert.equal(await evaluate('document.body.dataset.sidebarOpen'), "true");
  assert.equal(await evaluate('document.querySelector("#task-pane").hidden'), false);
  assert.equal(await appErrors(), "");
  console.log(JSON.stringify({ sidebar: true, moreMenus: true, created: true, edited: true, disabled: true,
    hoverMore: true, timezoneSelect: true, originalInstruction: instruction, deleted, retained, refreshed: true }));
} finally {
  socket?.close();
  child.kill();
}
