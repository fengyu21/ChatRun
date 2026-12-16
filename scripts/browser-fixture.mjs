import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { existsSync } from "node:fs";
import { mkdtemp, readFile } from "node:fs/promises";
import path from "node:path";
import { setTimeout as delay } from "node:timers/promises";

export async function loginBrowser({ wait, q, click, fill }, username, password = "p41-fixture-password") {
  await wait("login form", `${q("#auth-form")} && !${q("#auth-form")}.hidden && !${q("#auth-shell")}.hidden`);
  await fill('#auth-form [name="username"]', username);
  await fill('#auth-form [name="password"]', password);
  await click("#auth-submit");
  return wait("authenticated conversation", `p0.store.getState().ready && ${q("#account-name")}.textContent === ${JSON.stringify(username)} && p0.store.getState().conversationId`);
}

export async function withBrowser(temporary, prefix, run) {
  const browser = process.env.P0_BROWSER_PATH ?? [
    "C:/Program Files (x86)/Microsoft/Edge/Application/msedge.exe",
    "C:/Program Files/Google/Chrome/Application/chrome.exe", "/usr/bin/chromium", "/usr/bin/google-chrome",
  ].find(existsSync);
  assert(browser, "Set P0_BROWSER_PATH to a Chromium browser");
  const profile = await mkdtemp(path.join(temporary, `${prefix}-browser-`));
  const child = spawn(browser, [
    "--headless=new", "--disable-gpu", "--no-first-run", "--window-size=1280,900",
    "--remote-debugging-port=0", `--user-data-dir=${profile}`, "about:blank",
  ], { windowsHide: true, stdio: "ignore" });

  async function until(label, probe) {
    const deadline = Date.now() + 12000;
    while (Date.now() < deadline) {
      const result = await probe();
      if (result) return result;
      await delay(60);
    }
    throw new Error(`Timed out: ${label}`);
  }

  const sockets = new Set();
  async function attach(target) {
    const socket = new WebSocket(target.webSocketDebuggerUrl);
    sockets.add(socket);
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
    async function evaluate(expression) {
      const result = await send("Runtime.evaluate", { expression, returnByValue: true, awaitPromise: true });
      if (result.exceptionDetails) throw new Error(result.exceptionDetails.exception?.description ?? expression);
      return result.result?.value;
    }
    const wait = (label, expression) => until(label, async () => {
      try { return await evaluate(expression); }
      catch (error) { if (/context|p0 is not defined/i.test(error.message)) return false; throw error; }
    });
    const q = (selector) => `document.querySelector(${JSON.stringify(selector)})`;
    const click = (selector) => evaluate(`${q(selector)}.click()`);
    const fill = (selector, value, event = "input") => evaluate(`(() => {
      const field = ${q(selector)};
      field.value = ${JSON.stringify(value)};
      field.dispatchEvent(new Event(${JSON.stringify(event)}, { bubbles: true }));
    })()`);
    return { send, evaluate, wait, q, click, fill };
  }

  try {
    const port = await until("DevTools port", async () => {
      try { return Number((await readFile(path.join(profile, "DevToolsActivePort"), "utf-8")).split("\n")[0]); }
      catch (error) { if (error.code === "ENOENT") return null; throw error; }
    });
    const debug = `http://127.0.0.1:${port}`;
    const tabs = await (await fetch(`${debug}/json/list`)).json();
    const primary = await attach(tabs.find((tab) => tab.type === "page"));
    async function newTab() {
      const tab = await fetch(`${debug}/json/new?about:blank`, { method: "PUT" });
      assert.equal(tab.status, 200);
      return attach(await tab.json());
    }
    return await run({ ...primary, newTab });
  } finally {
    for (const socket of sockets) socket.close();
    child.kill();
  }
}
