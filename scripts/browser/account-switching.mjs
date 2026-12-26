import assert from "node:assert/strict";
import { loginBrowser, withBrowser } from "./fixture.mjs";

const [base, temporary, releaseUrl] = process.argv.slice(2);
const password = "  verbatim pass中文  ";
const alice = "alice-p41", bob = "bob-p41";
const readyAs = (user) => `p0.store.getState().ready && document.querySelector("#account-name").textContent === ${JSON.stringify(user)}`;
const signIn = `!document.querySelector("#auth-shell").hidden && !document.querySelector("#auth-form").hidden`;

await withBrowser(temporary, "p41", async (first) => {
  const { evaluate, wait, q, click, fill, send } = first;
  await send("Page.enable");
  await send("Page.addScriptToEvaluateOnNewDocument", { source: "window.pageToken = crypto.randomUUID();" });
  await send("Page.navigate", { url: base });
  const firstConversation = await loginBrowser(first, alice, password);
  const personal = await evaluate("p0.api.me()");
  assert(!await evaluate("document.cookie.includes('agenttry_session')"));

  await fill("#composer-input", "private draft from Alice");
  const pageToken = await evaluate("pageToken");
  await send("Page.reload");
  await wait("same principal restores draft on reload", `pageToken !== ${JSON.stringify(pageToken)} && ${readyAs(alice)} && ${q("#composer-input")}.value === "private draft from Alice"`);

  const second = await first.newTab();
  await second.send("Page.enable");
  await second.send("Page.navigate", { url: base });
  await second.wait("second tab shares Cookie", readyAs(alice));

  async function start(marker) {
    await fill("#composer-input", `P41 ${marker}`);
    await click("#composer-send");
    const id = await wait(`live ${marker} Run`, `p0.store.getState().activeRunId && ${q("#messages")}.innerText.includes(${JSON.stringify(`Started ${marker}.`)}) && p0.store.getState().activeRunId`);
    const room = await evaluate("p0.store.getState().conversationId");
    const path = `/api/conversations/${encodeURIComponent(room)}/stream?stream_version=2`;
    await evaluate(`(() => {
      window.wire = { chunks: 0 };
      void (async () => {
        const response = await fetch(${JSON.stringify(path)}, { cache: "no-store" });
        wire.status = response.status;
        const reader = response.body.getReader();
        for (;;) {
          const { done } = await reader.read();
          if (done) { wire.ended = performance.now(); return; }
          wire.chunks++;
        }
      })().catch(error => { wire.error = error.message; });
    })()`);
    await wait(`raw ${marker} SSE reader opened`, "wire.status === 200 && wire.chunks > 0");
    return { id, path };
  }

  async function signOutWhileRunning({ path }) {
    await evaluate("wire.logout = performance.now()");
    await second.click("#auth-logout");
    await second.wait("logout acknowledgement", signIn);
    await wait("cross-tab logout clears page", `${signIn} && !p0.store.getState().identity`);
    const ms = await wait("server closes raw Session stream", "wire.ended && wire.ended - wire.logout");
    assert(ms > 0 && ms < 5000, `Session stream closed in ${ms} ms`);
    const retry = await evaluate(`fetch(${JSON.stringify(path)}).then(r => r.status)`);
    assert.equal(retry, 401);
    return Math.round(ms);
  }

  async function release(marker) {
    const response = await fetch(releaseUrl, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ marker }) });
    assert.equal(response.status, 200);
  }

  const idle = await start("idle");
  await fill("#composer-input", "Alice's unsent private draft");
  await evaluate(`(() => {
    window.normalFetch = window.fetch.bind(window);
    window.fetch = async (...args) => {
      const response = await normalFetch(...args);
      if (String(args[0]).endsWith("/conversations") && args[1]?.method === "GET" && !window.releaseStale) {
        await new Promise(resolve => { window.releaseStale = resolve; });
      }
      return response;
    };
    void p0.api.listConversations().then(() => { window.staleResult = "applied"; }, error => { window.staleResult = error.name; });
  })()`);
  await wait("A response held in old tab", "typeof releaseStale === 'function'");
  await second.evaluate(`(() => {
    const before = window.fetch;
    window.fetch = (...args) => {
      if (String(args[0]).endsWith("/auth/logout")) { window.fetch = before; return Promise.reject(new TypeError("fixture offline")); }
      return before(...args);
    };
  })()`);
  await second.click("#auth-logout");
  await second.wait("logout failure is retryable", `!${second.q("#app")}.hidden && ${second.q("#account-status")}.textContent.includes("退出失败")`);

  const idleMs = await signOutWhileRunning(idle);
  await release("idle");
  await second.click("#auth-mode");
  await second.fill('#auth-form [name="username"]', bob);
  await second.fill('#auth-form [name="password"]', password);
  await second.click("#auth-submit");
  await second.wait("registration returns to login", `${second.q("#auth-title")}.textContent === "登录" && ${second.q("#auth-status")}.textContent.includes("注册成功")`);
  assert.equal(await second.evaluate("fetch('/api/auth/me').then(r => r.status)"), 401);
  await loginBrowser(second, bob, password);
  await wait("first tab loads B", readyAs(bob));
  await evaluate("releaseStale(); window.fetch = normalFetch;");
  await wait("old response is discarded", "window.staleResult === 'AbortError'");
  assert.equal(await evaluate(`${q("#composer-input")}.value`), "");
  assert(!await evaluate(`${q("#messages")}.innerText.includes("Started idle")`));
  assert(!await evaluate("Object.values(localStorage).some(value => value.includes('unsent private draft'))"));
  assert.equal(await evaluate(`fetch(${JSON.stringify(`/api/runs/${idle.id}`)}).then(r => r.status)`), 404);

  await second.click("#auth-logout");
  await loginBrowser(second, alice, password);
  await wait("A sees result completed while logged out", `${readyAs(alice)} && ${q("#messages")}.innerText.includes("Finished idle offline.") && ${q("#messages")}.innerText.includes("AuthEvidence.md")`);
  assert.equal(await evaluate("p0.store.getState().conversationId"), firstConversation);
  const report = await evaluate(`(async () => {
    const files = await p0.api.listFiles();
    const report = files.find(file => file.name === "AuthEvidence.md");
    return (await p0.api.getFileContent(report.id)).text();
  })()`);
  assert(report.includes("Verified report."));
  const trace = await evaluate(`p0.api.getRunTrace(${JSON.stringify(idle.id)})`);
  assert.equal(trace.run.state, "succeeded");
  assert(trace.events.some((event) => event.type === "run.finished" && event.data.state === "succeeded"));

  await click("#new-conversation");
  await wait("new conversation", `p0.store.getState().ready && p0.store.getState().conversationId !== ${JSON.stringify(firstConversation)}`);
  const busy = await start("busy");
  await wait("continuous model output", `${q("#messages")}.innerText.includes("Still working.") && wire.chunks > 1`);
  const busyMs = await signOutWhileRunning(busy);
  await release("busy");
  await loginBrowser(second, alice, password);
  await wait("continuous result was persisted", `${readyAs(alice)} && ${q("#messages")}.innerText.includes("Finished busy offline.")`);

  await fill("#composer-input", "private old tenant draft");
  await second.fill("#tenant-select", "tenant-a", "change");
  await wait("same Cookie switches tenant in both tabs", `${readyAs(alice)} && ${q("#tenant-select")}.value === "tenant-a" && !${q("#messages")}.innerText.includes("Finished busy offline.")`);
  assert.equal(await evaluate(`${q("#composer-input")}.value`), "");
  const staleStatus = await evaluate(`fetch('/api/conversations', {
    method:'POST', headers:{'Content-Type':'application/json', 'X-Expected-Tenant':${JSON.stringify(personal.tenant_id)}, 'X-Expected-User':${JSON.stringify(personal.user_id)}}, body:'{}',
  }).then(response => response.status)`);
  assert.equal(staleStatus, 403);
  const beforeReload = await evaluate("pageToken");
  await send("Page.reload");
  await wait("chosen tenant retained on reload", `pageToken !== ${JSON.stringify(beforeReload)} && ${readyAs(alice)} && ${q("#tenant-select")}.value === "tenant-a"`);

  process.stdout.write(JSON.stringify({ idle_ms: idleMs, busy_ms: busyMs, stale_status: staleStatus, report_verified: true }));
});
