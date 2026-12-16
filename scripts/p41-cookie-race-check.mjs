import assert from "node:assert/strict";
import { loginBrowser, withBrowser } from "./browser-fixture.mjs";

const [base, temporary, path] = process.argv.slice(2);
const password = "  verbatim pass中文  ";

await withBrowser(temporary, "p41-cookie-order", async (first) => {
  await first.send("Page.enable");
  await first.send("Page.addScriptToEvaluateOnNewDocument", { source: "window.pageToken = crypto.randomUUID();" });
  await first.send("Page.navigate", { url: base });
  const conversation = await loginBrowser(first, "race-alice", password);
  const alice = await first.evaluate("p0.api.me()");
  const second = await first.newTab();
  await second.send("Page.enable");
  await second.send("Page.navigate", { url: base });
  await second.wait("second tab is signed in as A", `p0.store.getState().ready && ${second.q("#account-name")}.textContent === "race-alice"`);

  const body = {
    "/api/conversations/{id}/messages": { message: "Delayed renewal" },
    "/api/auth/tenant": { tenant_id: "tenant-a" },
    "/api/auth/logout": {},
  }[path];
  // This wire request stays open while the application's own requests are aborted on logout.
  await first.evaluate(`void fetch(${JSON.stringify(path.replace("{id}", encodeURIComponent(conversation)))}, {
    method: "POST", headers: {
      "Content-Type": "application/json", "Idempotency-Key": crypto.randomUUID(), "X-Expected-Tenant": ${JSON.stringify(alice.tenant_id)},
      "X-Expected-User": ${JSON.stringify(alice.user_id)},
    }, body: ${JSON.stringify(JSON.stringify(body))},
  }).then(async response => { await response.text(); window.lateStatus = response.status; })`);
  assert.equal((await fetch(new URL("/api/fixture/held", base))).status, 200);
  assert.equal(await first.evaluate("window.lateStatus === undefined"), true);

  if (path === "/api/auth/logout") await second.send("Page.reload");
  else await second.click("#auth-logout");
  await loginBrowser(second, "race-bob", password);
  const bob = await second.evaluate("p0.api.me()");
  assert.equal(bob.username, "race-bob");
  const released = await fetch(new URL("/api/fixture/release", base), {
    method: "POST", headers: { Origin: new URL(base).origin },
  });
  assert.equal(released.status, 200);
  const lateStatus = await first.wait("A's held HTTP response reached the browser", "window.lateStatus");
  assert.equal(lateStatus, { "/api/conversations/{id}/messages": 202, "/api/auth/tenant": 200, "/api/auth/logout": 204 }[path]);

  const page = await second.evaluate("performance.timeOrigin");
  await second.send("Page.reload");
  await second.wait("reloaded page", `performance.timeOrigin !== ${page} && Boolean(window.p0)`);
  const result = await second.evaluate(`fetch("/api/auth/me", { cache: "no-store" }).then(async response => ({ status: response.status, view: await response.json() }))`);
  assert.equal(result.status, 200, "A's delayed Set-Cookie must not evict B");
  assert.equal(result.view.user_id, bob.user_id);
  process.stdout.write(JSON.stringify({ late_response: path, account_after_reload: result.view.username }));
});
