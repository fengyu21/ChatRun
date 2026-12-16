import assert from "node:assert/strict";
import { loginBrowser, withBrowser } from "./browser-fixture.mjs";

const [base, temporary, room] = process.argv.slice(2);
const instrument = `(() => {
  const request = window.fetch.bind(window);
  window.r04Wires = [];
  window.fetch = async (input, options) => {
    const url = new URL(input, window.location.href);
    const response = await request(input, options);
    if (url.pathname.endsWith('/stream') || url.pathname.endsWith('/events')) {
      window.r04Wires.push({path: url.pathname});
      const entry = window.r04Wires.at(-1);
      void response.clone().text().then((wire) => {
        entry.first = JSON.parse(wire.split('\\n').find(line => line.startsWith('data: ')).slice(6));
      }).catch(() => {}).finally(() => { entry.drained = true; });
    }
    if (options?.method === 'POST' && url.pathname.endsWith('/messages') && response.ok) {
      const deadline = performance.now() + 8000;
      while (performance.now() < deadline) {
        const status = await (await request(url.href.replace(/messages$/, 'status'))).json();
        if (!status.active_runs.length && status.latest_finished_run_id) break;
        await new Promise(resolve => setTimeout(resolve, 25));
      }
    }
    return response;
  };
})()`;

await withBrowser(temporary, "r04-idle", async (first) => {
  const navigate = async (tab) => {
    await tab.send("Page.enable");
    await tab.send("Page.addScriptToEvaluateOnNewDocument", { source: instrument });
    await tab.send("Page.navigate", { url: base });
  };
  await navigate(first);
  assert.equal(await loginBrowser(first, "user-a"), room);
  const passive = [];
  for (let i = 0; i < 5; i++) passive.push(await first.newTab());
  await Promise.all(passive.map(navigate));
  const tabs = [first, ...passive];
  await Promise.all(tabs.map(tab => tab.wait("idle conversation is ready", `
    p0.store.getState().ready && p0.store.getState().conversationId === ${JSON.stringify(room)}`)));
  assert.deepEqual(await Promise.all(tabs.map(tab => tab.evaluate("r04Wires.length"))), Array(6).fill(0));
  const protocols = await Promise.all(tabs.map((tab, index) => tab.evaluate(`(async () => {
    const url = new URL('/api/healthz?joint-tab=${index}', location.href).href;
    const response = await fetch(url, {cache: 'no-store'});
    if (!response.ok) throw new Error('Local API health request failed');
    await response.text();
    return performance.getEntriesByName(url).at(-1)?.nextHopProtocol;
  })()`)));
  assert.deepEqual(protocols, Array(6).fill("http/1.1"));

  await first.fill("#composer-input", "Joint acceptance instant result");
  await first.click("#composer-send");
  const snapshot = await first.wait("the first SSE frame references the formal answer", "r04Wires[0]?.first");
  assert.equal(snapshot.type, "conversation.snapshot");
  assert.ok(snapshot.data.latest_finished_run_id && snapshot.data.latest_message_id);
  assert.equal(snapshot.data.baseline, null);
  await first.wait("formal result displayed and idle connection closed", `
    ${first.q("#messages")}.innerText.includes('Fixture instant answer.') && p0.store.getState().stream.status === 'closed'`);
  // Chromium may focus a passive tab during the brief interval in which the Run is active.
  await Promise.all(tabs.map(tab => tab.wait("idle tabs released every SSE request", `
    r04Wires.every(wire => wire.drained && wire.path === ${JSON.stringify(`/api/conversations/${room}/stream`)}) &&
    ['idle', 'closed'].includes(p0.store.getState().stream.status)`)));
  assert.equal(await first.evaluate("r04Wires.length"), 1);

  await first.click("#new-conversation");
  await first.wait("switch to a different idle conversation", `
    p0.store.getState().ready && p0.store.getState().conversationId !== ${JSON.stringify(room)}`);
  assert.equal(await first.evaluate("r04Wires.length"), 1);
});
