import assert from "node:assert/strict";
import { writeFile } from "node:fs/promises";
import path from "node:path";
import { loginBrowser, withBrowser } from "./fixture.mjs";

const [base, temporary, room] = process.argv.slice(2);
const instrument = `(() => {
  const request = window.fetch.bind(window);
  window.pages = [];
  window.fetch = async (input, options) => {
    const url = new URL(input, location.href);
    if (url.pathname.endsWith("/messages") && options?.method === "GET") {
      // Exercise the real server cursor at a reply boundary with a two-row fixture.
      url.searchParams.set("limit", "1");
      pages.push(url.searchParams.get("after"));
      return request(url.href, options);
    }
    return request(input, options);
  };
})()`;

await withBrowser(temporary, "r21-history", async (tab) => {
  await tab.send("Page.enable");
  await tab.send("Page.addScriptToEvaluateOnNewDocument", { source: instrument });
  await tab.send("Page.navigate", { url: base });
  assert.equal(await loginBrowser(tab, "user-a"), room);
  const reload = async () => {
    const previous = await tab.evaluate("performance.timeOrigin");
    await tab.send("Page.reload");
    await tab.wait("fresh document", `performance.timeOrigin !== ${previous} && window.p0?.store.getState().ready`);
  };
  const draft = `p0.store.getState().runs[0]?.draft === 'Step one. Step two. ' &&
    p0.store.getState().stream.status === 'streaming' &&
    document.querySelector('.bubble--assistant[data-final=false] .reply-content')?.textContent.trim() === 'Step one. Step two.'`;
  const formal = `p0.store.getState().messages[1]?.published === true &&
    !p0.store.getState().runs[0]?.draft &&
    document.querySelector('.bubble--assistant[data-final=true] .reply-content')?.textContent.trim() === 'Step one. Step two. Tail.'`;
  await tab.fill("#composer-input", "Two Steps");
  await tab.click("#composer-send");
  await tab.wait("PG fragment and live tail", draft);
  await reload();
  await tab.wait("draft after reload", draft);
  await writeFile(path.join(temporary, "r21-ready"), "1");
  await tab.wait("formal reply across pages", formal);
  await reload();
  await tab.wait("formal reply after reload", formal);
  const [user, answer] = await tab.evaluate("p0.store.getState().messages");
  assert.ok(await tab.evaluate(`pages.includes(${JSON.stringify(user.id)})`));
  assert.deepEqual(answer.parts.map(part => part.type), ["text", "tool", "text"]);
  assert.equal(answer.parts.at(-1).message_id, answer.id);
  assert.equal(answer.parts[1].name, "web_search");
  assert.equal(JSON.stringify(answer).includes("fixture"), false);
  assert.equal(await tab.evaluate("document.querySelectorAll('.bubble--assistant[data-final=true]').length"), 1);
});
