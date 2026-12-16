import assert from "node:assert/strict";
import { loginBrowser, withBrowser } from "./browser-fixture.mjs";

const [base, temporary] = process.argv.slice(2);
await withBrowser(temporary, "p45-readback", async (browser) => {
  const { send, click, fill, wait, evaluate, q } = browser;
  const report = `[...document.querySelectorAll("#workspace-files article")].find(row => row.innerText.includes("Readback.md"))`;
  const action = (label) => `[...${report}.querySelectorAll("button")].find(button => button.textContent === ${JSON.stringify(label)})`;

  await send("Page.enable");
  await send("Page.navigate", { url: base });
  await loginBrowser(browser, "readback-browser", process.env.P45_READBACK_BROWSER_PASSWORD);
  await fill("#composer-input", "P32 export");
  await click("#composer-send");
  await wait("published report", `${q("#messages")}.innerText.includes("Readback.md") && ${q("#messages")}.innerText.includes("Review complete.")`);

  const original = await evaluate("p0.store.getState().conversationId");
  await click("#new-conversation");
  await wait("new conversation", `p0.store.getState().ready && p0.store.getState().conversationId !== ${JSON.stringify(original)} && p0.store.getState().conversationId`);
  await click("#open-workspace");
  await wait("owned report in workspace", `Boolean(${report})`);
  assert.equal(await evaluate(`Boolean(${action("共享")})`), false);
  await evaluate(`${action("添加到消息")}.click()`);
  await wait("report in composer", `${q("#composer-attachments")}.innerText.includes("Readback.md")`);
  await fill("#composer-input", "P32 review");
  await click("#composer-send");
  await wait("completed review and attachment visible in new chat", `${q("#messages")}.innerText.includes("Review complete.") && ${q("#messages")}.innerText.includes("Readback.md")`);
  await click('#messages [data-action="run-more"]');
  await click('#messages [data-action="trace-run"]');
  await wait("Markdown coverage in saved trace", `${q("#run-trace-dialog")}.innerText.includes("已读完") && ${q("#run-trace-dialog")}.innerText.includes("读取字符")`);
});
