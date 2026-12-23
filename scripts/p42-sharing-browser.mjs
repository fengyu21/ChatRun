import assert from "node:assert/strict";
import { mkdtemp, readFile } from "node:fs/promises";
import path from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { loginBrowser, withBrowser } from "./browser-fixture.mjs";

const [base, temporary, team, pdf] = process.argv.slice(2);
const password = "  verbatim pass中文  ";
await withBrowser(temporary, "p42-sharing", async (browser) => {
  const { send, click, fill, wait, evaluate, q } = browser;
  const file = `[...document.querySelectorAll("#workspace-files article")].find(row => row.innerText.includes("shared-evidence.pdf"))`;
  const action = (label) => `[...${file}.querySelectorAll("button")].find(button => button.textContent === ${JSON.stringify(label)})`;
  const work = () => click("#open-workspace");
  const closeWork = () => click("#workspace-dialog header button");
  async function enter(username) {
    await loginBrowser(browser, username, password);
    if (await evaluate(`${q("#tenant-select")}.value`) !== team) await fill("#tenant-select", team, "change");
    await wait("active team", `p0.store.getState().ready && p0.api.me().then(view => view.tenant_id === ${JSON.stringify(team)})`);
  }
  async function signOut() {
    await click("#auth-logout");
    await wait("signed out", `!${q("#auth-shell")}.hidden`);
  }

  const downloads = await mkdtemp(path.join(temporary, "file-downloads-"));
  await send("Browser.setDownloadBehavior", { behavior: "allow", downloadPath: path.resolve(downloads) });
  async function downloaded(name) {
    const deadline = Date.now() + 12000;
    while (Date.now() < deadline) {
      try { return await readFile(path.join(downloads, name)); }
      catch (error) { if (error.code !== "ENOENT") throw error; }
      await delay(60);
    }
    throw new Error(`Download did not finish: ${name}`);
  }

  await send("Page.enable");
  await send("Page.navigate", { url: base });
  await enter("browser-share-a");
  await work();
  const { root } = await send("DOM.getDocument");
  const { nodeId } = await send("DOM.querySelector", { nodeId: root.nodeId, selector: "#pdf-picker" });
  await send("Page.setInterceptFileChooserDialog", { enabled: true });
  await click("#workspace-upload");
  await send("DOM.setFileInputFiles", { nodeId, files: [pdf] });
  await wait("uploaded PDF", `Boolean(${file})`);
  await evaluate(`${action("共享")}.click()`);
  await wait("B offered as a team member", `[...${q('#file-share-member select')}.options].some(option => option.textContent === "browser-share-b")`);
  const bob = await evaluate(`[...${q('#file-share-member select')}.options].find(option => option.textContent === "browser-share-b").value`);
  await fill("#file-share-member select", bob, "change");
  await click("#file-share-member button");
  await wait("grant visible to owner", `${q("#file-sharing-grants")}.innerText.includes("browser-share-b")`);
  await click("#file-sharing header button");
  await closeWork();
  await signOut();

  await enter("browser-share-b");
  const initial = await evaluate("p0.store.getState().conversationId");
  await click("#new-conversation");
  const chat = await wait("new conversation", `p0.store.getState().ready && p0.store.getState().conversationId !== ${JSON.stringify(initial)} && p0.store.getState().conversationId`);
  await work();
  await wait("shared PDF visible to B", `(${file})?.innerText.includes("共享给我")`);
  assert.equal(await evaluate(`Boolean(${action("共享")})`), false);
  await evaluate(`${action("下载")}.click()`);
  assert.deepEqual(await downloaded("shared-evidence.pdf"), await readFile(pdf));
  await evaluate(`${action("添加到消息")}.click()`);
  await wait("selected shared PDF in composer", `${q("#composer-attachments")}.innerText.includes("shared-evidence.pdf")`);
  await fill("#composer-input", "P42 browser");
  await click("#composer-send");
  await wait("Agent returned report", `${q("#messages")}.innerText.includes("P42 model finished.") && ${q("#messages")}.innerText.includes("TeamEvidence.md")`);
  const report = await evaluate("p0.api.listFiles().then(files => files.find(file => file.name === 'TeamEvidence.md').id)");
  await signOut();

  await enter("browser-share-a");
  await work();
  await wait("owner PDF to revoke", `Boolean(${file})`);
  await evaluate(`${action("共享")}.click()`);
  await wait("private restore available", `!${q("#file-sharing-fields")}.disabled && !${q("#file-restore-private")}.disabled`);
  await click("#file-restore-private");
  await wait("all grants removed", `!${q("#file-sharing-fields")}.disabled && ${q("#file-restore-private")}.disabled && !${q("#file-sharing-grants")}.innerText`);
  await click("#file-sharing header button");
  await closeWork();
  assert.equal(await evaluate(`fetch("/api/files/${report}/content").then(res => res.status)`), 404);
  await signOut();

  await enter("browser-share-b");
  await work();
  assert.equal(await evaluate(`p0.api.getFileContent(${JSON.stringify(report)}).then(blob => blob.text())`), "# Shared PDF evidence");
  await wait("B can download the report after revocation", `(() => {
    const row = [...document.querySelectorAll("#workspace-files article")]
      .find(card => card.querySelector(".resource-name")?.textContent === "TeamEvidence.md");
    const download = row && [...row.querySelectorAll("button")].find(b => b.textContent === "下载");
    if (!download || !download.getClientRects().length || download.disabled) return false;
    if (${file}) throw new Error("Revoked PDF still visible");
    download.click();
    return true;
  })()`);
  assert.equal((await downloaded("TeamEvidence.md")).toString(), "# Shared PDF evidence");
  process.stdout.write(JSON.stringify({ chat, report }));
});
