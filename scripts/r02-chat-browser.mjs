import assert from "node:assert/strict";
import { access, writeFile } from "node:fs/promises";
import path from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { loginBrowser, withBrowser } from "./browser-fixture.mjs";

const [base, temporary, room, validFile, replacement] = process.argv.slice(2);
await withBrowser(temporary, "r02", async (first) => {
  const trackSubmission = `(() => {
    if (window.r02FetchInstalled) return true;
    const request = window.fetch.bind(window);
    window.r04StreamPaths = [];
    window.fetch = async (url, options) => {
      const location = new URL(url, window.location.href);
      if (location.pathname.endsWith('/stream') || location.pathname.endsWith('/events')) {
        window.r04StreamPaths.push(location.pathname);
      }
      const result = await request(url, options);
      if (options?.method === 'POST' && String(url).endsWith('/messages')) {
        const count = Number(sessionStorage.getItem('r02-posts') || 0) + 1;
        sessionStorage.setItem('r02-posts', String(count));
        if (count === 1) throw new Error('Fixture lost the committed receipt');
      }
      return result;
    };
    window.r02FetchInstalled = true;
    return true;
  })()`;
  await first.send("Page.enable");
  await first.send("Page.addScriptToEvaluateOnNewDocument", { source: trackSubmission });
  await first.send("Page.navigate", { url: base });
  assert.equal(await loginBrowser(first, "user-a"), room);
  const second = await first.newTab();
  await second.send("Page.navigate", { url: base });
  await second.wait("second tab opened the same conversation", `p0.store.getState().ready && p0.store.getState().conversationId === ${JSON.stringify(room)}`);
  assert.equal(await first.evaluate(trackSubmission), true);

  await Promise.all([first.fill("#composer-input", "First submission"), second.fill("#composer-input", "Second submission")]);
  await Promise.all([first.click("#composer-send"), second.click("#composer-send")]);
  try {
    await first.wait("lost response has one pending message", "p0.store.getState().pending.some(item => item.unconfirmed)");
  } catch (error) {
    const details = await first.evaluate(`({
      protocol: p0.store.getState().conversation?.chat_protocol,
      pending: p0.store.getState().pending.length, banner: p0.store.getState().banner,
      sent: sessionStorage.getItem('r02-posts'), disabled: ${first.q("#composer-send")}.disabled,
      count: p0.store.getState().messages.length
    })`);
    throw new Error(`${error.message} ${JSON.stringify(details)}`);
  }
  await second.wait("second response has a server Run", "p0.store.getState().activeRunId && p0.store.getState().pending.length === 0");
  await first.send("Page.reload");
  await first.wait("refresh resolves the submission", "p0.store.getState().ready && p0.store.getState().pending.length === 0 && p0.store.getState().messages.length === 3");
  assert.equal(await first.evaluate("window.r02FetchInstalled"), true);
  assert.equal(await first.evaluate("sessionStorage.getItem('r02-posts')"), "1");
  assert.equal(await first.evaluate("new Set(p0.store.getState().messages.slice(1).map(row => row.run_id)).size"), 1);

  await first.fill("#composer-input", "Existing draft");
  await first.click('[data-action="restore-unexecuted"]');
  await first.wait("lost file blocks sending while draft and available file survive",
    `${first.q("#composer-input")}.value === 'Existing draft\\n\\nRecover this message' && ${first.q("#composer-send")}.disabled && ${first.q("#composer-attachments")}.innerText.includes('文件已失效')`);
  await first.evaluate(`${first.q("#composer-input")}.dispatchEvent(new KeyboardEvent('keydown', {key: 'Enter', bubbles: true}))`);
  assert.equal(await first.evaluate("sessionStorage.getItem('r02-posts')"), "1");
  await first.click('[aria-label="移除附件 文件已失效"]');
  await first.wait("send enabled after removing the missing attachment", `!${first.q("#composer-send")}.disabled`);
  if (replacement) {
    await writeFile(path.join(temporary, "revoke-next"), "true");
    const deadline = Date.now() + 12000;
    while (true) {
      try { await access(path.join(temporary, "revoked")); break; }
      catch (error) { if (error.code !== "ENOENT" || Date.now() > deadline) throw error; }
      await delay(30);
    }
    await first.click("#composer-send");
    await first.wait("server rejection restores the draft with the newly invalid attachment",
      `${first.q("#composer-input")}.value === 'Existing draft\\n\\nRecover this message' && ${first.q("#composer-send")}.disabled && ${first.q("#composer-attachments")}.innerText.includes('文件已失效')`);
    assert.equal(await first.evaluate("sessionStorage.getItem('r02-posts')"), "2");
    assert.equal(await first.evaluate("p0.store.getState().messages.length"), 3);
    await first.click('[aria-label="移除附件 文件已失效"]');
    await first.click("#open-workspace");
    const card = `[...document.querySelectorAll('#workspace-files article')].find(row => row.innerText.includes('replacement.pdf'))`;
    await first.wait("replacement PDF available", `Boolean(${card})`);
    await first.evaluate(`[...${card}.querySelectorAll('button')].find(button => button.textContent === '添加到消息').click()`);
  }
  await first.click("#composer-send");
  await first.wait("manual submission has its own receipt",
    `p0.store.getState().messages.some(row => row.content === 'Existing draft\\n\\nRecover this message' && JSON.stringify(row.attachment_ids) === ${JSON.stringify(JSON.stringify([replacement || validFile]))})`);
  assert.deepEqual(await first.evaluate("window.r04StreamPaths"), [`/api/conversations/${room}/stream`]);
  await writeFile(path.join(temporary, "browser-ready"), "true");
  await first.wait("the worker result is visible in browser history", `${first.q("#messages")}.innerText.includes('Fixture browser answer.')`);
  await second.wait("the other tab received the same formal answer", `${second.q("#messages")}.innerText.includes('Fixture browser answer.')`);
  await first.wait("the conversation subscription closed when idle", `p0.store.getState().stream.status === 'closed'`);
  assert.deepEqual(await first.evaluate("window.r04StreamPaths"), [`/api/conversations/${room}/stream`]);
});
