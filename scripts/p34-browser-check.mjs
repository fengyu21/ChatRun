import assert from "node:assert/strict";
import { loginBrowser, withBrowser } from "./browser-fixture.mjs";

const [base, temporary] = process.argv.slice(2);
await withBrowser(temporary, "p34", async ({ send, evaluate, wait, q, click, fill }) => {
  await send("Page.enable");
  await send("Page.addScriptToEvaluateOnNewDocument", {
    source: "window.freshPage = crypto.randomUUID();",
  });
  await send("Page.navigate", { url: base });
  await loginBrowser({ wait, q, click, fill }, "user-a");
  const conv = await wait("chat Ready", "p0.store.getState().ready && p0.store.getState().conversationId");
  await fill("#composer-input", "P34 browser slow chat");
  await click("#composer-send");
  const runId = await wait("partial text", `document.querySelector("#messages .turn[data-run-id]")?.innerText.includes("Browser partial text") && document.querySelector("#messages .turn[data-run-id]").dataset.runId`);
  const turn = `#messages .turn[data-run-id="${runId}"]`;
  const diagnosis = "#run-trace-dialog";
  await click(`${turn} [data-action="stop-run"]`);
  await wait("cancel marker", `${q(turn)}?.innerText.includes("已取消 · 未完成")`);
  await wait("cancelled text is persisted", `p0.store.getState().turns.some(turn =>
    turn.runId === ${JSON.stringify(runId)} && turn.assistantMessage?.interrupted &&
    turn.assistantMessage?.content === "Browser partial text.")`);

  const firstPage = await evaluate("freshPage");
  await evaluate("localStorage.clear()");
  await send("Page.reload");
  await wait("cold browser restores the interrupted message",
    `freshPage !== ${JSON.stringify(firstPage)} && p0.store.getState().ready && p0.store.getState().conversationId === ${JSON.stringify(conv)} && ${q(turn)}?.innerText.includes("已取消 · 未完成") && ${q(turn)}.innerText.includes("Browser partial text")`);

  const trace = `${turn} [data-action="trace-run"]`;
  await send("Emulation.setDeviceMetricsOverride", { width: 390, height: 844, deviceScaleFactor: 1, mobile: false });
  assert.equal(await evaluate(`${q(trace)}.getClientRects().length`), 0);
  await click(`${turn} .bubble__foot [data-action="run-more"]`);
  assert.equal(await evaluate(`(() => {
    const rect = ${q(trace)}.parentElement.getBoundingClientRect();
    return rect.width > 0 && rect.left >= 8 && rect.right <= innerWidth - 8;
  })()`), true);
  await click(trace);
  await wait("owner trace rebuilt from server",
    `${q(diagnosis)}.open && ${q(diagnosis)}.textContent.includes("收到停止请求") && ${q(diagnosis)}.textContent.includes("第 1 次已登记")`);
  await evaluate(`${q(diagnosis)}.close()`);
  await send("Emulation.clearDeviceMetricsOverride");

  const task = await evaluate(`(async () => {
    const task = await p0.api.createSchedule({ conversation_id: p0.store.getState().conversationId,
        instruction: "P34 browser slow task", weekday: 1, local_time: "09:00", timezone: "UTC" }, crypto.randomUUID());
    const run = await p0.api.runTask(task.task_id, crypto.randomUUID());
    return { ...task, run_id: run.run_id };
  })()`);
  await wait("task started", `p0.api.getRun(${JSON.stringify(task.run_id)}).then(run => run.state === "running")`);
  await click("#open-tasks");
  const taskEntry = `#task-list [data-task-id="${task.task_id}"]`;
  await wait("task library", `${q(taskEntry)}`);
  await click(taskEntry);
  const history = `#task-run-history [data-run-id="${task.run_id}"]`;
  await wait("task stop available", `${q(history + ' [data-action="stop-run"]')}`);
  await click(`${history} [data-action="stop-run"]`);
  await wait("task cancellation reflected in history", `${q(history)}?.innerText.includes("已取消")`);
  await click(`${history} [data-action="trace-run"]`);
  await wait("task trace from another conversation",
    `${q(diagnosis)}.open && ${q(diagnosis)}.textContent.includes("收到停止请求")`);
  process.stdout.write(JSON.stringify({ runId, task: task.task_id, reloaded: true }));
});
