import assert from "node:assert/strict";
import { loginBrowser, withBrowser } from "./browser-fixture.mjs";

const [base, temporary] = process.argv.slice(2);
await withBrowser(temporary, "p31", async ({ send, evaluate, wait, q, click, fill }) => {
  const active = "p0.store.getState().conversationId";
  const approved = "p0.store.getState().conversation?.tasks?.[0]?.id";
  const modal = "#task-proposal-dialog";
  const entry = "#messages [data-proposal-id]";
  const instruction = "#task-proposal-form [name=instruction]";
  const body = "Compare Alpha.pdf and Beta.pdf for experimental conditions. Export a report.";

  await send("Page.enable");
  await send("Page.addScriptToEvaluateOnNewDocument", { source: "window.freshPage = crypto.randomUUID();" });
  await send("Page.navigate", { url: base });
  await loginBrowser({ wait, q, click, fill }, "user-a");
  const source = await wait("source conversation", `p0.store.getState().ready && ${active}`);
  await fill("#composer-input", "Propose an independent comparison");
  await click("#composer-send");
  await wait("SSE opens current proposal", `${q(modal)}.open && ${q(instruction)}.value === ${JSON.stringify(body)}`);
  await click(`${modal} .panel-dialog__header button`);
  await wait("source Run completed while closed", `${q("#messages")}.innerText.includes("pending review")`);
  const previousPage = await evaluate("freshPage");
  await send("Page.reload");
  await wait("pending proposal recovered", `freshPage !== ${JSON.stringify(previousPage)} && ${q(entry)} && ${active} === ${JSON.stringify(source)}`);
  assert.equal(await evaluate(`${q(modal)}.open`), false);

  await click("#auth-logout");
  const foreign = await loginBrowser({ wait, q, click, fill }, "user-b");
  assert.notEqual(foreign, source);
  const foreignHidden = await evaluate(`!${q(entry)} && !${q(modal)}.open`);
  await click("#auth-logout");
  await loginBrowser({ wait, q, click, fill }, "user-a");
  await wait("owner recovers proposal", `${q(entry)} && ${active} === ${JSON.stringify(source)}`);

  await click(entry);
  await wait("reopened proposal", `${q(modal)}.open && !${q("#task-proposal-form")}.hidden`);
  await fill(instruction, `${body} Include a table.`);
  assert.equal(await evaluate(`${q("#task-proposal-confirm")}.disabled`), true);
  await click("#task-proposal-save");
  await wait("new revision saved", `!${q("#task-proposal-confirm")}.disabled`);
  await click("#task-proposal-confirm");
  await wait("target link appears", `!${q("#task-proposal-open")}.hidden && !${q("#task-proposal-open")}.disabled`);
  // A cold conversation stream can start mid-step. Without Redis it only
  // reports state changes, so step.started need not be replayed.
  await evaluate(`(() => {
    const stop = p0.store.subscribe(state => {
      if (state.conversationId === ${JSON.stringify(source)}) return;
      const target = state.runs.find(run => run.id === state.stream.runId);
      if (target?.state === "running") {
        window.observedTaskRun = target.id;
        stop();
      }
    });
  })()`);
  await click("#task-proposal-open");
  const taskId = await wait("target task", `${active} !== ${JSON.stringify(source)} && (${approved})`);
  const observedRun = await wait("target Run streams progress", "window.observedTaskRun");
  await wait("target answer and artifact", `${q("#messages")}.innerText.includes("Comparison finished.") && ${q("#messages")}.innerText.includes("Conditions.md")`);

  await click("#open-tasks");
  assert.equal(await evaluate(`${q("#open-tasks")}.textContent`), "定时任务");
  assert.equal(await evaluate(`Boolean(${q(`#task-list [data-task-id="${taskId}"]`)})`), false);
  const taskEntry = `#conversation-tasks [data-task-id="${taskId}"]`;
  await wait("task available in its conversation", `${q(taskEntry)}`);
  await click(taskEntry);
  await wait("first history row", `${q("#task-run-history [data-run-id]")}`);
  assert.equal(await evaluate(`${q("#task-schedule")}.hidden`), true);
  const originalRun = await evaluate(`${q("#task-run-history [data-run-id]")}.dataset.runId`);
  assert.equal(observedRun, originalRun);
  await click("#task-detail-run");
  await wait("manual run finished", `p0.api.getTask(${JSON.stringify(taskId)}).then(task => task.runs.length === 2 && task.runs.every(run => run.state === "succeeded"))`);
  await click(taskEntry);
  const rerun = `#task-run-history [data-run-id="${originalRun}"] [data-action="rerun-task"]`;
  await wait("historical rerun button", `${q(rerun)}`);
  await click(rerun);
  await wait("historical rerun finished", `p0.api.getTask(${JSON.stringify(taskId)}).then(task => task.runs.some(run => run.rerun_of_run_id === ${JSON.stringify(originalRun)} && run.state === "succeeded"))`);

  await click("#new-schedule");
  await wait("weekly schedule form", `${q("#schedules-dialog")}.open`);
  await fill("#schedule-form [name=instruction]", "Summarize the weekly release notes.");
  await click("#schedule-create");
  await wait("weekly schedule in sidebar", `${q("#task-list")}?.textContent.includes("Summarize the weekly release notes.")`);

  process.stdout.write(JSON.stringify({ taskId, reopened: true, foreignHidden, reran: true }));
});
