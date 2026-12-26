import assert from "node:assert/strict";
import { pathToFileURL } from "node:url";
import { setImmediate as tick } from "node:timers/promises";
import { createSchedules } from "../../frontend/js/ui/schedules.js";
import { createTaskProposal } from "../../frontend/js/ui/task-proposal.js";
import { createTasks } from "../../frontend/js/ui/tasks.js";

const pdf = { kind: "upload", media_type: "application/pdf", access: "owner" };
const report = { kind: "artifact", media_type: "text/markdown", access: "owner" };
const files = Object.entries({
  pdf, member: { ...pdf, access: "member" }, tenant: { ...pdf, access: "tenant" },
  report: { ...report, state: "ready" }, staged: { ...report, state: "staged" },
  shared: { ...report, access: "member" }, denied: { ...pdf, available: false },
  unknown: { ...pdf, access: "unknown" }, noAccess: { ...report, access: undefined },
  wrongKind: { ...report, kind: "upload" }, other: { ...pdf, media_type: "text/plain" },
  incomplete: { kind: "upload" }, compact: {},
}).map(([id, fields]) => ({ id, name: id, ...fields }));
const allowed = ["pdf", "member", "tenant", "report"];

export const taskAttachmentTests = [];

function test(name, run) {
  taskAttachmentTests.push({ name, async fn() {
    const globals = ["document", "window", "Option", "FormData"];
    const saved = globals.map((key) => [key, Object.getOwnPropertyDescriptor(globalThis, key)]);
    try {
      await run(setup());
    } finally {
      for (const [key, descriptor] of saved) {
        if (descriptor) Object.defineProperty(globalThis, key, descriptor);
        else delete globalThis[key];
      }
    }
  } });
}

function setup() {
  const nodes = new Map();
  const element = () => ({
    children: [], dataset: {}, options: [], value: "",
    add(option) { this.options.push(option); },
    append(...items) { this.children.push(...items); },
    replaceChildren(...items) { this.children = items; },
    addEventListener(name, fn) { this[name] = fn; },
    showModal() { this.open = true; },
    close() { this.open = false; },
    focus() {}, reset() {}, querySelectorAll() { return []; },
  });
  function id(key) {
    if (!nodes.has(key)) nodes.set(key, element());
    return nodes.get(key);
  }
  for (const key of ["schedule-form", "task-proposal-form", "task-detail-form"]) {
    id(key).elements = Object.fromEntries(["title", "instruction", "timezone", "mode", "weekday", "local_time"]
      .map((name) => [name, element()]));
  }
  globalThis.document = { getElementById: id, createElement: element, addEventListener() {} };
  globalThis.window = { addEventListener() {} };
  globalThis.Option = class {};
  return id;
}

const inputs = (node) => node.children.map((label) => label.children[0]);
const values = (node) => inputs(node).map((input) => input.value);

test("创建计划只提供授权 PDF 和本人已发布的报告", async (id) => {
  const api = { listSchedules: async () => [], listFiles: async () => files };
  const schedules = createSchedules({ api, onChange() {} });
  schedules.sync({ identity: "user", ready: true, conversationId: "chat" });
  id("new-schedule").click();
  await tick();
  assert.deepEqual(values(id("schedule-file-options")), allowed);
});

test("仅来源 Run 的授权草稿接受精简候选，不扩大到工作区", async (id) => {
  const draft = {
    status: "pending", source_run_id: "run", parameters: { title: "t", instruction: "i", mode: "once", attachment_ids: [] },
    available_attachments: [files.at(-1), files.find((f) => f.id === "staged")],
  };
  let reads = 0;
  const api = { getProposal: async () => draft, listFiles: async () => { reads++; return files; } };
  const proposal = createTaskProposal({ api, onUpdate() {} });
  await proposal.open("a");
  assert.deepEqual(values(id("task-proposal-files")), ["compact"]);
  assert.equal(reads, 0);
  draft.source_run_id = null;
  delete draft.available_attachments;
  await proposal.open("b");
  assert.deepEqual(values(id("task-proposal-files")), allowed);
  assert.equal(reads, 1);
});

test("旧附件可移除，缺附件不阻止运行或自动停用计划", async (id) => {
  const task = {
    id: "task", title: "t", instruction: "i", runs: [], attachment_ids: ["missing", "other", "report"],
    schedule: { id: "plan", enabled: true, weekday: 1, local_time: "10:00", timezone: "UTC" },
  };
  const calls = [];
  const api = {
    listTasks: async () => [task], listProposals: async () => [], getTask: async () => task,
    listFiles: async () => files,
    editTask: async (key, body) => { calls.push([key, body]); return { ...task, ...body }; },
    disableSchedule: async (key) => { calls.push(key); return { ...task.schedule, enabled: false }; },
    runTask: async (key) => { calls.push(key); return {}; },
  };
  const tasks = createTasks({ api, getSchedule() {}, onTaskEdited() {}, onRun() {} });
  tasks.sync({ ready: true, identity: "user" });
  await tick();
  id("task-list").children[0].click();
  await tick();
  assert.deepEqual(calls, []);
  id("task-detail-run").click();
  await tick();
  assert.deepEqual(calls.splice(0), ["task"]);
  id("task-list").children[0].click();
  await tick();
  const list = id("task-detail-files");
  assert.deepEqual(values(list), ["missing", "other", "report", "pdf", "member", "tenant"]);
  for (const label of list.children.slice(0, 2)) {
    const [input, text] = label.children;
    assert.match(text.textContent, /不可用/);
    assert.ok(input.checked && !input.disabled);
    input.checked = false;
  }
  assert.deepEqual(inputs(list).filter((input) => input.checked).map((input) => input.value), ["report"]);
  assert.deepEqual(calls, []);
  globalThis.FormData = class {
    getAll(name) { return inputs(list).filter((input) => input.checked && input.name === name).map((input) => input.value); }
  };
  id("task-detail-form").submit({ preventDefault() {} });
  await tick();
  assert.deepEqual(calls.shift(), ["task", { attachment_ids: ["report"] }]);
  assert.deepEqual(values(list), ["report", "pdf", "member", "tenant"]);
  id("task-schedule-disable").click();
  await tick();
  assert.deepEqual(calls, ["plan"]);
});

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const { test: nodeTest } = await import("node:test");
  for (const { name, fn } of taskAttachmentTests) nodeTest(name, fn);
}
