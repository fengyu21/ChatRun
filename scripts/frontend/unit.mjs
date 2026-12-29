/**
 * Frontend unit tests, including task attachments with an isolated DOM stub.
 *
 *   node scripts/frontend/unit.mjs
 *
 * Node detects the ES module syntax in frontend/js/*.js, so no build step,
 * package.json or dependency is needed.
 */

import assert from "node:assert/strict";
import { taskAttachmentTests } from "./task-attachments.test.mjs";

import { ApiError, createApi } from "../../frontend/js/api.js?v=19";
import { identityScope, resolveConfig, storageKeys } from "../../frontend/js/config.js";
import { createSession } from "../../frontend/js/session.js";
import { createStorage } from "../../frontend/js/storage.js";
import { createStore } from "../../frontend/js/store.js";
import { createSseParser, parseFrame, parseSsePayload } from "../../frontend/js/sse.js";
import { createConversationStream } from "../../frontend/js/stream.js";
import {
  applyEvent,
  buildTurns,
  createRunRecord,
  dropAnsweredDrafts,
  eventSummary,
  isTerminal,
  phaseLabel,
  reconcileRunRecord,
  replyText,
  sanitizePending,
  sanitizeRuns,
  upsertRun,
} from "../../frontend/js/runs.js";

let failures = 0;
const tests = [];

function test(name, fn) {
  tests.push({ name, fn });
}

function chatSyncFixture(api, runs = [], storage = {}) {
  const store = createStore({
    identity: "r02-fixture", conversationId: "conv_sync",
    conversation: { id: "conv_sync" }, ready: true,
    runs, messages: [], pending: [], events: [], history: [], stream: { paused: false },
  });
  const session = createSession({
    api, store, config: resolveConfig({ P0_CONFIG: { stream: { autoReconnect: false } } }),
    storage: {
      saveConversationState() {}, saveHistory() {}, saveMessageSubmission: () => true,
      removeMessageSubmission() {}, loadConversationState() {}, loadMessageSubmissions: () => [],
      ...storage,
    },
  });
  return { store, session };
}

const syncUser = { id: "msg_user", run_id: "run_sync", role: "user", content: "Question" };
const syncAnswer = { id: "msg_reply", run_id: "run_sync", role: "assistant", published: true, content: "Answer" };
const syncRunning = { id: "run_sync", conversation_id: "conv_sync", state: "running" };

const streamStatus = (active, finished = null, messageId = null) => ({
  active_runs: active, stream_run_id: active[0]?.id ?? null,
  cancellable_run_ids: active.filter((run) => !run.cancel_requested_at).map((run) => run.id),
  latest_finished_run_id: finished?.id ?? null, latest_message_id: messageId,
});

const streamSnapshot = (status, generation = 1, seq = 0, text = "") => ({
  v: 3, type: "conversation.snapshot", data: { ...status, degraded: false, baseline: status.stream_run_id
    ? { run_id: status.stream_run_id, generation, pg_seq: seq, stream_id: "0-0", text, active_step: null, context_stats: null } : null },
});

function controlledConversationFeeds() {
  const connections = [];
  const fetch = async (id, { signal, degradedRun }) => ({
    body: new ReadableStream({ start(controller) {
      connections.push({ id, signal, degradedRun, close: () => controller.close(), send(...events) {
        const frames = events.map((event) =>
          `event: ${event.type}\ndata: ${JSON.stringify({ v: 3, conversation_id: id, ...event })}\n\n`);
        controller.enqueue(new TextEncoder().encode(frames.join("")));
      } });
    } }),
  });
  return { connections, fetch };
}

async function eventually(condition) {
  for (let i = 0; i < 100 && !condition(); i++) await new Promise((resolve) => setTimeout(resolve, 2));
  assert.ok(condition());
}

test("R2.1 published anchors replace drafts and project only ordered text parts", () => {
  const run = { ...createRunRecord({ id: syncRunning.id }), draft: "Step one. Live." };
  const internal = [
    { ...syncAnswer, published: false },
    { ...syncAnswer, id: "tool", role: "tool" },
    { ...syncAnswer, id: "runtime", role: "runtime" },
  ];
  assert.equal(dropAnsweredDrafts([run], internal)[0].draft, run.draft);
  assert.deepEqual(buildTurns({ messages: internal }), []);
  const reply = { ...syncAnswer, parts: [
    { type: "text", message_id: "first", content: "Step one. " },
    { type: "tool", message_id: "tool", step_id: "step", name: "web_search" },
    { type: "text", message_id: syncAnswer.id, content: "Done." },
  ] };
  const messages = [syncUser, reply, ...internal];
  assert.equal(replyText(buildTurns({ messages })[0].assistantMessage), "Step one. Done.");
  assert.equal(dropAnsweredDrafts([run], messages)[0].draft, "");
  assert.equal(replyText({ ...reply, parts: [] }), "");
  const ended = reconcileRunRecord(run, { state: "cancelled" });
  assert.equal(upsertRun([run], ended)[0].draft, "");
});

test("R2.1 message pages follow the public cursor and reject incompatible servers", async () => {
  const previous = globalThis.fetch;
  const calls = [];
  globalThis.fetch = async (url) => {
    const parsed = new URL(url);
    if (!parsed.pathname.endsWith("/messages")) return Response.json({ chat_protocol: 2 });
    calls.push(parsed.searchParams.get("after"));
    return Response.json(calls.length === 1
      ? { messages: [syncUser], next_after: syncUser.id }
      : { messages: [syncAnswer], next_after: null });
  };
  try {
    const api = createApi({ baseUrl: "http://localhost:8000" });
    assert.deepEqual(await api.listMessages("room"), [syncUser, syncAnswer]);
    assert.deepEqual(calls, [null, syncUser.id]);
    await assert.rejects(api.getConversation("room"), { code: "stream_version_unsupported" });
  } finally {
    globalThis.fetch = previous;
  }
});

test("R0.4a replaces the prefix, deduplicates sparse PG cursors and hands off on one connection", async () => {
  const feeds = controlledConversationFeeds();
  const next = { ...syncRunning, id: "run_next" };
  const final = { ...syncRunning, state: "succeeded" };
  const second = { id: "msg_second", run_id: next.id, role: "user", content: "Follow-up" };
  const error = { code: "model_timeout", message: "No second answer" };
  let messages = [syncUser];
  const active = streamStatus([syncRunning]);
  const { store, session } = chatSyncFixture({
    conversationStatus: async () => active,
    listMessages: async () => messages,
    getRun: async (id) => id === next.id ? { ...next, state: "failed", error } : final,
    listConversations: async () => [],
    fetchConversationStream: feeds.fetch,
  }, [{ ...createRunRecord({ id: syncRunning.id }), cursor: 200, draft: "stale local draft" }]);
  try {
    await session.syncConversation();
    const [feed] = feeds.connections;
    const delta = { run_id: syncRunning.id, type: "message.delta", generation: 2, stream_id: "1-0",
      step_id: "live", data: { text: "suffix" } };
    const initial = streamSnapshot(active, 2, 8, "prefix ");
    initial.data.baseline.active_step = { kind: "model", stepId: "live" };
    feed.send(initial, delta, delta);
    await eventually(() => store.getState().runs[0]?.draft === "prefix suffix");

    messages = [syncUser, syncAnswer, second];
    feed.send({ run_id: syncRunning.id, type: "run.finished", generation: 2, pg_seq: 14,
      data: { state: "succeeded", message_id: syncAnswer.id } },
    streamSnapshot(streamStatus([next], final, syncAnswer.id), 1, 1),
    { ...delta, stream_id: "999-0" });
    await eventually(() => store.getState().activeRunId === next.id && store.getState().messages.length === 3);
    assert.equal(store.getState().turns.find((turn) => turn.runId === final.id).assistantMessage.id, syncAnswer.id);
    assert.equal(store.getState().runs.find((run) => run.id === final.id).draft, "");
    assert.equal(feeds.connections.length, 1);

    feed.send({ run_id: next.id, type: "run.finished", generation: 1, pg_seq: 5, data: { state: "failed", error } },
      streamSnapshot(streamStatus([], next)), { type: "conversation.idle" });
    await eventually(() => store.getState().stream.status === "closed");
    assert.equal(store.getState().activeRunId, null);
    assert.deepEqual(store.getState().turns.find((turn) => turn.runId === next.id).run.error, error);
    assert.equal(feeds.connections.length, 1);
  } finally {
    session.clearIdentity();
  }
});

test("R0.4e uses independent Stream IDs and per-Step PG control clocks", async () => {
  const feeds = controlledConversationFeeds();
  const active = streamStatus([syncRunning]);
  const { store, session } = chatSyncFixture({
    conversationStatus: async () => active,
    listMessages: async () => [syncUser],
    fetchConversationStream: feeds.fetch,
  }, []);
  try {
    await session.syncConversation();
    const [feed] = feeds.connections;
    const snapshot = streamSnapshot(active, 7, 0, "");
    snapshot.v = 3;
    Object.assign(snapshot.data.baseline, { stream_id: "8-0", pg_seq: 50 });
    const frame = (type, fields, data) => ({
      v: 3, type, run_id: syncRunning.id, generation: 7, ...fields, data,
    });
    feed.send(snapshot,
      frame("step.started", { stream_id: "9-0", pg_seq: 62, step_id: "S2" }, { kind: "model" }),
      frame("step.finished", { stream_id: "10-0", pg_seq: 61, step_id: "S1" }, { state: "succeeded" }),
      frame("message.delta", { stream_id: "11-0", step_id: "S1" }, { text: "old step" }),
      frame("message.delta", { stream_id: "12-0", step_id: "S2" }, { text: "Visible " }),
      frame("message.delta", { stream_id: "12-0", step_id: "S2" }, { text: "duplicate" }),
      frame("message.delta", { stream_id: "13-0", step_id: "S2" }, { text: "draft" }));
    await eventually(() => store.getState().runs[0]?.draft === "Visible draft");
    assert.equal(store.getState().runs[0].activeStep.stepId, "S2");
    const ended = { ...syncRunning, state: "failed" };
    feed.send(frame("run.finished", { pg_seq: 64 }, { state: "failed", message_id: null }),
      frame("message.delta", { stream_id: "14-0", step_id: "S2" }, { text: "late" }),
      { ...streamSnapshot(streamStatus([], ended)), v: 3 }, { type: "conversation.idle", v: 3 });
    await eventually(() => store.getState().runs[0]?.state === "failed");
    assert.equal(store.getState().runs[0].draft, "");
    assert.equal(store.getState().runs[0].partial, "");
  } finally {
    session.clearIdentity();
  }
});

test("R0.4e unsupported display version stops automatic reconnect", async () => {
  const statuses = [];
  let retries = 0;
  const stream = createConversationStream({
    api: { fetchConversationStream: async () => { throw new ApiError("Refresh", {
      status: 404, code: "stream_version_unsupported",
    }); } },
    onStatus: (info) => statuses.push(info),
    setTimer: () => { retries++; return retries; },
  });
  try {
    stream.start({ conversationId: "conv" });
    await eventually(() => statuses.at(-1)?.upgradeRequired);
    assert.equal(statuses.at(-1).status, "closed");
    assert.equal(retries, 0);
  } finally {
    stream.stop();
  }
});

test("R0.4a verifies a later submission before accepting an older idle frame", async () => {
  const feeds = controlledConversationFeeds();
  const next = { ...syncRunning, id: "run_later", state: "queued" };
  const ended = { ...syncRunning, state: "succeeded" };
  const pending = { id: "msg_later", run_id: next.id, role: "user", content: "Later submission" };
  let status = streamStatus([syncRunning]);
  let messages = [syncUser];
  let statusReads = 0;
  const { store, session } = chatSyncFixture({
    conversationStatus: async () => { statusReads++; return status; },
    listMessages: async () => messages,
    getRun: async () => ended,
    submitMessage: async () => {
      messages = [syncUser, syncAnswer, pending];
      status = streamStatus([next], ended, syncAnswer.id);
      return { message_id: pending.id };
    },
    fetchConversationStream: feeds.fetch,
  }, []);
  try {
    await session.syncConversation();
    const [feed] = feeds.connections;
    feed.send(streamSnapshot(status));
    assert.equal(session.sendMessage(pending.content), true);
    await eventually(() => store.getState().messages.some((message) => message.id === pending.id));
    assert.equal(feeds.connections.length, 1);
    feed.send(streamSnapshot(streamStatus([], ended, syncAnswer.id)), { type: "conversation.idle" });
    await eventually(() => feeds.connections.length === 2);
    assert.ok(statusReads >= 3);
    assert.equal(feeds.connections[1].id, feed.id);
    feeds.connections[1].send(streamSnapshot(status, 0, 1));
    await eventually(() => store.getState().activeRunId === next.id);
  } finally {
    session.clearIdentity();
  }
});

test("R0.4a reconnect requests a fresh snapshot and cancels prior readers on navigation", async () => {
  const feeds = controlledConversationFeeds();
  const delivered = [];
  const timers = new Map();
  let timerId = 0;
  const reader = createConversationStream({ api: { fetchConversationStream: feeds.fetch },
    onEvent: (event) => delivered.push(event),
    setTimer: (callback) => { timers.set(++timerId, callback); return timerId; },
    clearTimer: (id) => timers.delete(id),
  });
  try {
    reader.start({ conversationId: "first" });
    feeds.connections[0].send(streamSnapshot(streamStatus([syncRunning]), 1, 4, "prefix"));
    feeds.connections[0].close();
    await eventually(() => timers.size === 1);
    const [id, reconnect] = timers.entries().next().value;
    timers.delete(id);
    reconnect();
    const second = feeds.connections[1];
    assert.equal(second.id, "first");
    second.send(streamSnapshot(streamStatus([syncRunning]), 2, 7, "prefix suffix"));
    await eventually(() => delivered.length === 2);
    second.send({ type: "message.delta", run_id: syncRunning.id, generation: 2, stream_id: "90-0",
      data: { text: "late" } });
    reader.start({ conversationId: "other" });
    assert.equal(second.signal.aborted, true);
    const other = feeds.connections[2];
    other.send(streamSnapshot(streamStatus([])), { type: "conversation.idle" });
    await eventually(() => reader.status === "closed");
    assert.deepEqual(delivered.map((event) => event.conversation_id), ["first", "first", "other", "other"]);
    assert.equal(timers.size, 0);
  } finally {
    reader.stop();
  }
});

test("R0.4a opening an already-finished task Run reads the formal result without opening a feed", async () => {
  const finished = { ...syncRunning, state: "succeeded", trigger: "task", task_id: "task_fixture" };
  const feeds = controlledConversationFeeds();
  const { store, session } = chatSyncFixture({
    getRun: async () => finished,
    conversationStatus: async () => streamStatus([], finished, syncAnswer.id),
    listMessages: async () => [syncAnswer],
    fetchConversationStream: feeds.fetch,
  }, []);
  try {
    await session.adoptRun(finished.id);
    assert.equal(store.getState().messages[0].id, syncAnswer.id);
    assert.equal(store.getState().runs[0].state, "succeeded");
    assert.equal(feeds.connections.length, 0);
  } finally {
    session.clearIdentity();
  }
});

test("R0.4d degraded takeover replaces the old draft with the completed PG prefix", async () => {
  const feeds = controlledConversationFeeds();
  const active = streamStatus([syncRunning]);
  const { store, session } = chatSyncFixture({
    conversationStatus: async () => active,
    listMessages: async () => [syncUser],
    fetchConversationStream: feeds.fetch,
  }, []);
  try {
    await session.syncConversation();
    const [feed] = feeds.connections;
    feed.send(streamSnapshot(active, 1, 4, "Completed. Visible tail."));
    await eventually(() => store.getState().runs[0].draft === "Completed. Visible tail.");
    const degraded = (generation, seq, text) => {
      const frame = streamSnapshot(active, generation, seq, text);
      frame.data.degraded = true;
      frame.data.status_only = true;
      frame.data.baseline.retain_prefix = true;
      return frame;
    };
    feed.send(degraded(1, 5, ""));
    await eventually(() => store.getState().stream.degraded);
    assert.equal(store.getState().runs[0].draft, "Completed. Visible tail.");
    feed.send(degraded(2, 6, "Completed. "));
    await eventually(() => store.getState().runs[0].cursor === 6);
    assert.equal(store.getState().runs[0].draft, "Completed. ");
    feed.send(degraded(2, 7, ""));
    await eventually(() => store.getState().runs[0].cursor === 7);
    assert.equal(store.getState().runs[0].draft, "Completed. ");
    assert.equal(store.getState().stream.degraded, true);
  } finally {
    session.clearIdentity();
  }
});

test("R0.4d transient outages and PG-only reconnects are scoped to the affected Run", async () => {
  const feeds = controlledConversationFeeds();
  const delivered = [];
  const timers = [];
  const stream = createConversationStream({ api: { fetchConversationStream: feeds.fetch },
    onEvent: (event) => delivered.push(event.type),
    setTimer: (callback) => timers.push(callback) - 1,
    clearTimer: (id) => { timers[id] = null; },
  });
  try {
    stream.start({ conversationId: "room" });
    const [first] = feeds.connections;
    first.send(streamSnapshot(streamStatus([syncRunning]), 1, 5, "Visible draft"),
      { type: "stream.degraded", data: { run_id: syncRunning.id } },
      { type: "stream.unavailable", data: {} }, { type: "stream.available", data: {} });
    await eventually(() => delivered.includes("stream.available"));
    assert.deepEqual(delivered, ["conversation.snapshot", "stream.degraded", "stream.unavailable", "stream.available"]);
    first.close();
    await eventually(() => timers[0]);
    timers[0]();
    const second = feeds.connections[1];
    assert.equal(second.degradedRun, syncRunning.id);
    const next = { ...syncRunning, id: "other-run" };
    second.send(streamSnapshot(streamStatus([next]), 1, 10, "Successor"));
    await eventually(() => delivered.length === 5);
    second.close();
    await eventually(() => timers[1]);
    timers[1]();
    assert.equal(feeds.connections[2].degradedRun, undefined);
  } finally {
    stream.stop();
  }
});

test("R0.4a a recovered receipt opens the conversation after an earlier idle status", async () => {
  const feeds = controlledConversationFeeds();
  const store = createStore({ identity: "restored-v2" });
  const item = { key: "lost-receipt", message: syncUser.content };
  let accepted = false;
  const api = {
    getConversation: async (id) => ({ id, chat_protocol: 3, conversation_stream: true }),
    listConversations: async () => [{ id: syncRunning.conversation_id }],
    listMessages: async () => accepted ? [syncUser] : [],
    conversationStatus: async () => streamStatus(accepted ? [syncRunning] : []),
    resolveMessages: async () => {
      accepted = true;
      return [{ key: item.key, state: "submitted", message_id: syncUser.id }];
    },
    fetchConversationStream: feeds.fetch,
  };
  const storage = {
    loadConversationState: () => ({ conversationId: syncRunning.conversation_id }),
    loadHistory: () => [], loadMessageSubmissions: () => [item],
    saveHistory() {}, saveConversationState() {}, removeMessageSubmission() {},
  };
  const session = createSession({ api, storage, config: resolveConfig({}), store });
  try {
    await session.init();
    await eventually(() => feeds.connections.length === 1);
    feeds.connections[0].send(streamSnapshot(streamStatus([syncRunning])));
    await eventually(() => store.getState().activeRunId === syncRunning.id);
    assert.equal(store.getState().pending.length, 0);
    assert.equal(store.getState().messages[0].id, syncUser.id);
  } finally {
    session.clearIdentity();
  }
});

for (const outcome of ["succeeded", "failed"]) {
  test(`R0.2 sync reconciles a fast ${outcome} result without waiting for SSE`, async () => {
    let ended = false;
    const error = outcome === "failed" ? { code: "model_timeout", message: "No reply" } : null;
    const finished = { ...syncRunning, state: outcome, error };
    const reads = [];
    const { store, session } = chatSyncFixture({
      listMessages: async () => ended && !error ? [syncUser, syncAnswer] : [syncUser],
      conversationStatus: async () => {
        ended = true;
        return { active_runs: [], stream_run_id: null, latest_finished_run_id: finished.id,
          latest_message_id: error ? null : syncAnswer.id };
      },
      getRun: async (id) => { reads.push(id); return finished; },
    });
    try {
      await session.syncConversation();
      assert.deepEqual(reads, [finished.id]);
      const [turn] = store.getState().turns;
      assert.equal(turn.run?.state, outcome);
      assert.deepEqual(turn.run?.error, error);
      assert.equal(turn.assistantMessage?.id, error ? undefined : syncAnswer.id);
      assert.equal(store.getState().activeRunId, null);
    } finally {
      session.clearIdentity();
    }
  });
}

test("R0.2 sync settles a cached active Run even when another Run finished last", async () => {
  const later = { ...syncRunning, id: "run_later", state: "cancelled" };
  const ended = { ...syncRunning, state: "succeeded" };
  const statusStarted = Promise.withResolvers();
  const nextStatus = Promise.withResolvers();
  const messagesStarted = Promise.withResolvers();
  const nextMessages = Promise.withResolvers();
  const streamOpened = Promise.withResolvers();
  let holdStatus = false;
  const reads = [];
  const { store, session } = chatSyncFixture({
    listMessages: async () => {
      if (!holdStatus) return [syncUser];
      messagesStarted.resolve();
      return nextMessages.promise;
    },
    conversationStatus: async () => {
      if (holdStatus) {
        statusStarted.resolve();
        return nextStatus.promise;
      }
      return { active_runs: [syncRunning], stream_run_id: syncRunning.id };
    },
    getRun: async (id) => { reads.push(id); return id === later.id ? later : ended; },
    fetchConversationStream: async (_id, { signal }) => ({
      body: new ReadableStream({ start(controller) {
        signal.addEventListener("abort", () => controller.close(), { once: true });
        streamOpened.resolve(signal);
      } }),
    }),
  });
  try {
    await session.syncConversation();
    const signal = await streamOpened.promise;
    holdStatus = true;
    const syncing = session.syncConversation();
    await statusStarted.promise;
    nextStatus.resolve({ active_runs: [], stream_run_id: null,
      latest_finished_run_id: later.id, latest_message_id: null });
    await messagesStarted.promise;
    assert.equal(signal.aborted, false);
    nextMessages.resolve([syncUser, syncAnswer]);
    await syncing;
    assert.deepEqual(new Set(reads), new Set([ended.id, later.id]));
    assert.equal(store.getState().runs.find((run) => run.id === ended.id).state, "succeeded");
    assert.equal(store.getState().turns[0].assistantMessage?.id, syncAnswer.id);
    assert.equal(store.getState().activeRunId, null);
  } finally {
    nextMessages.resolve([]);
    session.clearIdentity();
  }
});

test("R0.5 EOF reconnects by conversation and reconciles a completed Run before handoff", async () => {
  const next = { ...syncRunning, id: "run_next", state: "queued" };
  const feeds = controlledConversationFeeds();
  let finished = false;
  const { store, session } = chatSyncFixture({
    listMessages: async () => finished ? [syncUser, syncAnswer] : [syncUser],
    conversationStatus: async () => streamStatus([syncRunning]),
    getRun: async () => ({ ...syncRunning, state: "succeeded" }),
    fetchConversationStream: feeds.fetch,
  }, [{ ...createRunRecord({ id: syncRunning.id, state: "running" }), cursor: 8 }]);
  try {
    await session.syncConversation();
    finished = true;
    feeds.connections[0].close();
    await eventually(() => store.getState().stream.status === "ended");
    session.resumeStream();
    await eventually(() => feeds.connections.length === 2);
    feeds.connections[1].send(streamSnapshot(streamStatus([next], syncRunning, syncAnswer.id)));
    await eventually(() => store.getState().messages.at(-1)?.id === syncAnswer.id &&
      store.getState().runs.find((run) => run.id === syncRunning.id)?.state === "succeeded");
    assert.deepEqual(feeds.connections.map((e) => e.id), ["conv_sync", "conv_sync"]);
    assert.equal(store.getState().activeRunId, next.id);
    assert.equal(store.getState().runs.find((run) => run.id === syncRunning.id).state, "succeeded");
  } finally {
    session.clearIdentity();
  }
});

test("R0.2 SSE terminal handoff supersedes a status request holding the old active Run", async () => {
  const opened = Promise.withResolvers();
  const staleStatus = Promise.withResolvers();
  const finalized = Promise.withResolvers();
  const active = { active_runs: [syncRunning], stream_run_id: syncRunning.id };
  let calls = 0;
  let finished = false;
  let connections = 0;
  const { store, session } = chatSyncFixture({
    listMessages: async () => finished ? [syncUser, syncAnswer] : [syncUser],
    conversationStatus: async () => {
      calls += 1;
      if (calls === 2) return staleStatus.promise;
      return finished ? { active_runs: [], stream_run_id: null, latest_finished_run_id: syncRunning.id,
        latest_message_id: syncAnswer.id } : active;
    },
    fetchConversationStream: async (_id, { signal }) => ({
      body: new ReadableStream({ start(controller) {
        connections += 1;
        signal.addEventListener("abort", () => controller.close(), { once: true });
        opened.resolve(controller);
      } }),
    }),
  });
  const unsubscribe = store.subscribe((view) => {
    if (view.turns[0]?.assistantMessage?.id === syncAnswer.id) finalized.resolve();
  });
  try {
    await session.syncConversation();
    const controller = await opened.promise;
    const syncing = session.syncConversation();
    finished = true;
    const frames = [
      streamSnapshot(active),
      { v: 3, run_id: syncRunning.id, pg_seq: 1, type: "run.finished", data: { state: "succeeded", message_id: syncAnswer.id } },
      streamSnapshot(streamStatus([], syncRunning, syncAnswer.id)),
    ];
    controller.enqueue(new TextEncoder().encode(frames.map((frame) =>
      "data: " + JSON.stringify({ ...frame, conversation_id: "conv_sync" }) + "\n\n").join("")));
    await finalized.promise;
    staleStatus.resolve(active);
    await syncing;
    assert.equal(store.getState().activeRunId, null);
    assert.equal(store.getState().turns[0].run.state, "succeeded");
    assert.equal(store.getState().turns[0].assistantMessage.id, syncAnswer.id);
    assert.equal(connections, 1);
  } finally {
    unsubscribe();
    session.clearIdentity();
  }
});

test("R0.2 a late cancellation acknowledgement preserves the reconciled terminal Run", async () => {
  const acknowledgement = Promise.withResolvers();
  const finished = { ...syncRunning, state: "cancelled", cancel_requested_at: "2026-01-01T00:00:00Z" };
  const { store, session } = chatSyncFixture({
    listMessages: async () => [syncUser],
    conversationStatus: async () => ({ active_runs: [], stream_run_id: null,
      latest_finished_run_id: finished.id, latest_message_id: null }),
    getRun: async () => finished,
    cancelRun: async () => acknowledgement.promise,
  }, [createRunRecord({ id: syncRunning.id, state: "running" })]);
  try {
    const cancelling = session.cancelRun(syncRunning.id);
    await session.syncConversation();
    acknowledgement.resolve({ ...finished, state: "running" });
    await cancelling;
    assert.equal(store.getState().turns[0].run.state, "cancelled");
    assert.equal(store.getState().activeRunId, null);
  } finally {
    acknowledgement.resolve(finished);
    session.clearIdentity();
  }
});

function navigationFixture(storage) {
  const details = Promise.withResolvers();
  const receipt = Promise.withResolvers();
  const posts = [], feeds = [];
  const fixture = chatSyncFixture({
    getConversation: (id) => id === "B" ? details.promise : Promise.resolve({ id }),
    submitMessage: (body) => { posts.push(body); return receipt.promise; },
    listMessages: async () => [],
    conversationStatus: async () => streamStatus([]),
    fetchConversationStream: async (id) => {
      feeds.push(id);
      throw new ApiError("offline", { status: 404 });
    },
  }, [], storage);
  return { ...fixture, details, receipt, posts, feeds };
}

test("switching active conversations keeps A until B loads and isolates late SSE frames", async () => {
  const feeds = controlledConversationFeeds();
  const details = Promise.withResolvers();
  const b = { ...syncRunning, conversation_id: "B", id: "run_b" };
  const { session, store } = chatSyncFixture({
    listMessages: async () => [],
    getConversation: () => details.promise,
    conversationStatus: async id => streamStatus([id === "B" ? b : syncRunning]),
    fetchConversationStream: feeds.fetch,
  });
  try {
    await session.syncConversation();
    await eventually(() => feeds.connections.length === 1);
    const first = feeds.connections[0];
    const opening = session.openConversation("B");
    first.send(streamSnapshot(streamStatus([syncRunning]), 1, 1, "A draft"));
    await eventually(() => store.getState().runs[0]?.draft === "A draft");
    assert.equal(first.signal.aborted, false);
    details.resolve({ id: "B" });
    assert.equal(await opening, true);
    await eventually(() => feeds.connections.length === 2);
    assert.equal(first.signal.aborted, true);
    assert.equal(feeds.connections[1].id, "B");
    first.send(streamSnapshot(streamStatus([syncRunning]), 1, 2, "late A"));
    feeds.connections[1].send(streamSnapshot(streamStatus([b]), 1, 1, "B draft"));
    await eventually(() => store.getState().runs[0]?.draft === "B draft");
    assert.deepEqual(store.getState().runs.map(run => run.id), [b.id]);
  } finally { session.clearIdentity(); }
});

test("navigation blocks sends and ignores the previous page's late receipt", async () => {
  const { session, store, details, receipt, posts, feeds } = navigationFixture();
  try {
    assert.equal(session.sendMessage("original", ["f1"]), true);
    const opening = session.openConversation("B");
    assert.equal(session.sendMessage("wrong destination"), false);
    assert.equal(store.getState().conversationId, "conv_sync");
    details.resolve({ id: "B" });
    assert.equal(await opening, true);
    receipt.resolve({ message_id: "m1" });
    await new Promise(setImmediate);
    assert.deepEqual(posts.map(p => p.conversationId), ["conv_sync"]);
    assert.deepEqual(feeds, []);
    assert.equal(store.getState().conversationId, "B");
    assert.deepEqual(store.getState().pending, []);
  } finally { session.clearIdentity(); }
});

test("failed navigation still lets the original receipt finish and start its own stream", async () => {
  const { session, store, details, receipt, feeds } = navigationFixture();
  try {
    session.sendMessage("A");
    const opening = session.openConversation("B");
    details.reject(new ApiError("missing", { status: 404 }));
    assert.equal(await opening, false);
    receipt.resolve({ message_id: "m1" });
    await new Promise(setImmediate);
    assert.equal(store.getState().navigating, null);
    assert.deepEqual(store.getState().pending, []);
    assert.deepEqual(feeds, ["conv_sync"]);
  } finally { session.clearIdentity(); }
});

test("retry during navigation is blocked and keeps the original key after a failure", async () => {
  const { session, store, details, receipt, posts } = navigationFixture();
  try {
    session.sendMessage("A");
    receipt.reject(new ApiError("lost", { status: 503 }));
    await new Promise(setImmediate);
    const key = store.getState().pending[0].key;
    const opening = session.openConversation("B");
    session.retryPending(key);
    assert.equal(posts.length, 1);
    details.reject(new ApiError("missing", { status: 404 }));
    await opening;
    session.retryPending(key);
    assert.deepEqual(posts.map(p => p.idempotencyKey), [key, key]);
  } finally { session.clearIdentity(); }
});

for (const target of ["C", "conv_sync", null]) {
  test("late B cannot replace the latest destination " + target, async () => {
    const { session, store, details } = navigationFixture();
    try {
      const opening = session.openConversation("B");
      if (target) await session.openConversation(target);
      else session.clearIdentity();
      details.resolve({ id: "B" });
      assert.equal(await opening, false);
      assert.equal(store.getState().conversationId, target);
      assert.equal(store.getState().navigating, null);
    } finally { session.clearIdentity(); }
  });
}

test("unavailable local storage refuses submission before POST and composer clearing", () => {
  const { session, store, posts } = navigationFixture({ saveMessageSubmission: () => false });
  try {
    assert.equal(session.sendMessage("keep me", ["f1"]), false);
    assert.deepEqual(posts, []);
    assert.deepEqual(store.getState().pending, []);
    assert.match(store.getState().banner.text, /消息未发送/);
  } finally { session.clearIdentity(); }
});

test("step completion uses the matching start event's iteration", () => {
  const event = { type: "step.finished", step_id: "step_1", data: { state: "succeeded" } };
  assert.equal(eventSummary(event, { stepId: "step_1", iteration: 2 }), "succeeded iteration=2");
  assert.equal(eventSummary(event, { stepId: "other", iteration: 3 }), "succeeded");
  assert.equal(eventSummary(event, null), "succeeded");
});

test("the trace shows loop detection without exposing inputs or tool output", () => {
  const event = { type: "step.finished", data: { observation: {
    loop: { action: "repeat", period: 2, steps: ["step_a", "step_b"] },
  } } };
  assert.equal(eventSummary(event), "再次拦截重复调用 · 周期 2 · step_a, step_b");
});

test("cancellation keeps one copy of streamed text and separates stopping from terminal", () => {
  const runId = "run_cancel";
  let runs = [createRunRecord({ id: runId, state: "running" })];
  const apply = (type, seq, data) => {
    runs = applyEvent(runs, { type, seq, run_id: runId, data });
  };
  apply("message.delta", 1, { text: "Partial answer." });
  apply("run.cancel_requested", 2, { requested_at: "2026-12-01T01:02:03Z" });
  assert.equal(runs[0].state, "running");
  assert.equal(phaseLabel(runs[0]), "正在停止");
  apply("message.delta", 1, { text: "Partial answer." });
  apply("run.finished", 3, { state: "cancelled" });
  assert.equal(runs[0].state, "cancelled");
  assert.equal(runs[0].partial, "Partial answer.");
  assert.equal(runs[0].draft, "");
  assert.equal(sanitizeRuns(runs)[0].terminalReplayed, true);
});

const TEST_IDENTITY = identityScope({ user_id: "user-a", tenant_id: "tenant-a" });

test("lost cancel acknowledgement reloads the interrupted message from the conversation", async () => {
  let persisted = false;
  const stopped = { ...syncRunning, state: "cancelled", cancel_requested_at: "2026-12-01T01:02:03Z" };
  const partial = { ...syncAnswer, content: "First second", interrupted: true };
  const { store, session } = chatSyncFixture({
    listMessages: async () => persisted ? [syncUser, partial] : [syncUser],
    getRun: async () => persisted ? stopped : syncRunning,
    conversationStatus: async () => streamStatus([], stopped, partial.id),
    cancelRun: async () => { persisted = true; throw new ApiError("Lost response"); },
  }, [{ ...createRunRecord({ id: syncRunning.id, state: "running" }), draft: "First " }]);
  try {
    session.pauseStream();
    assert.equal((await session.cancelRun(syncRunning.id)).state, "cancelled");
    assert.equal(store.getState().turns[0].assistantMessage.content, partial.content);
    assert.equal(store.getState().runs[0].draft, "");
  } finally {
    session.clearIdentity();
  }
});

// ------------------------------------------------------------------ SSE frames

test("parseFrame reads id, event and data", () => {
  const frame = parseFrame('id: 7\nevent: run.state\ndata: {"seq":7}');
  assert.deepEqual(frame, { id: "7", event: "run.state", data: '{"seq":7}' });
});

test("parseFrame joins multiple data lines and strips one leading space", () => {
  const frame = parseFrame("data: line one\ndata:line two");
  assert.equal(frame.data, "line one\nline two");
});

test("heartbeat comments produce no frame", () => {
  const parser = createSseParser();
  assert.deepEqual(parser.push(": heartbeat\n\n"), []);
});

test("a frame split across chunk boundaries is assembled once", () => {
  const parser = createSseParser();
  const wire = ': heartbeat\n\nid: 3\nevent: message.delta\ndata: {"text":"你好"}\n\n';
  const frames = [
    ...parser.push(wire.slice(0, 14)),
    ...parser.push(wire.slice(14, 40)),
    ...parser.push(wire.slice(40)),
  ];
  assert.equal(frames.length, 1);
  assert.equal(frames[0].event, "message.delta");
  assert.deepEqual(JSON.parse(frames[0].data), { text: "你好" });
});

test("CRLF frames are parsed like LF frames", () => {
  const parser = createSseParser();
  const frames = parser.push('id: 1\r\nevent: run.created\r\ndata: {"seq":1}\r\n\r\n');
  assert.equal(frames.length, 1);
  assert.equal(frames[0].id, "1");
});

test("flush emits a trailing frame without a blank line", () => {
  const parser = createSseParser();
  assert.deepEqual(parser.push('data: {"seq":1}'), []);
  assert.equal(parser.flush().length, 1);
});

test("malformed payloads are ignored, not thrown", () => {
  assert.equal(parseSsePayload({ data: "not json" }), null);
  assert.deepEqual(parseSsePayload({ data: '{"seq":2}' }), { seq: 2 });
});

// ------------------------------------------------------------------ reduction

function event(type, seq, data = {}, extra = {}) {
  return { v: 1, run_id: "run_1", seq, ts: "2026-11-03T12:00:00Z", type, data, ...extra };
}

test("the cursor drops replayed events so deltas are not duplicated", () => {
  let runs = [createRunRecord({ id: "run_1" })];
  runs = applyEvent(runs, event("message.delta", 10, { text: "abc" }));
  runs = applyEvent(runs, event("message.delta", 10, { text: "abc" }));
  runs = applyEvent(runs, event("message.delta", 9, { text: "old" }));
  assert.equal(runs[0].draft, "abc");
  assert.equal(runs[0].cursor, 10);
});

test("phase walks queued -> running -> searching -> generating", () => {
  let runs = [createRunRecord({ id: "run_1" })];
  runs = applyEvent(runs, event("run.created", 1, { state: "queued" }));
  assert.equal(runs[0].phase, "queued");
  runs = applyEvent(runs, event("run.state", 2, { state: "running" }));
  assert.equal(runs[0].phase, "running");
  runs = applyEvent(runs, event("step.started", 3, { kind: "tool", tool: "web_search" }));
  assert.equal(runs[0].phase, "searching");
  runs = applyEvent(runs, event("step.finished", 4, { state: "succeeded", error: null }));
  assert.equal(runs[0].phase, "running");
  runs = applyEvent(runs, event("message.delta", 5, { text: "reply" }));
  assert.equal(runs[0].phase, "generating");
  runs = applyEvent(runs, event("run.finished", 6, { state: "succeeded", error: null }));
  assert.equal(runs[0].state, "succeeded");
  assert.equal(runs[0].draft, "reply");
  assert.equal(isTerminal(runs[0].state), true);
});

test("context.stats is recorded without changing the phase", () => {
  let runs = [createRunRecord({ id: "run_1" })];
  runs = applyEvent(runs, event("run.state", 1, { state: "running" }));
  runs = applyEvent(runs, event("context.stats", 2, { characters: 275, messages: 1, tool_results: 0 }));
  assert.equal(runs[0].phase, "running");
  assert.equal(runs[0].contextStats.characters, 275);
});

test("a failed Run keeps its streamed text as an interrupted partial", () => {
  let runs = [createRunRecord({ id: "run_1" })];
  runs = applyEvent(runs, event("message.delta", 1, { text: "partial" }));
  runs = applyEvent(runs, event("step.finished", 2, { state: "failed", error: { code: "model_timeout" } }));
  // A failed Step must not discard text the user has already read.
  assert.equal(runs[0].draft, "partial");
  assert.equal(runs[0].stepError.code, "model_timeout");

  runs = applyEvent(
    runs,
    event("run.finished", 3, {
      state: "failed",
      error: { category: "upstream_transient", code: "model_timeout", message: "Model timed out", source: "model", retryable: true },
    }),
  );
  assert.equal(runs[0].state, "failed");
  assert.equal(isTerminal(runs[0].state), true);
  assert.equal(runs[0].error.retryable, true);
  assert.equal(runs[0].draft, "");
  assert.equal(runs[0].partial, "partial");
});

test("a succeeded Run carries no partial, and a durable reply clears both fields", () => {
  let runs = [createRunRecord({ id: "run_1" })];
  runs = applyEvent(runs, event("message.delta", 1, { text: "hello" }));
  runs = applyEvent(runs, event("run.finished", 2, { state: "succeeded", error: null }));
  assert.equal(runs[0].partial, "");
  assert.equal(runs[0].draft, "hello");

  const cleared = dropAnsweredDrafts(runs, [{ run_id: "run_1", role: "assistant", published: true, content: "hello" }]);
  assert.equal(cleared[0].draft, "");
  assert.equal(cleared[0].partial, "");
});

test("upsertRun never moves a cursor backwards", () => {
  const runs = [createRunRecord({ id: "run_1" })];
  const advanced = upsertRun(runs, { ...runs[0], cursor: 12, draft: "text" });
  const stale = upsertRun(advanced, { ...runs[0], cursor: 3 });
  assert.equal(stale[0].cursor, 12);
  assert.equal(stale[0].draft, "text");
});

// --------------------------------------------------------------------- turns

test("buildTurns groups an interleaved transcript by Run", () => {
  const messages = [
    { id: "m1", run_id: "run_1", role: "user", content: "first", created_at: "t1" },
    { id: "m2", run_id: "run_2", role: "user", content: "second", created_at: "t2" },
    { id: "m3", run_id: "run_1", role: "assistant", published: true, content: "answer one", created_at: "t3" },
  ];
  const runs = [createRunRecord({ id: "run_1" }), createRunRecord({ id: "run_2" })];
  const turns = buildTurns({ messages, runs, pending: [{ key: "k", message: "third", createdAt: "t4" }] });
  assert.deepEqual(turns.map((turn) => turn.key), ["run_1", "run_2", "pending:k"]);
  assert.equal(turns[0].assistantMessage.content, "answer one");
  assert.equal(turns[1].assistantMessage, null);
  assert.equal(turns[2].pending.message, "third");
});

test("a Run known only from messages still produces a turn", () => {
  const turns = buildTurns({
    messages: [{ id: "m1", run_id: "run_9", role: "user", content: "hi", created_at: "t1" }],
  });
  assert.equal(turns.length, 1);
  assert.equal(turns[0].run, null);
  assert.equal(turns[0].userMessage.content, "hi");
});

test("dropAnsweredDrafts clears drafts that the backend already stored", () => {
  const runs = [{ ...createRunRecord({ id: "run_1" }), draft: "streamed text" }];
  const dropped = dropAnsweredDrafts(runs, [
    { run_id: "run_1", role: "assistant", published: true, content: "streamed text" },
  ]);
  assert.equal(dropped[0].draft, "");
});

test("conversation status chooses the active Run even when the local list is stale", async () => {
  const feeds = controlledConversationFeeds();
  const other = { ...syncRunning, id: "queued", state: "queued" };
  const { store, session } = chatSyncFixture({
    conversationStatus: async () => streamStatus([syncRunning, other]),
    listMessages: async () => [],
    fetchConversationStream: feeds.fetch,
  }, [createRunRecord({ id: other.id })]);
  try {
    await session.syncConversation();
    assert.equal(store.getState().activeRunId, syncRunning.id);
    assert.equal(feeds.connections[0].id, syncRunning.conversation_id);
  } finally {
    session.clearIdentity();
  }
});

// -------------------------------------------------------------- sanitization

test("sanitizeRuns drops junk, duplicates and negative cursors", () => {
  const cleaned = sanitizeRuns([
    null,
    { id: "" },
    { id: "run_1", state: "running", cursor: -4, draft: 7 },
    { id: "run_1", state: "queued" },
    { id: "run_2", state: "queued", cursor: 9.7, partial: "interrupted text" },
  ]);
  assert.equal(cleaned.length, 2);
  assert.equal(cleaned[0].cursor, 0);
  assert.equal(cleaned[0].draft, "");
  assert.equal(cleaned[0].partial, "");
  assert.equal(cleaned[1].cursor, 9);
  assert.equal(cleaned[1].partial, "interrupted text");
});

test("sanitizePending keeps only items with a key", () => {
  const cleaned = sanitizePending([{ key: "k1", message: "m" }, { message: "no key" }, null]);
  assert.equal(cleaned.length, 1);
  assert.equal(cleaned[0].key, "k1");
});

test("P1 retries keep deduplicated attachment IDs after storage recovery", () => {
  const [submission] = sanitizePending([{
    key: "original", message: "总结 PDF", attachmentIds: ["file_a", "file_a", null, "file_b"],
  }]);
  assert.equal(submission.key, "original");
  assert.deepEqual(submission.attachmentIds, ["file_a", "file_b"]);
  const [run] = sanitizeRuns([{ id: "run_p1", attachmentIds: submission.attachmentIds }]);
  assert.deepEqual(run.attachmentIds, submission.attachmentIds);
});

test("a lost receipt retries the supplement with the original key and no client Run target", async () => {
  const requests = [];
  const feeds = controlledConversationFeeds();
  const extra = { ...syncUser, id: "extra", content: "Follow-up", input_state: "pending" };
  const { store, session } = chatSyncFixture({
    listMessages: async () => requests.length === 2 ? [syncUser, extra] : [syncUser],
    conversationStatus: async () => streamStatus([syncRunning]),
    fetchConversationStream: feeds.fetch,
    submitMessage: async (request) => {
      requests.push(request);
      if (requests.length === 1) throw new ApiError("Lost acknowledgement");
      return { message_id: extra.id };
    },
  });
  try {
    await session.syncConversation();
    assert.equal(session.sendMessage(extra.content, ["file_1"]), true);
    await eventually(() => store.getState().pending[0]?.unconfirmed);
    session.retryPending(store.getState().pending[0].key);
    await eventually(() => store.getState().turns[0]?.supplements.length === 1);
    assert.equal(requests.length, 2);
    assert.deepEqual(requests[0], requests[1]);
    assert.equal(requests[0].conversationId, "conv_sync");
    assert.deepEqual(requests[0].attachmentIds, ["file_1"]);
    assert.ok(requests[0].idempotencyKey && !("targetRunId" in requests[0]));
    assert.equal(store.getState().pending.length, 0);
    assert.equal(feeds.connections.length, 1);
  } finally {
    session.clearIdentity();
  }
});

test("P1 deduplicates report events and restores scheduled Run details", () => {
  const id = "run_p1";
  const data = { file_id: "file_report", name: "结果.md", size_bytes: 100, media_type: "text/markdown" };
  let runs = [createRunRecord({ id })];
  for (const seq of [1, 2, 2]) runs = applyEvent(runs, { run_id: id, seq, type: "artifact.created", data });
  assert.deepEqual(runs[0].artifacts.map((file) => file.id), ["file_report"]);
  const saved = reconcileRunRecord(runs[0], {
    state: "succeeded", schedule_id: "sched_1", task_id: "task_1",
    scheduled_for: "2026-11-27T01:00:00Z", started_at: "2026-11-27T01:02:00Z", artifacts: runs[0].artifacts,
  });
  assert.equal(saved.scheduleId, "sched_1");
  assert.equal(saved.scheduledFor, "2026-11-27T01:00:00Z");
  assert.equal(saved.artifacts.length, 1);
  const failed = applyEvent(runs, { run_id: id, seq: 3, type: "run.finished", data: { state: "failed" } });
  assert.deepEqual(failed[0].artifacts, []);
});

test("both local and remote frontends use same-origin API and tenant-scoped keys", () => {
  const location = new URL("https://chat.example.com/conversations/");
  const proxied = resolveConfig({ location });
  assert.equal(proxied.apiBase, "https://chat.example.com/api");
  const keys = storageKeys(proxied);
  assert.notEqual(keys.conversations(TEST_IDENTITY), keys.conversations(identityScope({ user_id: "user-a", tenant_id: "tenant-b" })));
  assert.equal(resolveConfig({ location: new URL("http://127.0.0.1:8000/") }).apiBase, "http://127.0.0.1:8000/api");
});

test("a fresh browser restores server conversations for the selected identity", async () => {
  const config = resolveConfig({ P0_CONFIG: { session: { historyLimit: 1, persistDebounceMs: 0 } } });
  const store = createStore({ identity: TEST_IDENTITY });
  const createdAt = "2026-11-20T08:00:00Z";
  const old = { id: "conv_old", title: "问题", created_at: createdAt, last_message_at: createdAt };
  const empty = { id: "conv_empty", title: "新对话", created_at: "2026-11-21T08:00:00Z" };
  const other = { id: "conv_other", title: "另一个身份", created_at: createdAt };
  let identity = TEST_IDENTITY;
  let created = 0;
  const storage = {
    loadConversationState: () => null,
    loadMessageSubmissions: () => [],
    loadHistory: () => [{ id: "stale", title: "旧缓存" }],
    saveHistory: () => {},
    saveConversationState: () => {},
  };
  const api = {
    conversationStatus: async () => streamStatus([]),
    listConversations: async () => identity === TEST_IDENTITY ? [empty, old] : [other],
    getConversation: async (id) => ({ id, created_at: createdAt }),
    createConversation: async () => ({ id: `conv_new_${++created}`, created_at: empty.created_at }),
    listMessages: async () => [],
  };
  const session = createSession({ api, storage, config, store });
  await session.init();
  assert.deepEqual(store.getState().history.map((entry) => entry.id), [empty.id, old.id]);
  assert.equal(store.getState().conversationId, old.id);
  assert.equal(created, 0);
  await session.newConversation();
  assert.equal(store.getState().conversationId, "conv_new_1");
  identity = identityScope({ user_id: "user-a2", tenant_id: "tenant-a" });
  session.clearIdentity();
  await session.init({ identity });
  assert.deepEqual(store.getState().history.map((entry) => entry.id), [other.id]);
  assert.equal(store.getState().conversationId, other.id);
  assert.equal(created, 1);
});

test("conversation recovery removes foreign cached Runs and keeps the local failure", async () => {
  const previousStorage = Object.getOwnPropertyDescriptor(globalThis, "localStorage");
  const values = new Map();
  Object.defineProperty(globalThis, "localStorage", {
    configurable: true,
    value: {
      getItem: (key) => values.get(key) ?? null,
      setItem: (key, value) => values.set(key, value),
      removeItem: (key) => values.delete(key),
    },
  });
  try {
    const config = resolveConfig({ P0_CONFIG: { session: { persistDebounceMs: 0 } } });
    const identity = TEST_IDENTITY;
    const storage = createStorage({ keys: storageKeys(config), config });
    const store = createStore({ identity: TEST_IDENTITY });
    const own = { ...createRunRecord({ id: "run_a", state: "failed" }), partial: "本会话已收到的回复" };
    const foreign = [
      createRunRecord({ id: "run_b_failed", state: "failed" }),
      createRunRecord({ id: "run_b_live", state: "running" }),
      { ...createRunRecord({ id: "run_b_done", state: "succeeded" }), draft: "另一个会话的完整回复" },
    ];
    storage.saveConversationState(identity, { conversationId: "conv_a", runs: [own, ...foreign] });
    const requests = [];
    const api = {
      conversationStatus: async () => streamStatus([]),
      listConversations: async () => [{ id: "conv_a", title: "本会话" }],
      getConversation: async (id) => ({ id }),
      listMessages: async () => [{ id: "msg_a", run_id: own.id, role: "user", content: "本会话的问题" }],
      getRun: async (id) => {
        requests.push(id);
        return { id, conversation_id: id === own.id ? "conv_a" : "conv_b", state: "failed" };
      },
    };
    const session = createSession({ api, storage, config, store });

    await session.init();
    assert.deepEqual(store.getState().turns.map((turn) => turn.runId), [own.id]);
    assert.equal(store.getState().runs[0].partial, own.partial);
    assert.deepEqual(storage.loadConversationState(identity).runs.map((run) => run.id), [own.id]);
    assert.deepEqual(storage.loadConversationState(identity, "conv_a").runs.map((run) => run.id), [own.id]);

    requests.length = 0;
    await session.init();
    assert.deepEqual(requests, [own.id]);
    assert.deepEqual(store.getState().turns.map((turn) => turn.runId), [own.id]);
    await new Promise((resolve) => setTimeout(resolve, 0));
  } finally {
    if (previousStorage) Object.defineProperty(globalThis, "localStorage", previousStorage);
    else delete globalThis.localStorage;
  }
});

test("schedule mutation and conversation deletion use same-origin cookies and expected scope", async () => {
  const calls = [];
  const previous = globalThis.fetch;
  globalThis.fetch = async (url, options) => {
    assert.equal(options.credentials, "same-origin");
    assert.equal(options.headers["X-Demo-User"], undefined);
    assert.equal(options.headers["X-Expected-Tenant"], "tenant-a");
    calls.push({ url, method: options.method, body: options.body, user: options.headers["X-Expected-User"] });
    return options.method === "DELETE" ? new Response(null, { status: 204 }) :
      Response.json({ id: "s", instruction: "security" });
  };
  try {
    const api = createApi({ baseUrl: "http://localhost:8000", getPrincipal: () => ({ user_id: "user-a2", tenant_id: "tenant-a" }) });
    assert.equal((await api.editSchedule("s", { instruction: "security" })).instruction, "security");
    assert.equal(await api.deleteSchedule("s"), null);
    assert.equal(await api.deleteConversation("c/a"), null);
    assert.deepEqual(calls, [
      { url: "http://localhost:8000/schedules/s", method: "PATCH", body: '{"instruction":"security"}', user: "user-a2" },
      { url: "http://localhost:8000/schedules/s", method: "DELETE", body: undefined, user: "user-a2" },
      { url: "http://localhost:8000/conversations/c%2Fa", method: "DELETE", body: undefined, user: "user-a2" },
    ]);
  } finally {
    globalThis.fetch = previous;
  }
});

test("an API response completed after identity invalidation is discarded", async () => {
  const previous = globalThis.fetch;
  let finish;
  globalThis.fetch = () => new Promise((resolve) => { finish = resolve; });
  try {
    const api = createApi({ baseUrl: "http://localhost:8000/api" });
    const stale = api.listConversations();
    api.invalidate();
    finish(Response.json({ conversations: [{ id: "private" }] }));
    await assert.rejects(stale, { name: "AbortError" });
  } finally {
    globalThis.fetch = previous;
  }
});

test("conversation delete preserves 409 state, clears scoped caches on success, and survives refresh", async () => {
  const previousStorage = Object.getOwnPropertyDescriptor(globalThis, "localStorage");
  const memory = Object.create(null);
  Object.defineProperties(memory, {
    getItem: { value(key) { return this[key] ?? null; } },
    setItem: { value(key, value) { this[key] = value; } },
    removeItem: { value(key) { delete this[key]; } },
  });
  Object.defineProperty(globalThis, "localStorage", { configurable: true, value: memory });
  try {
    const config = resolveConfig({ P0_CONFIG: { session: { persistDebounceMs: 0 } } });
    const identity = TEST_IDENTITY;
    const storage = createStorage({ keys: storageKeys(config), config });
    const store = createStore({ identity: TEST_IDENTITY });
    const a = { id: "conv_a", title: "A", created_at: "2026-11-26T09:30:00Z" };
    const b = { id: "conv_b", title: "B", created_at: "2026-11-26T08:30:00Z" };
    const pending = { key: "retry", message: "cached draft", unconfirmed: true };
    let visible = [a, b], blocked = true, cleaned = 0;
    const api = {
      conversationStatus: async () => streamStatus([]),
      listConversations: async () => visible,
      getConversation: async (id) => visible.find((row) => row.id === id),
      listMessages: async () => [],
      deleteConversation: async (id) => {
        if (blocked) throw new ApiError("active", { status: 409, code: "conversation_has_active_runs" });
        visible = visible.filter((row) => row.id !== id);
      },
    };
    const session = createSession({ api, storage, config, store, hooks: { onDiscardDraft: () => cleaned++ } });
    await session.init();
    storage.saveMessageSubmission(identity, a.id, pending);
    storage.saveMessageSubmission("user-a2", "own", pending);
    assert.equal(await session.deleteConversation(a.id), false);
    assert.equal(store.getState().conversationId, a.id);
    assert.match(store.getState().banner.text, /等待结束/);
    assert.equal(storage.loadMessageSubmissions(identity, a.id)[0].key, "retry");
    assert.equal(cleaned, 0);
    blocked = false;
    assert.equal(await session.deleteConversation(a.id), true);
    assert.equal(store.getState().conversationId, b.id);
    assert.equal(storage.loadConversationState(identity, a.id), null);
    assert.deepEqual(storage.loadMessageSubmissions(identity, a.id), []);
    assert.equal(storage.loadMessageSubmissions("user-a2", "own")[0].key, "retry");
    assert.equal(cleaned, 1);
    const reopened = createStore({ identity: TEST_IDENTITY });
    await createSession({ api, storage, config, store: reopened }).init();
    assert.equal(reopened.getState().conversationId, b.id);
    assert.deepEqual(reopened.getState().history.map((entry) => entry.id), [b.id]);
    await new Promise((resolve) => setTimeout(resolve, 0));
  } finally {
    if (previousStorage) Object.defineProperty(globalThis, "localStorage", previousStorage);
    else delete globalThis.localStorage;
  }
});

test("an adoption response arriving after deleting that conversation cannot restore it", async () => {
  const config = resolveConfig({ P0_CONFIG: { session: { persistDebounceMs: 0 } } });
  const store = createStore({ identity: TEST_IDENTITY });
  const a = { id: "a", title: "Current" }, b = { id: "b", title: "Other" };
  let resolveOther;
  const waiting = new Promise((resolve) => { resolveOther = resolve; });
  const api = {
    conversationStatus: async () => streamStatus([]),
    listConversations: async () => [a, b], getConversation: (id) => id === b.id ? waiting : a,
    listMessages: async () => [], deleteConversation: async () => {},
  };
  const storage = {
    loadConversationState: () => null, loadHistory: () => [], loadMessageSubmissions: () => [],
    saveConversationState: () => {}, saveHistory: () => {}, removeConversation: () => {},
  };
  const session = createSession({ api, storage, config, store });
  await session.init();
  const opening = session.adoptConversation(b.id);
  assert.equal(await session.deleteConversation(b.id), true);
  resolveOther(b);
  assert.equal(await opening, false);
  assert.equal(store.getState().conversationId, a.id);
  assert.deepEqual(store.getState().history.map((entry) => entry.id), [a.id]);
});

tests.push(...taskAttachmentTests);

for (const { name, fn } of tests) {
  try {
    await fn();
    console.log(`PASS  ${name}`);
  } catch (error) {
    failures += 1;
    console.log(`FAIL  ${name}\n      ${error.message}`);
  }
}

console.log(failures === 0 ? "\nall frontend unit tests passed" : `\n${failures} test(s) failed`);
process.exitCode = failures === 0 ? 0 : 1;
