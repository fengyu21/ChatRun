/**
 * Integration smoke test for the frontend transport layer against a live backend.
 *
 *   .\scripts\run.ps1            # terminal 1
 *   node scripts/frontend/smoke.mjs [apiBase]
 *
 * It exercises the same modules the browser uses (api.js, sse.js, runs.js,
 * stream.js) without a DOM, including the acceptance paths: idempotent resubmit,
 * disconnect + v2 conversation stream reconnect, and cross-identity 404 isolation.
 * It creates real Conversations and Runs in the development database.
 */

import assert from "node:assert/strict";

import { createApi } from "../../frontend/js/api.js";
import { createConversationStream } from "../../frontend/js/stream.js";
import { applyEvent, createRunRecord, isTerminal } from "../../frontend/js/runs.js";
import { createSseParser, parseSsePayload } from "../../frontend/js/sse.js";

const apiBase = (process.argv[2] ?? "http://127.0.0.1:8000/api").replace(/\/+$/, "");
const origin = new URL(apiBase).origin;
const fetchNetwork = globalThis.fetch;
let principal = null;
const cookies = new Map();
const api = createApi({ baseUrl: apiBase, getPrincipal: () => principal });

// Node 的 fetch 没有 Cookie jar，冒烟脚本只在所选 origin 回传服务器设置的 Cookie。
globalThis.fetch = async (url, options) => {
  assert.equal(new URL(url).origin, origin);
  const headers = new Headers(options.headers);
  if (options.method !== "GET") headers.set("Origin", origin);
  if (cookies.size) headers.set("Cookie", [...cookies.values()].join("; "));
  const response = await fetchNetwork(url, { ...options, headers, redirect: "error" });
  for (const setCookie of response.headers.getSetCookie()) {
    const pair = setCookie.split(";", 1)[0];
    const name = pair.slice(0, pair.indexOf("="));
    if (!/^agenttry_session(?:_[0-9a-f]{32})?$/.test(name)) continue;
    if (/(?:^|;\s*)Max-Age=0(?:;|$)/i.test(setCookie)) cookies.delete(name);
    else cookies.set(name, pair);
  }
  return response;
};

async function login(label) {
  const username = process.env[`P41_SMOKE_USER_${label}`];
  const password = process.env[`P41_SMOKE_PASSWORD_${label}`];
  assert(username && password, `Set P41_SMOKE_USER_${label} and P41_SMOKE_PASSWORD_${label}`);
  principal = await api.login({ username, password });
}

let failures = 0;
function report(name, ok, extra = "") {
  if (!ok) failures += 1;
  console.log(`${ok ? "PASS" : "FAIL"}  ${name}${extra ? ` — ${extra}` : ""}`);
}

/** Manual reader: the same job the browser's fetch + ReadableStream does. */
async function readEvents(response, { until } = {}) {
  const reader = response.body.getReader();
  const decoder = new TextDecoder();
  const parser = createSseParser();
  const events = [];
  const push = (frames) => {
    for (const frame of frames) {
      const event = parseSsePayload(frame);
      if (!event) continue;
      events.push(event);
      if (until?.(event)) return true;
    }
    return false;
  };
  for (;;) {
    const { value, done } = await reader.read();
    if (push(parser.push(done ? "" : decoder.decode(value, { stream: true })))) {
      await reader.cancel().catch(() => {});
      return { events, disconnected: true };
    }
    if (done) {
      push(parser.flush());
      return { events, disconnected: false };
    }
  }
}

async function main() {
  await login("A");
  const conversation = await api.createConversation();
  report("POST /conversations returns an id", typeof conversation.id === "string", conversation.id);

  const key = crypto.randomUUID();
  const message = "smoke: search AI Agent and summarize";
  assert(conversation.chat_protocol === 2 && conversation.conversation_stream);
  const submit = async (text, idempotencyKey) => {
    const request = { conversationId: conversation.id, message: text, idempotencyKey };
    const receipt = await api.submitMessage(request);
    const messages = await api.listMessages(conversation.id);
    const input = messages.find((item) => item.id === receipt.message_id && item.role === "user");
    assert(input?.run_id, "The committed receipt must resolve to its user message and Run");
    return { ...receipt, run_id: input.run_id };
  };
  const submitted = await submit(message, key);
  report("submission returns a durable receipt", Boolean(submitted.message_id), submitted.run_id);

  const replay = await submit(message, key);
  report("same key + same body reuses the receipt", replay.run_id === submitted.run_id &&
    replay.message_id === submitted.message_id);

  let conflict = null;
  try {
    await submit(`${message} changed`, key);
  } catch (error) {
    conflict = error;
  }
  report("same key + different body is rejected with 409", conflict?.isConflict === true);

  const afterSubmit = await api.listMessages(conversation.id);
  report(
    "the idempotent retry did not duplicate the user message",
    afterSubmit.filter((item) => item.role === "user").length === 1,
  );

  // Disconnect after the initial v2 conversation snapshot and reconnect to observe terminal state.
  // A fast model may finish before the stream opens, so cold-connect may observe terminal state directly.
  const firstRead = await readEvents(
    await api.fetchConversationStream(conversation.id, { signal: AbortSignal.timeout(25000) }),
    { until: (event) => event.type === "conversation.snapshot" },
  );
  report("the v2 stream can be dropped after the initial snapshot", firstRead.disconnected === true);
  const firstSnapshot = firstRead.events.find((event) => event.type === "conversation.snapshot");
  report(
    "the initial snapshot references the submitted Run or its finished state",
    Boolean(firstSnapshot) && (
      firstSnapshot.data.stream_run_id === submitted.run_id ||
      firstSnapshot.data.latest_finished_run_id === submitted.run_id
    ),
  );

  const terminalMessageId = (event) => (
    event.type === "run.finished" && event.run_id === submitted.run_id
      ? event.data.message_id
      : event.type === "conversation.snapshot" && event.data.latest_finished_run_id === submitted.run_id
        ? event.data.latest_message_id
        : null
  );
  const resumed = await readEvents(
    await api.fetchConversationStream(conversation.id, { signal: AbortSignal.timeout(25000) }),
    { until: (event) => Boolean(terminalMessageId(event)) },
  );
  const terminalEvent = resumed.events.find((event) => Boolean(terminalMessageId(event)));
  const firstMessageId = terminalEvent ? terminalMessageId(terminalEvent) : null;
  report("the reconnected v2 stream observed terminal convergence", Boolean(firstMessageId));

  const finishedRun = await api.getRun(submitted.run_id);
  report("GET /runs/{id} reports a terminal state", isTerminal(finishedRun.state), finishedRun.state);

  const trace = await api.getRunTrace(submitted.run_id);
  report(
    "GET /runs/{id}/trace records the terminal run.finished event",
    trace.run.state === finishedRun.state &&
      trace.events.some((event) => event.type === "run.finished" && event.data.state === finishedRun.state),
  );

  const messages = await api.listMessages(conversation.id);
  const assistant = messages.find((item) => item.role === "assistant" && item.run_id === submitted.run_id &&
    item.id === firstMessageId);
  report("the terminal reference identifies the durable assistant message", Boolean(assistant?.content));

  let runs = [createRunRecord({ id: submitted.run_id })];
  for (const event of trace.events) runs = applyEvent(runs, { ...event, run_id: submitted.run_id });
  report(
    "public trace replay has no body increments",
    !trace.events.some((event) => event.type === "message.delta") && runs[0].draft === "",
  );
  report("the reducer ended in a terminal state", isTerminal(runs[0].state), runs[0].state);

  // The terminal commit can precede the first conversation snapshot.
  const second = await submit("smoke: second run", crypto.randomUUID());
  const seen = new Set();
  const messageId = await new Promise((resolve, reject) => {
    const timer = setTimeout(() => fail(new Error("conversation delivery timed out")), 25000);
    function fail(error) {
      stream.stop();
      clearTimeout(timer);
      reject(error);
    }
    const stream = createConversationStream({
      api, autoReconnect: false,
      onStatus(info) {
        if (info.status === "error") fail(new Error(info.error));
      },
      onEvent(event) {
        if (event.stream_id && event.run_id === second.run_id) {
          const key = [event.generation, event.stream_id].join("/");
          if (seen.has(key)) return fail(new Error("duplicate stream event"));
          seen.add(key);
        }
        const id = event.type === "run.finished" && event.run_id === second.run_id
          ? event.data.message_id
          : event.type === "conversation.snapshot" && event.data.latest_finished_run_id === second.run_id
            ? event.data.latest_message_id : null;
        if (id) {
          clearTimeout(timer);
          stream.stop();
          resolve(id);
        }
      },
    });
    stream.start({ conversationId: conversation.id });
  });
  report("the conversation feed delivered the second result", Boolean(messageId));
  const secondMessages = await api.listMessages(conversation.id);
  report("the controller's terminal frame points to the second formal answer", secondMessages.some((item) =>
    item.role === "assistant" && item.run_id === second.run_id && item.id === messageId &&
    item.content.length > 0));

  // --- identity isolation ---------------------------------------------------
  await api.logout();
  await login("B");
  let crossTenantConversation = null;
  try {
    await api.getConversation(conversation.id);
  } catch (error) {
    crossTenantConversation = error;
  }
  report("user-b cannot read user-a's conversation (404)", crossTenantConversation?.isNotFound === true);

  let crossTenantRun = null;
  try {
    await api.getRun(submitted.run_id);
  } catch (error) {
    crossTenantRun = error;
  }
  report("user-b cannot read user-a's run (404)", crossTenantRun?.isNotFound === true);

  const ownConversation = await api.createConversation();
  report(
    "B gets its own conversation in its personal tenant",
    ownConversation.tenant_id === principal.tenant_id && ownConversation.id !== conversation.id,
    ownConversation.id,
  );

  await api.logout();
  principal = null;
  let unauthorized = null;
  try {
    await api.getConversation(conversation.id);
  } catch (error) {
    unauthorized = error;
  }
  report("a logged-out request is rejected with 401", unauthorized?.isUnauthorized === true);
}

try {
  await main();
} catch (error) {
  failures += 1;
  console.error(`FAIL  unexpected error: ${error?.stack ?? error}`);
}

console.log(failures === 0 ? "\nfrontend smoke test passed" : `\n${failures} check(s) failed`);
process.exitCode = failures === 0 ? 0 : 1;
