/**
 * Session orchestration: the only module that mutates Conversation/Run state.
 *
 * Responsibilities
 *  - create or restore the Conversation for the authenticated user and tenant
 *  - submit messages with a stable Idempotency-Key per user action
 *  - keep Run records in sync with SSE events and with `GET /runs/{id}`
 *  - persist enough to survive a reload, never treating memory as the source of truth
 *
 * It contains no DOM code: views subscribe to the store and read derived turns.
 */

import { ApiError } from "./api.js?v=18";
import { newOperationKey } from "./files.js";
import {
  activeRuns,
  applyEvent,
  buildTurns,
  createRunRecord,
  describeRunError,
  dropAnsweredDrafts,
  eventSummary,
  getRun,
  isTerminal,
  reconcileRunRecord,
  removeRun,
  sanitizeRuns,
  toolPhase,
  upsertRun,
} from "./runs.js?v=15";
import { createConversationStream } from "./stream.js?v=7";

export function createSession({ api, storage, config, store, hooks = {} }) {
  let stream = null;
  let generation = 0; // invalidates async work after an identity or conversation switch
  let navigation = 0; // only the latest requested destination may replace the page
  let persistTimer = null;
  let messageRequest = 0;
  let appliedMessageRequest = 0;
  let statusRequest = 0;
  let submissionVersion = 0;
  const deletedConversations = new Set();
  const deletions = new Set();
  const stops = new Set();

  const state = () => store.getState();
  const conversationKey = (identity, id) => JSON.stringify([identity, id]);
  const wasDeleted = (identity, id) => deletedConversations.has(conversationKey(identity, id));

  function commit(partial) {
    store.setState((current) => {
      const merged = { ...current, ...partial };
      merged.turns = buildTurns({
        messages: merged.messages,
        runs: merged.runs,
        pending: merged.pending,
        limit: config.session.maxTurnsRendered,
      });
      const streamRun = getRun(merged.runs, merged.streamRunId);
      merged.activeRunId = streamRun && !streamRun.unreachable && !isTerminal(streamRun.state)
        ? streamRun.id : null;
      return merged;
    });
  }

  const patchStream = (partial) =>
    commit({ stream: { ...state().stream, ...partial } });

  function note(kind, text) {
    commit({ banner: text ? { kind, text } : null });
  }

  function schedulePersist() {
    if (persistTimer !== null) return;
    persistTimer = setTimeout(() => {
      persistTimer = null;
      persist();
    }, config.session.persistDebounceMs);
  }

  function persist() {
    const current = state();
    if (!current.identity) return;
    storage.saveConversationState(current.identity, {
      conversationId: current.conversationId,
      runs: current.runs,
    });
    storage.saveHistory(current.identity, current.history ?? []);
  }

  function cancelPersist() {
    if (persistTimer !== null) {
      clearTimeout(persistTimer);
      persistTimer = null;
    }
  }

  function emptyState(identity) {
    return {
      identity,
      conversationId: null,
      conversation: null,
      messages: [],
      runs: [],
      pending: [],
      events: [],
      turns: [],
      history: [],
      activeRunId: null,
      streamRunId: null,
      stream: {
        status: "idle",
        runId: null,
        cursor: 0,
        attempt: 0,
        paused: false,
        autoReconnect: config.stream.autoReconnect,
        error: null,
      },
      banner: null,
      ready: false,
      navigating: null,
    };
  }

  // ---------------------------------------------------------------- lifecycle

  function clearIdentity() {
    generation++;
    cancelPersist();
    stream?.stop();
    stream = null;
    deletedConversations.clear();
    commit(emptyState(null));
  }

  async function init({ createNew = false, identity = state().identity } = {}) {
    if (!identity) return;
    const token = ++generation;
    cancelPersist();
    stream?.stop();
    stream = null;
    const stored = createNew ? {} : storage.loadConversationState(identity) ?? {};
    store.setState(() => ({
      ...emptyState(identity),
      conversationId: stored.conversationId ?? null,
      runs: sanitizeRuns(stored.runs ?? []),
      history: storage.loadHistory(identity),
    }));
    commit({});

    try {
      const listed = await api.listConversations().catch((error) => {
        if (error instanceof ApiError && error.isUnauthorized) throw error;
        if (!stored.conversationId && !createNew) throw error;
        return null;
      });
      if (token !== generation) return;
      const conversations = listed?.filter((item) => !wasDeleted(identity, item.id));
      const lastOpened = conversations?.find((item) => item.id === stored.conversationId);
      const latestWithMessages = conversations?.find((item) => item.last_message_at);
      const preferred = (lastOpened ?? latestWithMessages ?? conversations?.[0])?.id;
      const selected = createNew ? null : conversations ? preferred :
        wasDeleted(identity, stored.conversationId) ? null : stored.conversationId;
      const saved = selected === stored.conversationId
        ? stored : selected && storage.loadConversationState(identity, selected);
      commit({
        history: conversations?.map(historyEntry) ?? state().history,
        conversationId: selected ?? null,
        runs: sanitizeRuns(saved?.runs ?? []),
        pending: [],
      });
      const recovered = selected ? loadMessageSubmissions() : [];
      if (selected) {
        await restoreConversation(selected, token);
        if (token !== generation) return;
      }
      if (!state().conversationId) {
        const conversation = await api.createConversation();
        if (token !== generation) return;
        commit({ conversation, conversationId: conversation.id });
      }

      commit({ ready: true });
      remember({ id: state().conversationId });
      persist();
      await refreshMessages(token);
      if (token !== generation) return;
      await reconcileRuns(token);
      if (token !== generation) return;
      if (selected === state().conversationId) await resolveMessageSubmissions(token, recovered);
      if (token !== generation) return;
      startStreamIfNeeded();
    } catch (error) {
      if (token !== generation) return;
      handleFatal(error);
    }
  }

  async function restoreConversation(conversationId, token) {
    try {
      const conversation = await api.getConversation(conversationId);
      if (token !== generation) return true;
      commit({ conversation });
      return true;
    } catch (error) {
      if (token !== generation) return true;
      if (error instanceof ApiError && error.isNotFound) {
        storage.clearConversationState(state().identity);
        markUnavailable(conversationId);
        commit({ conversationId: null, conversation: null, messages: [], runs: [], pending: [] });
        return false;
      }
      throw error;
    }
  }

  function handleFatal(error) {
    if (error instanceof ApiError) {
      if (error.isUnauthorized) {
        note("error", "登录已失效，请重新登录。");
        return;
      }
      if (error.isNetwork) {
        note("error", `${error.message}。请检查 API 地址与服务状态。`);
        return;
      }
      note("error", `初始化失败：${error.message}`);
      return;
    }
    note("error", `初始化失败：${error?.message ?? error}`);
  }

  // ------------------------------------------------------------------ messages

  async function refreshMessages(token) {
    const conversationId = state().conversationId;
    if (!conversationId) return;
    const request = ++messageRequest;
    const messages = await api.listMessages(conversationId);
    if (token !== generation || request < appliedMessageRequest) return;
    appliedMessageRequest = request;
    commit({ messages, runs: dropAnsweredDrafts(state().runs, messages) });
    const first = messages.find((message) => message.role === "user");
    const latest = messages.reduce((time, message) => (
      Date.parse(message.created_at) > Date.parse(time) ? message.created_at : time
    ), state().conversation?.created_at ?? "1970-01-01T00:00:00Z");
    if (messages.length) {
      const listed = state().history.find((item) => item.id === conversationId)?.title;
      const title = state().conversation?.tasks?.length && listed && listed !== DEFAULT_TITLE
        ? null : titleFromMessage(first?.content);
      remember({ id: conversationId, title, lastUsedAt: latest });
    }
    schedulePersist();
  }

  /**
   * Ask the backend about Runs we hold or that the message list references but
   * we do not track (adopted conversation, stale local storage, cleared browser data).
   */
  async function reconcileRuns(token) {
    const { conversationId, messages, runs: cachedRuns } = state();
    const historyRunIds = new Set(messages.map((message) => message.run_id));

    for (const record of cachedRuns) {
      // 当前历史已经证明这些记录的会话归属，可以沿用终态和不可达缓存。
      if (historyRunIds.has(record.id) &&
          (record.unreachable || (isTerminal(record.state) && record.state !== "failed"))) continue;
      try {
        const payload = await api.getRun(record.id);
        if (token !== generation) return;
        if (!payload?.conversation_id) continue;

        const runs = state().runs;
        if (payload.conversation_id !== conversationId) {
          commit({ runs: removeRun(runs, record.id) });
          persist();
          continue;
        }

        // 查询期间可能已经收到了这个 Run 的新事件，保留更新后的记录。
        if (getRun(runs, record.id) === record) {
          const refreshed = reconcileRunRecord({ ...record, unreachable: false }, payload);
          commit({ runs: upsertRun(runs, refreshed) });
        }
      } catch (error) {
        if (token !== generation) return;
        const runs = state().runs;
        if (getRun(runs, record.id) === record &&
            error instanceof ApiError && (error.isNotFound || error.isUnauthorized)) {
          commit({ runs: upsertRun(runs, { ...record, unreachable: true }) });
        }
      }
    }

    const known = new Set(state().runs.map((run) => run.id));
    const answered = new Set(
      state()
        .messages.filter((message) => message.role === "assistant")
        .map((message) => message.run_id),
    );
    const orphans = state()
      .messages.filter(
        (message) =>
          message.role === "user" && message.run_id &&
          !known.has(message.run_id) && !answered.has(message.run_id),
      )
      .slice(-config.session.reconcileLimit);

    for (const message of orphans) {
      if (getRun(state().runs, message.run_id)) continue;
      try {
        const payload = await api.getRun(message.run_id);
        if (token !== generation) return;
        if (payload?.conversation_id !== conversationId || getRun(state().runs, message.run_id)) continue;
        const record = createRunRecord({
          id: message.run_id,
          message: message.content,
          submittedAt: message.created_at,
          state: payload?.state ?? "queued",
          attachmentIds: message.attachment_ids ?? [],
        });
        commit({ runs: upsertRun(state().runs, reconcileRunRecord(record, payload)) });
      } catch {
        /* run not visible to this identity: leave the user message alone */
      }
    }

    await refreshTaskRuns(token);
    if (token === generation) await syncConversation(token);
    if (token !== generation) return;
    schedulePersist();
  }

  async function refreshChatStatus(token, snapshot) {
    const { conversationId, runs: before } = state();
    const request = ++statusRequest;
    const status = snapshot ?? await api.conversationStatus(conversationId);
    if (token !== generation || request !== statusRequest) return;
    const activeIds = new Set(status.active_runs.map((run) => run.id));
    // A cached Run may have finished before the one named by latest_finished_run_id.
    const missingIds = new Set(before.filter((run) =>
      !run.unreachable && !isTerminal(run.state) && !activeIds.has(run.id),
    ).map((run) => run.id));
    if (status.latest_finished_run_id) missingIds.add(status.latest_finished_run_id);
    const details = await Promise.all([...missingIds].map(async (id) => {
      const current = getRun(state().runs, id);
      if (current && isTerminal(current.state) && !current.unreachable) return { id };
      try {
        return { id, payload: await api.getRun(id) };
      } catch (error) {
        if (!(error instanceof ApiError && (error.isNotFound || error.isUnauthorized))) throw error;
        return { id, inaccessible: true };
      }
    }));
    if (token !== generation || request !== statusRequest) return;
    let runs = state().runs;
    for (const { id, payload, inaccessible } of details) {
      const current = getRun(runs, id);
      if (inaccessible || (payload && payload.conversation_id !== conversationId)) {
        if (current && current === getRun(before, id)) {
          runs = payload ? removeRun(runs, id) : upsertRun(runs, { ...current, unreachable: true });
        }
      } else if (payload && isTerminal(payload.state) && (!isTerminal(current?.state) || current.unreachable)) {
        const record = current ?? createRunRecord({ id, submittedAt: payload.created_at });
        runs = upsertRun(runs, reconcileRunRecord({ ...record, unreachable: false }, payload));
      }
    }
    for (const payload of status.active_runs) {
      const current = getRun(runs, payload.id);
      if (current && (isTerminal(current.state) || current !== getRun(before, payload.id))) continue;
      if (current?.state === "running" && payload.state === "queued") continue;
      const record = current ?? createRunRecord({ id: payload.id, submittedAt: payload.created_at });
      runs = upsertRun(runs, reconcileRunRecord({ ...record, unreachable: false }, payload));
    }
    const isActive = (id) => {
      const run = getRun(runs, id);
      return run && !run.unreachable && !isTerminal(run.state);
    };
    const streamRunId = isActive(status.stream_run_id) ? status.stream_run_id
      : status.active_runs.find((run) => isActive(run.id))?.id ?? null;
    // An open conversation feed selects the display Run after draining the previous one.
    commit(stream?.isActive() && !snapshot ? { runs } : { runs, streamRunId });
    schedulePersist();
    return { request, messageId: status.latest_message_id };
  }

  async function cancelRun(runId) {
    const token = generation;
    const identity = state().identity;
    const key = JSON.stringify([identity, runId]);
    if (stops.has(key)) return null;
    stops.add(key);
    try {
      let payload;
      try {
        payload = await api.cancelRun(runId);
      } catch (error) {
        if (identity !== state().identity) return null;
        const current = await api.getRun(runId).catch(() => null);
        if (!current || (!current.cancel_requested_at && !isTerminal(current.state))) {
          if (token === generation) note("error", `停止请求未确认：${error.message}`);
          throw error;
        }
        payload = current;
      }
      if (identity !== state().identity) return null;
      if (token !== generation || payload.conversation_id !== state().conversationId) return payload;
      const current = getRun(state().runs, runId);
      if (current) {
        // SSE 或会话同步可能先于取消回执确认终态。
        if (!current.terminalReplayed && (!isTerminal(current.state) || isTerminal(payload.state))) {
          commit({ runs: upsertRun(state().runs, reconcileRunRecord(current, payload)) });
        }
        schedulePersist();
        if (isTerminal(payload.state)) {
          try {
            if (token !== generation) return payload;
            await refreshMessages(token);
            await reconcileRuns(token);
            if (token === generation) startStreamIfNeeded();
          } catch (error) {
            if (token === generation) note("error", `读取运行结果失败：${error.message}`);
          }
        }
      }
      return payload;
    } finally {
      stops.delete(key);
    }
  }

  async function refreshTaskRuns(token = generation) {
    const { conversationId, runs: before } = state();
    if (token !== generation || !conversationId || !api.listTaskRuns) return;
    try {
      const payloads = await api.listTaskRuns(conversationId);
      if (token !== generation) return;
      const answered = new Set(state().messages.filter((message) => message.role === "assistant").map((message) => message.run_id));
      let runs = state().runs;
      let shouldRefresh = false;
      for (const payload of [...payloads].reverse()) {
        if (answered.has(payload.id)) continue;
        const current = getRun(runs, payload.id);
        if (current !== getRun(before, payload.id)) continue;
        if (payload.state === "succeeded") shouldRefresh = true;
        const record = current ?? createRunRecord({ id: payload.id, submittedAt: payload.created_at });
        runs = upsertRun(runs, reconcileRunRecord(record, payload));
      }
      if (runs !== state().runs) commit({ runs });
      if (shouldRefresh) await refreshMessages(token);
      if (token !== generation) return;
      schedulePersist();
      startStreamIfNeeded();
    } catch (error) {
      if (token === generation) note("error", `读取任务运行失败：${error.message}`);
    }
  }

  // ------------------------------------------------------- conversation history

  const DEFAULT_TITLE = "新对话";

  function historyEntry(item) {
    return {
      id: item.id, title: item.title, createdAt: item.created_at,
      lastUsedAt: item.last_message_at ?? item.created_at, unavailable: false,
    };
  }

  async function refreshHistory() {
    const token = generation;
    const identity = state().identity;
    try {
      const listed = await api.listConversations();
      if (token !== generation) return;
      commit({ history: listed.filter((item) => !wasDeleted(identity, item.id)).map(historyEntry) });
      schedulePersist();
    } catch (error) {
      if (token === generation) note("error", `读取会话失败：${error.message}`);
    }
  }

  function titleFromMessage(text) {
    const flat = String(text ?? "").replace(/\s+/g, " ").trim();
    if (!flat) return DEFAULT_TITLE;
    const characters = [...flat];
    return characters.length > 26 ? `${characters.slice(0, 26).join("")}…` : flat;
  }

  /** Update the loaded list after creating a conversation or fetching its messages. */
  function remember({ id, title = null, lastUsedAt = null }) {
    if (!id || wasDeleted(state().identity, id)) return;
    const history = state().history.slice();
    const index = history.findIndex((item) => item.id === id);
    const previous = index === -1 ? null : history[index];
    const createdAt = previous?.createdAt ?? state().conversation?.created_at ?? new Date().toISOString();
    const entry = {
      id,
      title: title ?? previous?.title ?? DEFAULT_TITLE,
      createdAt,
      lastUsedAt: lastUsedAt ?? previous?.lastUsedAt ?? createdAt,
      unavailable: false,
    };
    if (index === -1) history.unshift(entry);
    else history[index] = entry;
    history.sort((left, right) => Date.parse(right.lastUsedAt) - Date.parse(left.lastUsedAt));
    commit({ history });
    schedulePersist();
  }

  function markUnavailable(id) {
    if (!id) return;
    commit({
      history: state().history.map((item) =>
        item.id === id ? { ...item, unavailable: true } : item,
      ),
    });
    schedulePersist();
  }

  // ------------------------------------------------------------- submission

  /** Queue a user message. One user action = one Idempotency-Key, reused on retry. */
  function sendMessage(text, attachmentIds = []) {
    const message = String(text ?? "").trim();
    if (!message || !state().ready || state().navigating || !state().conversationId) return false;
    const item = {
      key: newOperationKey(), message, attachmentIds: [...attachmentIds],
      createdAt: new Date().toISOString(), unconfirmed: false,
    };
    const { identity, conversationId } = state();
    if (!storage.saveMessageSubmission(identity, conversationId, item)) {
      note("error", "无法保存提交记录，消息未发送。请检查浏览器存储权限或剩余空间后重试。");
      return false;
    }
    commit({ pending: [...state().pending, item], banner: null });
    void sendMessageSubmission(item, generation);
    return true;
  }

  function loadMessageSubmissions() {
    const { identity, conversationId } = state();
    const recovered = storage.loadMessageSubmissions(identity, conversationId)
      .map((item) => ({ ...item, unconfirmed: true }));
    commit({ pending: recovered });
    return recovered;
  }

  function forgetMessageSubmission(key) {
    const { identity, conversationId, pending } = state();
    storage.removeMessageSubmission(identity, conversationId, key);
    commit({ pending: pending.filter((item) => item.key !== key) });
  }

  function updateMessageSubmission(item) {
    const { identity, conversationId, pending } = state();
    storage.saveMessageSubmission(identity, conversationId, item);
    commit({ pending: pending.map((entry) => entry.key === item.key ? item : entry) });
  }

  async function resolveMessageSubmissions(token, pending) {
    const { conversationId } = state();
    let confirmed;
    try {
      for (let offset = 0; offset < pending.length; offset += 50) {
        const keys = pending.slice(offset, offset + 50).map((item) => item.key);
        const receipts = await api.resolveMessages(conversationId, keys);
        if (token !== generation) return;
        for (const receipt of receipts) {
          const item = state().pending.find((entry) => entry.key === receipt.key);
          if (!item) continue;
          if (receipt.state === "submitted") {
            forgetMessageSubmission(item.key);
            confirmed = receipt;
          }
        }
      }
      if (pending.length && token === generation) {
        await refreshMessages(token);
        if (token === generation && confirmed) {
          await followSubmission(token, confirmed.message_id);
        }
      }
    } catch (error) {
      if (token === generation) note("error", `核实提交失败：${error.message}`);
    }
  }

  async function sendMessageSubmission(item, token) {
    const { identity, conversationId } = state();
    const current = () => token === generation && identity === state().identity
      && conversationId === state().conversationId && state().pending.some((entry) => entry.key === item.key);
    let receipt;
    try {
      receipt = await api.submitMessage({
        conversationId, message: item.message,
        attachmentIds: item.attachmentIds, idempotencyKey: item.key,
      });
    } catch (error) {
      if (!current()) return;
      if (error.isNetwork || error.status === 408 || error.status >= 500) {
        updateMessageSubmission({ ...item, unconfirmed: true });
        note("error", "提交尚未确认，可用原幂等键手动重试。");
      } else {
        forgetMessageSubmission(item.key);
        hooks.onRestoreDraft?.(item.message, item.attachmentIds, error.fileIds, true);
        note("error", `提交失败：${error.message}`);
      }
      return;
    }
    if (!current()) return;
    forgetMessageSubmission(item.key);
    await followSubmission(token, receipt?.message_id);
  }

  async function followSubmission(token, submittedMessageId) {
    submissionVersion++;
    if (!stream?.isActive() && !state().stream.paused) {
      startStreamIfNeeded({ submitted: true });
      return;
    }
    await syncConversation(token, { submittedMessageId });
  }

  async function refreshReferencedMessages(token, ids) {
    await refreshMessages(token);
    if (token === generation && ids.some((id) => id && !state().messages.some((message) => message.id === id))) {
      await refreshMessages(token);
    }
  }

  async function syncConversation(token = generation, {
    submittedMessageId = null, streamSnapshot = null,
  } = {}) {
    if (token !== generation || !state().conversationId) return;
    let snapshot;
    try {
      // Status describes a committed snapshot. Read the transcript afterwards so
      // a finished Run and its durable answer are visible together.
      snapshot = await refreshChatStatus(token, streamSnapshot);
      if (!snapshot || token !== generation || snapshot.request !== statusRequest) return;
      await refreshReferencedMessages(token, [snapshot.messageId, submittedMessageId]);
    } catch (error) {
      if (token === generation) note("error", `同步会话失败：${error.message}`);
    } finally {
      if (token === generation && snapshot?.request === statusRequest) startStreamIfNeeded();
    }
  }

  async function restoreUnexecuted(runId) {
    const token = generation;
    try {
      await refreshMessages(token);
      if (token !== generation) return;
      const inputs = state().messages.filter((item) => item.run_id === runId && item.input_state === "unexecuted");
      if (!inputs.length) return;
      const unavailable = inputs.flatMap((item) => item.unavailable_attachment_ids ?? []);
      const attachments = inputs.flatMap((item) => item.attachment_ids ?? []);
      hooks.onRestoreDraft?.(inputs.map((item) => item.content).join("\n\n"),
        [...attachments, ...unavailable], unavailable, true);
    } catch (error) {
      if (token === generation) note("error", `恢复草稿失败：${error.message}`);
    }
  }

  function retryPending(key) {
    const item = state().pending.find((entry) => entry.key === key);
    if (!state().ready || state().navigating || !item?.unconfirmed) return;
    updateMessageSubmission({ ...item, unconfirmed: false });
    void sendMessageSubmission(item, generation);
  }

  function discardPending(key) {
    forgetMessageSubmission(key);
    note("info", "已丢弃未确认的提交。");
    schedulePersist();
  }

  // ------------------------------------------------------------------- stream

  function streamState(partial) {
    patchStream({ error: null, ...partial });
  }

  function ensureStream() {
    if (stream) return stream;
    const token = generation;
    const { identity, conversationId } = state();
    const current = () => token === generation && stream === bound
      && identity === state().identity && conversationId === state().conversationId;
    const options = {
      api,
      verifySubscription: hooks.verifySubscription,
      autoReconnect: config.stream.autoReconnect,
      reconnectDelaysMs: config.stream.reconnectDelaysMs,
    };
    let openedAtSubmission = submissionVersion;
    const bound = createConversationStream({
      ...options,
      onStatus(info) {
        if (!current()) return;
        if (["connecting", "reconnecting"].includes(info.status)) openedAtSubmission = submissionVersion;
        if (info.upgradeRequired) note("info", "请刷新页面以更新实时对话协议。草稿将保留。");
        const degraded = info.inaccessible ? false : ["ended", "error"].includes(info.status);
        streamState(degraded || info.inaccessible ? { ...info, degraded } : info);
        if (info.idle && openedAtSubmission !== submissionVersion) void syncConversation();
      },
      onEvent(event) {
        if (current()) handleConversationEvent(event);
      },
    });
    stream = bound;
    return stream;
  }

  function startStreamIfNeeded({ submitted = false } = {}) {
    if (!state().ready || state().stream.paused) return;
    const target = getRun(state().runs, state().activeRunId);
    if (!submitted && (!target || isTerminal(target.state))) return;
    const active = ensureStream();
    if (active.isActive() || (active.isReconnecting() && !submitted)) return;
    active.start({ conversationId: state().conversationId });
  }

  function handleConversationEvent(event) {
    if (event.type === "conversation.idle") return;
    if (["stream.unavailable", "stream.available"].includes(event.type)) {
      patchStream({ statusUnavailable: event.type === "stream.unavailable" });
      return;
    }
    if (event.type === "stream.degraded") {
      patchStream({ degraded: true });
      return;
    }
    if (event.type !== "conversation.snapshot") {
      handleEvent(event);
      return;
    }
    const status = event.data;
    const baseline = status.baseline;
    let runs = state().runs;
    for (const payload of status.active_runs) {
      const current = getRun(runs, payload.id);
      if (isTerminal(current?.state) || (current?.state === "running" && payload.state === "queued")) continue;
      const record = current ?? createRunRecord({ id: payload.id, submittedAt: payload.created_at });
      const next = reconcileRunRecord({ ...record, unreachable: false }, payload);
      if (baseline?.run_id === payload.id) {
        const stats = baseline.context_stats;
        const keepPrefix = baseline.retain_prefix && current?.streamGeneration === baseline.generation
          && current.draft?.startsWith(baseline.text);
        const activeStep = status.status_only && keepPrefix ? current.activeStep : baseline.active_step;
        const draft = keepPrefix ? current.draft : baseline.text;
        Object.assign(next, {
          draft,
          cursor: baseline.pg_seq ?? record.cursor,
          streamGeneration: baseline.generation,
          activeStep,
          contextStats: status.status_only && keepPrefix ? current.contextStats
            : stats ? { ...stats.data, seq: stats.pg_seq ?? stats.seq, ts: stats.ts } : null,
          phase: basePhase({ ...baseline, text: draft, active_step: activeStep }, payload.state),
        });
      }
      runs = current ? runs.map((run) => run.id === payload.id ? next : run) : [...runs, next];
    }
    commit({ runs, streamRunId: status.stream_run_id });
    patchStream({ degraded: status.degraded, statusUnavailable: false,
      runId: status.stream_run_id, cursor: baseline?.stream_id ?? 0 });
    for (const id of status.pending_proposal_ids ?? []) hooks.onTaskProposal?.(id, state().conversationId);
    if (!status.status_only) void syncConversation(generation, { streamSnapshot: status });
  }

  function basePhase(baseline, state) {
    if (baseline.active_step?.kind === "tool") return toolPhase(baseline.active_step.tool);
    return baseline.text ? "generating" : state;
  }

  function handleEvent(event) {
    if (event.type === "task.proposed" && typeof event.data?.proposal_id === "string") {
      hooks.onTaskProposal?.(event.data.proposal_id, state().conversationId);
    }
    const current = getRun(state().runs, event.run_id);
    if (event.type !== "run.finished" && isTerminal(current?.state)) return;
    const activeStep = current?.activeStep;
    const runs = applyEvent(state().runs, event);
    const record = getRun(runs, event.run_id);
    const events = [
      {
        seq: event.stream_id ?? event.pg_seq,
        type: event.type,
        ts: event.ts ?? null,
        runId: event.run_id,
        summary: eventSummary(event, activeStep),
      },
      ...state().events,
    ].slice(0, config.debug.maxEventLog);
    commit({ runs, events });
    // The status line must show where the cursor actually is, not where it was
    // when the connection was last (re)opened.
    if (state().stream.runId === event.run_id && (event.stream_id ?? event.pg_seq) !== undefined) {
      patchStream({ cursor: event.stream_id ?? event.pg_seq });
    }
    schedulePersist();
    if (record && event.type === "run.finished") void finalizeRun(event.data?.message_id);
    else if (event.type === "inputs.applied") void refreshMessages(generation).catch(() => {});
  }

  async function finalizeRun(finishedMessageId) {
    const token = generation;
    try {
      await refreshReferencedMessages(token, [finishedMessageId]);
      if (token === generation) void refreshHistory();
    } catch (error) {
      if (token === generation) note("error", `读取消息失败：${error.message}`);
    }
  }

  async function discoverScheduledRuns(plans) {
    const token = generation;
    const conversationId = state().conversationId;
    const answered = new Set(state().messages.filter((item) => item.role === "assistant").map((item) => item.run_id));
    let shouldRefresh = false;
    for (const plan of plans) {
      const latest = plan.latest_run;
      if (plan.conversation_id !== conversationId || !latest || answered.has(latest.id)) continue;
      if (latest.state === "succeeded") shouldRefresh = true;
      if (getRun(state().runs, latest.id)) continue;
      const payload = await api.getRun(latest.id);
      if (token !== generation) return;
      if (payload.conversation_id !== conversationId || getRun(state().runs, latest.id)) continue;
      const record = reconcileRunRecord(createRunRecord({
        id: latest.id, state: payload.state, submittedAt: payload.created_at,
      }), payload);
      commit({ runs: upsertRun(state().runs, record) });
      schedulePersist();
    }
    if (shouldRefresh) await refreshMessages(token);
    if (token === generation) startStreamIfNeeded();
  }

  function pauseStream(message = "已断开 SSE。") {
    patchStream({ paused: true });
    stream?.pause();
    note("info", `${message} 任务仍在执行，续读时将重新同步会话。`);
  }

  function resumeStream() {
    patchStream({ paused: false });
    note(null, null);
    void syncConversation();
  }

  // ------------------------------------------------------------ conversation

  async function newConversation() {
    if (state().conversationId) persist();
    await init({ createNew: true });
  }

  async function deleteConversation(id) {
    const { identity } = state();
    const key = conversationKey(identity, id);
    if (deletions.has(key) || deletedConversations.has(key)) return false;
    deletions.add(key);
    try {
      await api.deleteConversation(id);
    } catch (error) {
      if (state().identity === identity) {
        note("error", error.code === "conversation_has_active_runs"
          ? "会话仍有任务正在排队或执行，请等待结束后再删除。"
          : `删除会话失败：${error.message}`);
      }
      return false;
    } finally {
      deletions.delete(key);
    }
    deletedConversations.add(key);
    storage.removeConversation(identity, id);
    if (state().identity !== identity) return true;
    const history = state().history.filter((entry) => entry.id !== id);
    if (state().conversationId !== id) {
      if (state().navigating === id) {
        navigation++;
        commit({ navigating: null });
      }
      commit({ history });
      persist();
      if (state().ready && state().conversationId) {
        await refreshMessages(generation).catch(() => {});
      }
      return true;
    }
    ++generation;
    cancelPersist();
    stream?.stop();
    stream = null;
    commit({ ...emptyState(identity), history, ready: true });
    hooks.onDiscardDraft?.();
    persist();
    const next = history.find((item) => !item.unavailable);
    if (next) await adoptConversation(next.id);
    return true;
  }

  /** Adopt a Conversation by id — the multi-tenant isolation check made visible. */
  async function adoptConversation(conversationId) {
    const id = String(conversationId ?? "").trim();
    if (!id || wasDeleted(state().identity, id)) return false;
    const request = ++navigation;
    if (id === state().conversationId && state().ready) {
      if (state().navigating) commit({ navigating: null });
      return true;
    }
    let token = generation;
    commit({ navigating: id });
    try {
      const conversation = await api.getConversation(id);
      if (request !== navigation || token !== generation || wasDeleted(state().identity, id)) return false;
      if (conversation.id !== id) throw new Error("返回的会话与请求不匹配");
      if (state().conversationId) persist();
      const saved = storage.loadConversationState(state().identity, id);
      token = ++generation;
      cancelPersist();
      stream?.stop();
      stream = null;
      commit({
        navigating: null,
        conversation,
        conversationId: conversation.id,
        messages: [],
        runs: saved?.runs ?? [],
        pending: [],
        events: [],
        banner: null,
        ready: true,
        streamRunId: null,
        stream: { ...emptyState(state().identity).stream, paused: state().stream.paused },
      });
      const recovered = loadMessageSubmissions();
      remember({ id: conversation.id });
      persist();
      await refreshMessages(token);
      if (token !== generation) return false;
      await reconcileRuns(token);
      if (token !== generation) return false;
      await resolveMessageSubmissions(token, recovered);
      if (token !== generation) return false;
      startStreamIfNeeded();
      return request === navigation;
    } catch (error) {
      if (request !== navigation || token !== generation) return false;
      if (error instanceof ApiError && error.isNotFound) {
        markUnavailable(id);
        note("error", `身份 ${state().identity} 读不到会话 ${id}：不存在或属于其他租户/用户。`);
      } else {
        handleFatal(error);
      }
      return false;
    } finally {
      if (request === navigation && token === generation && state().navigating) {
        commit({ navigating: null });
      }
    }
  }

  /** Resume a Run by id after a reload, using the locally stored cursor. */
  async function adoptRun(runId) {
    const id = String(runId ?? "").trim();
    if (!id || state().navigating) return;
    const request = navigation;
    let token = generation;
    try {
      const payload = await api.getRun(id);
      if (token !== generation || request !== navigation) return;
      if (payload.conversation_id && payload.conversation_id !== state().conversationId) {
        if (!await adoptConversation(payload.conversation_id)) return;
        token = generation;
        if (state().conversationId !== payload.conversation_id) return;
      }
      const known = getRun(state().runs, id);
      const record = known
        ? reconcileRunRecord(known, payload)
        : reconcileRunRecord(
            createRunRecord({ id, state: payload.state, submittedAt: payload.created_at }),
            payload,
          );
      commit({ runs: upsertRun(state().runs, record) });
      schedulePersist();
      note("info", isTerminal(payload.state)
        ? `Run ${id} 已处于终态 ${payload.state}。`
        : `正在同步 Run ${id} 所在的会话。`);
      if (isTerminal(payload.state)) {
        await syncConversation(token);
      } else {
        await followSubmission(token);
      }
    } catch (error) {
      if (token !== generation) return;
      if (error instanceof ApiError && error.isNotFound) {
        note("error", `身份 ${state().identity} 读不到 Run ${id}：不存在或属于其他租户/用户。`);
      } else {
        handleFatal(error);
      }
    }
  }

  function clearEvents() {
    commit({ events: [] });
  }

  function dismissBanner() {
    note(null, null);
  }

  return {
    init,
    sendMessage,
    retryPending,
    discardPending,
    cancelRun,
    pauseStream,
    resumeStream,
    syncConversation,
    restoreUnexecuted,
    clearIdentity,
    newConversation,
    deleteConversation,
    adoptConversation,
    openConversation: (id) => adoptConversation(id),
    adoptRun,
    discoverScheduledRuns,
    refreshTaskRuns,
    refreshHistory,
    clearEvents,
    dismissBanner,
    activeRuns: () => activeRuns(state().runs),
  };
}
