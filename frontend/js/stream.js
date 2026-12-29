import { createSseParser, parseSsePayload } from "./sse.js";

export function createConversationStream({
  api,
  onEvent,
  onStatus,
  verifySubscription,
  autoReconnect = true,
  reconnectDelaysMs = [400, 800, 1600, 3200, 5000],
  setTimer = setTimeout,
  clearTimer = clearTimeout,
}) {
  let target = null;
  let paused = false;
  let stopped = true;
  let active = false;
  let attempt = 0;
  let controller = null;
  let timer = null;
  let status = "idle";
  let degradedRun = null;

  function emitStatus(next, extra = {}) {
    status = next;
    onStatus?.({ status: next, conversationId: target, attempt, ...extra });
  }

  function clearPendingTimer() {
    if (timer !== null) {
      clearTimer(timer);
      timer = null;
    }
  }

  function release(own) {
    if (controller === own) {
      active = false;
      controller = null;
    }
  }

  function scheduleReconnect() {
    if (!autoReconnect || paused || stopped) return;
    const delay = reconnectDelaysMs[Math.min(attempt, reconnectDelaysMs.length - 1)];
    attempt += 1;
    clearPendingTimer();
    const pending = setTimer(() => {
      if (timer !== pending) return;
      timer = null;
      void connect();
    }, delay);
    timer = pending;
  }

  async function connect() {
    if (stopped || paused || !target) return;
    controller?.abort();
    const own = new AbortController();
    controller = own;
    active = true;
    emitStatus(attempt === 0 ? "connecting" : "reconnecting");
    let ended = false, idle = false, snapshot = false, position = null;
    let streamCursor = 0;
    const controlCursors = new Map();
    let reader;

    function streamNumber(id) {
      if (typeof id !== "string" || !/^(0|[1-9]\d*)-0$/.test(id)) return NaN;
      const number = Number(id.slice(0, -2));
      return Number.isSafeInteger(number) ? number : NaN;
    }

    function acceptRealtime(event) {
      if (event.stream_id !== undefined) {
        const number = streamNumber(event.stream_id);
        if (!(number > streamCursor)) return false;
        streamCursor = number;
      }
      if (event.pg_seq === undefined) return event.stream_id !== undefined;
      if (!Number.isSafeInteger(event.pg_seq) || event.pg_seq < 1) return false;
      const type = ["step.started", "step.finished"].includes(event.type) ? "step.state" : event.type;
      const entity = event.step_id ?? event.data?.file_id ?? event.data?.proposal_id ?? event.run_id;
      const key = JSON.stringify([type, entity]);
      if (event.pg_seq <= (controlCursors.get(key) ?? 0)) return false;
      controlCursors.set(key, event.pg_seq);
      return true;
    }

    function deliverConversation(event) {
      if (event.conversation_id !== target || idle) return;
      if (event.v !== 3) {
        throw Object.assign(new Error("Unsupported conversation stream"), { code: "stream_version_unsupported" });
      }
      if (event.type === "conversation.snapshot") {
        snapshot = true;
        if (event.data.baseline?.run_id !== position?.run_id ||
            event.data.baseline?.generation !== position?.generation) controlCursors.clear();
        position = event.data.baseline;
        streamCursor = streamNumber(position?.stream_id) || 0;
        degradedRun = event.data.degraded ? position?.run_id ?? null : null;
      } else if (event.type === "conversation.idle") {
        if (!snapshot || position) throw new Error("会话流缺少空闲快照");
        idle = true;
      } else if (event.type === "stream.degraded") {
        if (event.data?.run_id && event.data.run_id === position?.run_id) degradedRun = event.data.run_id;
      } else if (!["stream.unavailable", "stream.available"].includes(event.type)) {
        if (!position || event.run_id !== position.run_id) return;
        if (event.generation !== position.generation && event.type !== "run.finished") {
          throw new Error("会话流代际已改变");
        }
        if (!acceptRealtime(event)) return;
        attempt = 0;
      }
      onEvent?.(event);
    }

    try {
      if (verifySubscription && !await verifySubscription(own.signal)) return;
      if (own.signal.aborted) return;
      const response = await api.fetchConversationStream(target, {
        signal: own.signal, ...(degradedRun && { degradedRun }),
      });
      if (own.signal.aborted) return;
      emitStatus("streaming");
      reader = response.body.getReader();
      const decoder = new TextDecoder();
      const parser = createSseParser();
      for (;;) {
        const { value, done } = await reader.read();
        if (own.signal.aborted || stopped || paused) return;
        const frames = parser.push(decoder.decode(value, { stream: !done }));
        if (done) frames.push(...parser.flush());
        // Deliver the whole chunk: the terminal frame is often the last one.
        for (const frame of frames) {
          if (own.signal.aborted) break;
          const event = parseSsePayload(frame);
          if (event) deliverConversation(event);
        }
        if (own.signal.aborted || stopped || paused) return;
        if (done || idle) break;
      }
      ended = true;
    } catch (error) {
      if (own.signal.aborted || stopped || paused) return;
      if (error?.code === "stream_version_unsupported") {
        emitStatus("closed", { upgradeRequired: true });
        return;
      }
      emitStatus("error", { error: String(error?.message ?? error) });
      if ([401, 403, 404].includes(error?.status)) {
        emitStatus("closed", { inaccessible: true });
        return;
      }
    } finally {
      if (reader) void reader.cancel().catch(() => {});
      release(own);
    }
    if (own.signal.aborted || stopped || paused) return;
    if (ended && idle) {
      emitStatus("closed", { idle });
      return;
    }
    if (ended) emitStatus("ended");
    scheduleReconnect();
  }

  return {
    get conversationId() {
      return target;
    },
    get status() {
      return status;
    },
    isActive: () => active,
    isReconnecting: () => timer !== null,
    isPaused: () => paused,

    start({ conversationId }) {
      if (target !== conversationId) degradedRun = null;
      target = conversationId;
      paused = false;
      stopped = false;
      attempt = 0;
      clearPendingTimer();
      void connect();
    },

    /** The next connection starts from a fresh conversation snapshot. */
    pause() {
      paused = true;
      clearPendingTimer();
      controller?.abort();
      active = false;
      emitStatus("paused");
    },

    resume() {
      if (!target) return;
      paused = false;
      stopped = false;
      attempt = 0;
      clearPendingTimer();
      void connect();
    },

    stop() {
      stopped = true;
      paused = false;
      clearPendingTimer();
      controller?.abort();
      active = false;
      target = null;
      degradedRun = null;
      emitStatus("idle");
    },
  };
}
