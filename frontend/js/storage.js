/**
 * Per-identity persistence in localStorage.
 *
 * Only what is needed to survive a reload: the current Conversation, the Run
 * records we still care about (cursor, draft, error, state) and submissions that
 * were never acknowledged. The backend remains the source of truth; everything
 * here is a cache that degrades to "start fresh" when unavailable.
 */

import { sanitizeRuns, sanitizePending } from "./runs.js?v=15";
import { attachmentIds } from "./files.js";

export function createStorage({ keys, config, onError } = {}) {
  const report = (error) => {
    if (onError) onError(error);
  };

  const read = (key) => {
    try {
      return localStorage.getItem(key);
    } catch (error) {
      report(error);
      return null;
    }
  };

  const write = (key, value) => {
    try {
      localStorage.setItem(key, value);
      return true;
    } catch (error) {
      report(error);
      return false;
    }
  };

  const remove = (key) => {
    try {
      localStorage.removeItem(key);
    } catch (error) {
      report(error);
    }
  };

  /** Versioned so a schema change cannot feed stale records into new code. */
  function loadConversationState(identity, conversationId) {
    const key = conversationId ? keys.conversationRecord(identity, conversationId) : keys.conversationState(identity);
    const raw = read(key);
    if (!raw) return null;
    let parsed;
    try {
      parsed = JSON.parse(raw);
    } catch {
      remove(key);
      return null;
    }
    if (!parsed || parsed.version !== config.storageVersion) {
      remove(key);
      return null;
    }
    return {
      conversationId: typeof parsed.conversationId === "string" ? parsed.conversationId : null,
      runs: sanitizeRuns(parsed.runs ?? []).slice(-config.session.maxStoredRuns),
    };
  }

  function saveConversationState(identity, state) {
    // Succeeded runs need no local record: their assistant message is durable.
    const runs = sanitizeRuns(state.runs ?? [])
      .filter((run) => !(run.state === "succeeded" && !run.draft && !run.artifacts.length))
      .slice(-config.session.maxStoredRuns);
    const payload = {
      version: config.storageVersion,
      conversationId: state.conversationId ?? null,
      runs,
      savedAt: new Date().toISOString(),
    };
    const serialized = JSON.stringify(payload);
    write(keys.conversationState(identity), serialized);
    if (payload.conversationId) {
      const key = keys.conversationRecord(identity, payload.conversationId);
      if (runs.length) write(key, serialized);
      else remove(key);
    }
  }

  function clearConversationState(identity) {
    remove(keys.conversationState(identity));
  }

  const pendingPrefix = (identity, id) => `${keys.conversationRecord(identity, id)}:message:`;
  const pendingKey = (identity, id, key) => pendingPrefix(identity, id) + encodeURIComponent(key);

  function loadMessageSubmissions(identity, id) {
    try {
      return sanitizePending(Object.keys(localStorage).filter((key) => key.startsWith(pendingPrefix(identity, id)))
        .flatMap((key) => {
          try { return [JSON.parse(read(key))]; } catch { return []; }
        })).sort((left, right) => left.createdAt.localeCompare(right.createdAt));
    } catch (error) {
      report(error);
      return [];
    }
  }

  function saveMessageSubmission(identity, id, item) {
    return write(pendingKey(identity, id, item.key), JSON.stringify(item));
  }

  function removeMessageSubmission(identity, id, key) {
    remove(pendingKey(identity, id, key));
  }

  /** Cache the recent server summaries while the next list request is in flight. */
  function loadHistory(identity) {
    const raw = read(keys.conversations(identity));
    if (!raw) return [];
    let parsed;
    try {
      parsed = JSON.parse(raw);
    } catch {
      remove(keys.conversations(identity));
      return [];
    }
    if (!Array.isArray(parsed)) return [];
    const now = new Date().toISOString();
    return parsed
      .filter((item) => item && typeof item.id === "string" && item.id)
      .map((item) => ({
        id: item.id,
        title: typeof item.title === "string" && item.title ? item.title : "新对话",
        createdAt: typeof item.createdAt === "string" ? item.createdAt : now,
        lastUsedAt: typeof item.lastUsedAt === "string" ? item.lastUsedAt : now,
        unavailable: item.unavailable === true,
      }))
      .slice(0, config.session.historyLimit);
  }

  function saveHistory(identity, history) {
    const entries = (Array.isArray(history) ? history : []).slice(0, config.session.historyLimit);
    write(keys.conversations(identity), JSON.stringify(entries));
  }

  function removeConversation(identity, id) {
    if (loadConversationState(identity)?.conversationId === id) clearConversationState(identity);
    remove(keys.conversationRecord(identity, id));
    remove(keys.draft(identity, id));
    for (const item of loadMessageSubmissions(identity, id)) {
      removeMessageSubmission(identity, id, item.key);
    }
    saveHistory(identity, loadHistory(identity).filter((entry) => entry.id !== id));
  }

  function loadDraft(identity, id) {
    try {
      const value = JSON.parse(read(keys.draft(identity, id)));
      return {
        text: typeof value?.text === "string" ? value.text : "",
        attachments: attachmentIds(value?.attachments),
        unavailable: attachmentIds(value?.unavailable),
      };
    } catch {
      return { text: "", attachments: [] };
    }
  }

  function saveDraft(identity, id, text, attachments, unavailable = []) {
    const key = keys.draft(identity, id);
    if (text || attachments.length) write(key, JSON.stringify({ text, attachments, unavailable }));
    else remove(key);
  }

  function trimPrivate(shouldRemove) {
    try {
      for (const key of Object.keys(localStorage)) {
        if (keys.legacy(key) || (key.startsWith(keys.privateRoot) && shouldRemove(key))) remove(key);
      }
    } catch (error) {
      report(error);
    }
  }

  return {
    loadConversationState,
    saveConversationState,
    clearConversationState,
    removeConversation,
    loadHistory,
    saveHistory,
    loadMessageSubmissions, saveMessageSubmission, removeMessageSubmission,
    loadDraft, saveDraft,
    retainScope: (identity) => trimPrivate((key) => !identity || !key.startsWith(keys.scope(identity))),
    removeScope: (identity) => trimPrivate((key) => key.startsWith(keys.scope(identity))),
    loadDebugOpen: () => {
      const raw = read(keys.debugOpen);
      return raw === null ? null : raw === "true";
    },
    saveDebugOpen: (open) => write(keys.debugOpen, open ? "true" : "false"),
    /** The remembered desktop preference for the conversation column. */
    loadSidebarOpen: () => {
      const raw = read(keys.sidebarOpen);
      return raw === null ? null : raw === "true";
    },
    saveSidebarOpen: (open) => write(keys.sidebarOpen, open ? "true" : "false"),
  };
}
