/**
 * HTTP、上传、下载和 SSE 共用一个 API 地址与身份来源。
 *
 * 写入携带页面看到的身份，实际身份由同源 Cookie 决定。
 */

export class ApiError extends Error {
  constructor(message, { status = 0, code = null, detail = null, cause = null, fileIds = [] } = {}) {
    super(message);
    this.name = "ApiError";
    this.status = status;
    this.code = code;
    this.detail = detail;
    this.fileIds = fileIds;
    if (cause) this.cause = cause;
  }

  get isNetwork() {
    return this.status === 0;
  }

  get isUnauthorized() {
    return this.status === 401;
  }

  get isNotFound() {
    return this.status === 404;
  }

  get isConflict() {
    return this.status === 409;
  }
}

export function createApi({ baseUrl, getPrincipal = () => null, onIdentityProblem, timeoutMs = 20000 }) {
  let scope = new AbortController();
  async function request(
    path,
    { method = "GET", body, form, headers = {}, signal, json = true, blob = false, timeoutMs: perRequestTimeout } = {},
  ) {
    const business = !path.startsWith("/auth/");
    const principal = getPrincipal();
    const finalHeaders = { ...headers };
    if (principal && (business || path === "/auth/tenant")) {
      finalHeaders["X-Expected-Tenant"] = principal.tenant_id;
      finalHeaders["X-Expected-User"] = principal.user_id;
    }
    const requestSignal = business ? (signal ? AbortSignal.any([signal, scope.signal]) : scope.signal) : signal;
    let payload = form;
    if (body !== undefined) {
      finalHeaders["Content-Type"] = "application/json";
      payload = JSON.stringify(body);
    }
    // A streaming reader passes timeoutMs: 0: an event stream is not a request.
    const effectiveTimeout = perRequestTimeout ?? timeoutMs;
    const timeout = effectiveTimeout === 0 ? { signal: requestSignal, done() {} } : createTimeout(effectiveTimeout, requestSignal);
    try {
      const response = await fetch(`${baseUrl}${path}`, {
        method,
        headers: finalHeaders,
        body: payload,
        signal: timeout.signal,
        credentials: "same-origin",
        cache: "no-store",
      });
      requestSignal?.throwIfAborted();
      if (!response.ok) {
        const error = await responseError(response);
        requestSignal?.throwIfAborted();
        if (business && (error.isUnauthorized || error.code === "identity_changed")) onIdentityProblem?.(error);
        throw error;
      }
      if (blob) {
        const result = await response.blob();
        requestSignal?.throwIfAborted();
        return result;
      }
      if (!json) return response;
      if (response.status === 204) return null;
      try {
        const result = await response.json();
        requestSignal?.throwIfAborted();
        return result;
      } catch (error) {
        if (error?.name !== "SyntaxError" || method !== "GET") throw error;
        throw new ApiError("服务器返回的内容不是预期的 JSON", { status: response.status, cause: error });
      }
    } catch (error) {
      if (error instanceof ApiError) throw error;
      if (error?.name === "AbortError") {
        if (requestSignal?.aborted) throw error;
        throw new ApiError(`请求超时（${effectiveTimeout}ms）：${method} ${path}`, { cause: error });
      }
      throw new ApiError(`无法连接后端 ${baseUrl}（${error?.message ?? error}）`, { cause: error });
    } finally {
      timeout.done();
    }
  }

  return {
    baseUrl,
    invalidate() {
      scope.abort();
      scope = new AbortController();
    },
    register: (body, signal) => request("/auth/register", { method: "POST", body, signal, json: false }),
    login: (body, signal) => request("/auth/login", { method: "POST", body, signal }),
    me: (signal) => request("/auth/me", { signal }),
    selectTenant: (tenant_id, signal) => request("/auth/tenant", { method: "POST", body: { tenant_id }, signal }),
    logout: (signal) => request("/auth/logout", { method: "POST", signal }),
    createTeam: (name) => request("/teams", { method: "POST", body: { name } }),
    currentTeam: () => request("/teams/current"),
    listTeamMembers: async (q = "", signal) => requireList(await request(`/teams/current/members?${new URLSearchParams({ q })}`, { signal }), "members"),
    inviteTeamMember: (username) => request("/teams/current/invitations", { method: "POST", body: { username } }),
    listTeamInvitations: async () => requireList(await request("/team-invitations"), "invitations"),
    acceptTeamInvitation: (id) => request(`/team-invitations/${encodeURIComponent(id)}/accept`, { method: "POST" }),
    listConversations: async () => requireList(await request("/conversations"), "conversations"),
    /** POST /conversations */
    createConversation: async () => requireChat(await request("/conversations", { method: "POST", body: {} })),
    /** GET /conversations/{id} — also the ownership check for a stored conversation. */
    getConversation: async (conversationId) =>
      requireChat(await request(`/conversations/${encodeURIComponent(conversationId)}`)),
    deleteConversation: (id) => request(`/conversations/${encodeURIComponent(id)}`, { method: "DELETE" }),
    /** GET /conversations/{id}/messages */
    listMessages: async (conversationId) => {
      const messages = [];
      const cursors = new Set();
      const query = new URLSearchParams({ limit: 100 });
      for (;;) {
        const payload = await request(`/conversations/${encodeURIComponent(conversationId)}/messages?${query}`);
        const page = requireList(payload, "messages");
        messages.push(...page);
        const after = payload.next_after;
        if (after == null) return messages;
        if (!after || after !== page.at(-1)?.id || cursors.has(after)) {
          throw new ApiError("Invalid message cursor", { status: 200 });
        }
        cursors.add(after);
        query.set("after", after);
      }
    },
    conversationStatus: (id) => request(`/conversations/${encodeURIComponent(id)}/status`),
    submitMessage: ({ conversationId, message, attachmentIds, idempotencyKey }) =>
      request(`/conversations/${encodeURIComponent(conversationId)}/messages`, {
        method: "POST", body: { message, attachment_ids: attachmentIds },
        headers: { "Idempotency-Key": idempotencyKey },
      }),
    resolveMessages: async (id, keys) => requireList(await request(
      `/conversations/${encodeURIComponent(id)}/messages/resolve`, { method: "POST", body: { keys } },
    ), "receipts"),
    /** GET /runs/{id} */
    getRun: (runId) => request(`/runs/${encodeURIComponent(runId)}`),
    listFiles: async ({ conversationId, signal } = {}) => {
      const query = conversationId ? `?conversation_id=${encodeURIComponent(conversationId)}` : "";
      const payload = await request(`/files${query}`, { signal });
      return requireList(payload, "files");
    },
    uploadFile: ({ file, sha256, idempotencyKey, signal }) => {
      const form = new FormData();
      form.append("file", new Blob([file], { type: "application/pdf" }), file.name);
      return request("/files", {
        method: "POST", form, signal, timeoutMs: 120000,
        headers: { "Idempotency-Key": idempotencyKey, "X-File-Size": String(file.size), "X-File-SHA256": sha256 },
      });
    },
    getFileContent: (id, signal) =>
      request(`/files/${encodeURIComponent(id)}/content`, { blob: true, signal, timeoutMs: 120000 }),
    listFileGrants: async (id, signal) =>
      requireList(await request(`/files/${encodeURIComponent(id)}/grants`, { signal }), "grants"),
    grantFile: (id, body) =>
      request(`/files/${encodeURIComponent(id)}/grants`, { method: "PUT", body, json: false }),
    revokeFileGrant: (id, grantId) =>
      request(`/files/${encodeURIComponent(id)}/grants/${encodeURIComponent(grantId)}`, { method: "DELETE", json: false }),
    restorePrivateFile: (id) =>
      request(`/files/${encodeURIComponent(id)}/grants`, { method: "DELETE", json: false }),
    listSchedules: async (signal) => requireList(await request("/schedules", { signal }), "schedules"),
    createSchedule: (body, idempotencyKey) =>
      request("/schedules", { method: "POST", body, headers: { "Idempotency-Key": idempotencyKey } }),
    disableSchedule: (id) =>
      request(`/schedules/${encodeURIComponent(id)}`, { method: "PATCH", body: { enabled: false } }),
    editSchedule: (id, body) => request(`/schedules/${encodeURIComponent(id)}`, { method: "PATCH", body }),
    deleteSchedule: (id) => request(`/schedules/${encodeURIComponent(id)}`, { method: "DELETE" }),
    listProposals: async (query = {}) => requireList(await request(
      `/task-proposals?${new URLSearchParams(query)}`,
    ), "proposals"),
    getProposal: (id) => request(`/task-proposals/${encodeURIComponent(id)}`),
    editProposal: (id, body) => request(`/task-proposals/${encodeURIComponent(id)}`, { method: "PATCH", body }),
    resolveProposal: (id, action, revision) => request(`/task-proposals/${encodeURIComponent(id)}/${action}`, {
      method: "POST", body: { revision },
    }),
    listTasks: async () => requireList(await request("/tasks"), "tasks"),
    getTask: (id) => request(`/tasks/${encodeURIComponent(id)}`),
    editTask: (id, body) => request(`/tasks/${encodeURIComponent(id)}`, { method: "PATCH", body }),
    listTaskRuns: async (id) => requireList(await request(
      `/conversations/${encodeURIComponent(id)}/task-runs`,
    ), "runs"),
    runTask: (id, key) => request(`/tasks/${encodeURIComponent(id)}/runs`, {
      method: "POST", headers: { "Idempotency-Key": key },
    }),
    rerunTask: (id, key) => request(`/runs/${encodeURIComponent(id)}/rerun`, {
      method: "POST", headers: { "Idempotency-Key": key },
    }),
    cancelRun: (id) => request(`/runs/${encodeURIComponent(id)}/cancel`, { method: "POST" }),
    getRunTrace: (id, signal) => request(`/runs/${encodeURIComponent(id)}/trace`, { signal }),
    fetchConversationStream: async (id, { signal, degradedRun } = {}) => {
      const query = `?stream_version=3${degradedRun ? `&degraded_run=${encodeURIComponent(degradedRun)}` : ""}`;
      const response = await request(`/conversations/${encodeURIComponent(id)}/stream${query}`, {
        signal, json: false, timeoutMs: 0, headers: { Accept: "text/event-stream" },
      });
      if (!response.body) throw new ApiError("后端未返回事件流", { status: response.status });
      return response;
    },
  };
}

function requireChat(payload) {
  if (payload?.chat_protocol !== 3 || payload.conversation_stream_version !== 3) {
    throw new ApiError("对话协议版本不兼容，请刷新页面。", {
      status: 200, code: "stream_version_unsupported",
    });
  }
  return payload;
}

function requireList(payload, name) {
  if (!Array.isArray(payload?.[name])) throw new ApiError(`服务器响应缺少 ${name} 列表`, { status: 200 });
  return payload[name];
}

async function responseError(response) {
  let payload;
  try {
    payload = await response.json();
  } catch (error) {
    if (error?.name !== "SyntaxError") throw error;
    /* non-JSON error body */
  }
  const detail = payload?.detail ?? null;
  const description = Array.isArray(detail)
    ? detail.map((item) => `${item.loc?.slice(1).join(".") ?? ""} ${item.msg ?? ""}`.trim()).join("；")
    : typeof detail === "string" ? detail : "";
  return new ApiError(`HTTP ${response.status}${description ? `: ${description}` : ""}`, {
    status: response.status, code: payload?.code ?? null, detail,
    fileIds: Array.isArray(payload?.file_ids) ? payload.file_ids : [],
  });
}

/**
 * Per-request timeout that still honours the caller's own AbortSignal.
 * Streaming requests are excluded by their callers (a stream is not a request).
 */
function createTimeout(ms, externalSignal) {
  const controller = new AbortController();
  const timer = ms > 0 ? setTimeout(() => controller.abort(), ms) : null;
  const forward = () => controller.abort();
  externalSignal?.addEventListener("abort", forward, { once: true });
  if (externalSignal?.aborted) forward();
  return {
    signal: controller.signal,
    done() {
      if (timer) clearTimeout(timer);
      externalSignal?.removeEventListener("abort", forward);
    },
  };
}
