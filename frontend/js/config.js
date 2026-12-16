/**
 * Central frontend configuration.
 *
 * Everything that would otherwise be scattered through event handlers lives here:
 * 同源 API、存储键、调试开关和重连设置。
 * Override at runtime before the module loads:
 *
 *   window.P0_CONFIG = { debug: { enabled: false } };
 */

const DEFAULT_CONFIG = {
  apiBase: null,
  storagePrefix: "p0chat",
  storageVersion: 2,
  maxMessageLength: 4000,
  apiTimeoutMs: 20000,
  debug: {
    enabled: true,
    defaultOpen: true,
    showContextStats: true,
    maxEventLog: 80,
  },
  stream: {
    autoReconnect: true,
    reconnectDelaysMs: [400, 800, 1600, 3200, 5000],
  },
  session: {
    maxStoredRuns: 50,
    maxTurnsRendered: 300,
    reconcileLimit: 10,
    persistDebounceMs: 250,
    // Maximum sidebar entries in the browser cache.
    historyLimit: 30,
  },
};

function isPlainObject(value) {
  return Boolean(value) && typeof value === "object" && !Array.isArray(value);
}

/** Deep merge used for `window.P0_CONFIG` overrides; arrays replace, objects merge. */
export function mergeConfig(base, override) {
  const merged = { ...base };
  for (const [key, value] of Object.entries(override ?? {})) {
    merged[key] = isPlainObject(value) && isPlainObject(base[key])
      ? mergeConfig(base[key], value)
      : value;
  }
  return merged;
}

export function resolveConfig(host = globalThis) {
  const win = host?.window ?? host ?? {};
  const config = mergeConfig(DEFAULT_CONFIG, win.P0_CONFIG ?? {});
  config.apiBase = new URL("/api", win.location?.href ?? "http://127.0.0.1:8000").href;
  return config;
}

export const config = resolveConfig();

export function identityScope(principal) {
  return principal ? JSON.stringify([principal.user_id, principal.tenant_id]) : null;
}

/** Storage keys are derived in one place so a version bump is a one-line change. */
export function storageKeys(config) {
  const prefix = config.storagePrefix;
  const server = `${prefix}:${encodeURIComponent(config.apiBase)}`;
  const privateRoot = `${server}:v${config.storageVersion}:private:`;
  const scope = (identity) => `${privateRoot}${encodeURIComponent(identity)}:`;
  return {
    loginChange: `${server}:auth-change`,
    privateRoot,
    scope,
    legacy: (key) => key.startsWith(`${prefix}:`) && /:v1:(conversation|record|conversations):/.test(key),
    debugOpen: `${prefix}:debug-open`,
    sidebarOpen: `${prefix}:sidebar-open`,
    conversationState: (identity) => `${scope(identity)}conversation`,
    conversationRecord: (identity, id) => `${scope(identity)}record:${id}`,
    conversations: (identity) => `${scope(identity)}conversations`,
    draft: (identity, id) => `${scope(identity)}draft:${id}`,
  };
}
