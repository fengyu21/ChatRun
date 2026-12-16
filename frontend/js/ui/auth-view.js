import { identityScope } from "../config.js?v=6";
import { setStatus } from "./panel.js?v=3";

export function createAuthView({ api, signalKey, getPrincipal, onClear, onReady }) {
  const byId = (id) => document.getElementById(id);
  const shell = byId("auth-shell");
  const app = byId("app");
  const form = byId("auth-form");
  const credentials = form.elements;
  const submit = byId("auth-submit");
  const mode = byId("auth-mode");
  const status = byId("auth-status");
  const retry = byId("auth-retry");
  const tenant = byId("tenant-select");
  const accountStatus = byId("account-status");
  const logout = byId("auth-logout");
  let registering = false;
  let revision = 0;
  let saving = false;

  function controls() {
    submit.disabled = mode.disabled = credentials.username.disabled = credentials.password.disabled = saving;
    tenant.disabled = logout.disabled = saving;
  }

  function showForm(register, message = "", error = false) {
    registering = register;
    byId("auth-title").textContent = submit.textContent = register ? "注册" : "登录";
    mode.textContent = register ? "返回登录" : "注册";
    credentials.password.autocomplete = register ? "new-password" : "current-password";
    credentials.password.minLength = register ? 8 : 1;
    credentials.password.value = "";
    form.hidden = false;
    retry.hidden = true;
    setStatus(status, message, error);
  }

  function clear(purgeAll = false) {
    onClear(purgeAll);
    app.hidden = true;
    shell.hidden = false;
    credentials.password.value = "";
    byId("account-name").textContent = "";
    tenant.replaceChildren();
    setStatus(accountStatus);
  }

  function apply(view) {
    if (identityScope(view) !== identityScope(getPrincipal())) {
      if (getPrincipal()) clear();
      onReady(view);
    }
    byId("account-name").textContent = view.username;
    tenant.replaceChildren(...view.tenants.map((item) => new Option(item.name, item.id)));
    tenant.value = view.tenant_id;
    byId("tenant-field").hidden = view.tenants.length < 2;
    credentials.username.value = credentials.password.value = "";
    shell.hidden = true;
    app.hidden = false;
  }

  async function refresh({ invalidate = false } = {}) {
    if (saving && !invalidate) return;
    const current = ++revision;
    if (invalidate) {
      saving = false;
      controls();
      clear();
      form.hidden = true;
      setStatus(status, "正在检查登录状态…");
    }
    try {
      const view = await api.me();
      if (current === revision) apply(view);
    } catch (error) {
      if (current !== revision) return;
      if (error.isUnauthorized) {
        clear(true);
        showForm(false);
      } else if (!getPrincipal()) {
        setStatus(status, error.message, true);
        retry.hidden = false;
      } else {
        setStatus(accountStatus, error.message, true);
      }
    }
  }

  function notifyTabs() {
    try { localStorage.setItem(signalKey, crypto.randomUUID()); } catch { /* optional browser storage */ }
  }

  async function change(operation, action, onError) {
    if (saving) return;
    const current = ++revision;
    saving = true;
    controls();
    try {
      const result = await operation();
      if (current === revision) action(result);
    } catch (error) {
      if (current === revision) onError(error);
    } finally {
      if (current === revision) {
        saving = false;
        controls();
      }
    }
  }

  form.addEventListener("submit", (event) => {
    event.preventDefault();
    const body = { username: credentials.username.value, password: credentials.password.value };
    const register = registering;
    void change(() => register ? api.register(body) : api.login(body), (view) => {
      if (register) showForm(false, "注册成功，请登录。");
      else {
        clear();
        apply(view);
        notifyTabs();
      }
    }, (error) => {
      credentials.password.value = "";
      const message = error.isUnauthorized ? "用户名或密码错误。" : error.message;
      setStatus(status, message, true);
    });
  });
  mode.addEventListener("click", () => showForm(!registering));
  retry.addEventListener("click", () => void refresh());
  logout.addEventListener("click", () => void change(() => api.logout(), () => {
    clear(true);
    showForm(false);
    notifyTabs();
  }, (error) => setStatus(accountStatus, `退出失败，可以重试。${error.message}`, true)));
  tenant.addEventListener("change", () => void change(() => api.selectTenant(tenant.value), (view) => {
    apply(view);
    setStatus(accountStatus);
    notifyTabs();
  }, (error) => {
    tenant.value = getPrincipal()?.tenant_id ?? "";
    setStatus(accountStatus, error.message, true);
    if (error.isUnauthorized || error.code === "identity_changed") queueMicrotask(() => void refresh());
  }));
  window.addEventListener("storage", (event) => {
    if (event.key === signalKey) void refresh({ invalidate: true });
  });
  document.addEventListener("visibilitychange", () => {
    if (!document.hidden && getPrincipal()) void refresh();
  });

  return {
    refresh,
    async verifySubscription(signal) {
      const principal = getPrincipal();
      if (!principal) return false;
      try {
        const view = await api.me(signal);
        if (signal.aborted || getPrincipal() !== principal) return false;
        if (identityScope(view) === identityScope(principal)) return true;
        apply(view);
        return false;
      } catch (error) {
        if (!error.isUnauthorized) throw error;
        if (!signal.aborted && getPrincipal() === principal) {
          clear(true);
          showForm(false);
        }
        return false;
      }
    },
  };
}
