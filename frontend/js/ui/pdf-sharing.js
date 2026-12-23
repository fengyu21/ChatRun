import { button, element, setStatus } from "./panel.js?v=3";

export function createPdfSharing(api) {
  const byId = (id) => document.getElementById(id);
  const dialog = byId("file-sharing");
  const fields = byId("file-sharing-fields");
  const form = byId("file-share-member");
  const query = form.elements.query;
  const select = form.elements.member;
  const results = byId("file-sharing-grants");
  const status = byId("file-sharing-status");
  const shareTeam = byId("file-share-team");
  const restore = byId("file-restore-private");
  let active = null;
  let search = null;
  let debounce = null;

  function closed() {
    active = null;
    search?.abort();
    clearTimeout(debounce);
  }

  function reset() {
    closed();
    if (dialog.open) dialog.close();
  }

  async function refresh(state) {
    const grants = await api.listFileGrants(state.file.id);
    if (state !== active) return;
    shareTeam.disabled = grants.some((grant) => grant.kind === "tenant");
    restore.disabled = grants.length === 0;
    results.replaceChildren(...grants.map((grant) => {
      const label = grant.kind === "tenant" ? "整个团队" : grant.username ?? grant.recipient_user_id;
      const row = element("div", "resource-card");
      const revoke = button("撤回", () => void mutate((id) => api.revokeFileGrant(id, grant.id)));
      revoke.setAttribute("aria-label", `撤回 ${label}`);
      row.append(element("span", "resource-name", label), revoke);
      return row;
    }));
  }

  async function members(state) {
    search?.abort();
    const controller = new AbortController();
    search = controller;
    try {
      const choices = await api.listTeamMembers(query.value, controller.signal);
      if (active !== state || controller.signal.aborted) return;
      const previous = select.value;
      const placeholder = element("option", "", choices.length ? "选择成员" : "没有匹配的成员");
      placeholder.value = "";
      select.replaceChildren(placeholder, ...choices.map(({ user_id, username }) => {
        const option = element("option", "", username);
        option.value = user_id;
        return option;
      }));
      select.value = choices.some((member) => member.user_id === previous) ? previous : "";
    } catch (error) {
      if (active === state && !controller.signal.aborted) setStatus(status, error.message, true);
    }
  }

  async function mutate(operation) {
    const state = active;
    if (!state || fields.disabled) return;
    fields.disabled = true;
    setStatus(status);
    try {
      await operation(state.file.id);
      if (active !== state) return;
      await refresh(state);
    } catch (error) {
      if (active === state) setStatus(status, error.message, true);
    } finally {
      if (active === state) fields.disabled = false;
    }
  }

  async function open(file) {
    reset();
    const state = { file };
    active = state;
    byId("file-sharing-name").textContent = file.name;
    form.reset();
    select.replaceChildren();
    results.replaceChildren();
    fields.disabled = true;
    setStatus(status, "正在读取共享设置…");
    dialog.showModal();
    try {
      await refresh(state);
      if (active !== state) return;
      setStatus(status);
      fields.disabled = false;
      void members(state);
    } catch (error) {
      if (active === state) setStatus(status, error.message, true);
    }
  }

  query.addEventListener("input", () => {
    clearTimeout(debounce);
    search?.abort();
    select.replaceChildren();
    const state = active;
    debounce = setTimeout(() => { if (state && active === state) void members(state); }, 180);
  });
  form.addEventListener("submit", (event) => {
    event.preventDefault();
    const recipient_user_id = select.value;
    if (recipient_user_id) void mutate((id) => api.grantFile(id, { kind: "member", recipient_user_id }));
  });
  shareTeam.addEventListener("click", () => void mutate((id) => api.grantFile(id, { kind: "tenant" })));
  restore.addEventListener("click", () => void mutate(api.restorePrivateFile));
  dialog.addEventListener("close", () => { if (!dialog.open) closed(); });

  return { open, reset };
}
