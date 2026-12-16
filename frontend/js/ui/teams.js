import { button, element, setStatus } from "./panel.js?v=3";

export function createTeamsView({ api, refreshIdentity }) {
  const byId = (id) => document.getElementById(id);
  const dialog = byId("teams-dialog");
  const create = byId("team-create-form");
  const invite = byId("team-invite-form");
  const list = byId("team-invitations");
  const status = byId("teams-status");
  let identity = null;
  let generation = 0;
  let busy = false;

  function controls(disabled) {
    for (const node of dialog.querySelectorAll("input, button:not([aria-label])")) node.disabled = disabled;
  }

  async function load(token) {
    const [team, invitations] = await Promise.all([api.currentTeam(), api.listTeamInvitations()]);
    if (token !== generation || !dialog.open) return;
    invite.hidden = !team.can_invite;
    byId("team-invite-label").textContent = `邀请加入 ${team.name}`;
    list.replaceChildren(...invitations.map((item) => {
      const row = element("div", "resource-card");
      const info = element("div", "resource-card__info");
      info.append(element("strong", "resource-name", item.team_name), element("span", "resource-meta", `邀请人 ${item.inviter}`));
      const accept = button("接受", () => void action(async () => {
        await api.acceptTeamInvitation(item.id);
        await refreshIdentity();
        return "已加入团队，可以在侧栏切换。";
      }));
      accept.dataset.invitationId = item.id;
      row.append(info, accept);
      return row;
    }));
    if (!invitations.length) list.append(element("p", "panel-message", "暂无待接受的邀请。"));
  }

  async function action(operation) {
    if (busy) return;
    const token = generation;
    busy = true;
    controls(true);
    try {
      const message = await operation();
      if (token !== generation || !dialog.open) return;
      await load(token);
      if (token === generation) setStatus(status, message);
    } catch (error) {
      if (token === generation && dialog.open) setStatus(status, error.isNotFound ? "找不到该用户或邀请，或当前无权操作。" : error.message, true);
    } finally {
      if (token === generation) {
        busy = false;
        controls(false);
      }
    }
  }

  byId("open-teams").addEventListener("click", () => {
    dialog.showModal();
    void action(async () => undefined);
  });
  create.addEventListener("submit", (event) => {
    event.preventDefault();
    const name = create.elements.name.value.trim();
    if (!name) return;
    void action(async () => {
      await api.createTeam(name);
      create.reset();
      await refreshIdentity();
      return "团队已创建，可以在侧栏切换后邀请成员。";
    });
  });
  invite.addEventListener("submit", (event) => {
    event.preventDefault();
    void action(async () => {
      const result = await api.inviteTeamMember(invite.elements.username.value);
      invite.reset();
      return result.state === "member" ? "对方已是团队成员。" : "邀请已发出。";
    });
  });

  return {
    sync(next) {
      if (identity === next) return;
      identity = next;
      generation++;
      busy = false;
      if (dialog.open) dialog.close();
      create.reset();
      invite.reset();
      invite.hidden = true;
      list.replaceChildren();
      setStatus(status);
      controls(false);
    },
  };
}
