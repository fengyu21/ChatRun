/**
 * Conversation sidebar.
 *
 * The list follows the current identity. The active conversation is
 * highlighted, and an entry rejected by the API is marked unavailable.
 *
 * The list is rebuilt only when its content changes: it re-renders alongside the
 * whole app, and rebuilding it every second would flash and lose scroll position.
 */

import { formatTime, shortId } from "./format.js?v=5";
import { moreMenu } from "./panel.js?v=3";

export function createSidebar({ root, onOpen, onDelete }) {
  let signature = null;

  function render(state) {
    const history = state.history ?? [];
    const activeId = state.conversationId ?? null;
    const next = `${activeId ?? ""}#${history
      .map((item) => [item.id, item.title, item.lastUsedAt, item.unavailable ? 1 : 0].join(":"))
      .join("|")}`;
    if (next === signature) return;
    signature = next;

    root.replaceChildren();
    if (history.length === 0) {
      const empty = document.createElement("p");
      empty.className = "sidebar__empty";
      empty.textContent = "还没有会话记录。点「新对话」开始。";
      root.append(empty);
      return;
    }

    for (const item of history) {
      const button = document.createElement("button");
      button.type = "button";
      button.className = "sidebar__item";
      button.dataset.active = item.id === activeId ? "true" : "false";
      button.dataset.unavailable = item.unavailable ? "true" : "false";
      button.title = item.id;
      button.setAttribute("aria-current", item.id === activeId ? "true" : "false");

      const title = document.createElement("span");
      title.className = "sidebar__item-title";
      title.textContent = item.title || shortId(item.id, 10, 4);

      const meta = document.createElement("span");
      meta.className = "sidebar__item-meta";
      meta.textContent = item.unavailable ? "不可用" : formatTime(item.lastUsedAt);

      button.append(title, meta);
      button.addEventListener("click", () => onOpen?.(item.id));
      const row = document.createElement("div");
      row.className = "sidebar__row";
      const remove = async (event) => {
        const action = event.currentTarget;
        if (!window.confirm("永久删除这个会话？它的计划、消息、运行记录及生成的报告都会删除，即使报告被其他会话引用。上传的文件会保留。")) return;
        action.disabled = true;
        try { await onDelete?.(item.id); }
        finally { action.disabled = false; }
      };
      row.append(button, ...moreMenu(title.textContent, [{ text: "删除会话", action: remove, danger: true }]));
      root.append(row);
    }
  }

  return { render };
}
