export function element(tag, className, text) {
  const node = document.createElement(tag);
  if (className) node.className = className;
  if (text !== undefined) node.textContent = text;
  return node;
}

export function button(text, action, className = "button button--ghost") {
  const node = element("button", className, text);
  node.type = "button";
  node.addEventListener("click", action);
  return node;
}

export function moreMenu(label, actions) {
  const trigger = element("button", "button button--ghost sidebar__more", "⋯");
  trigger.type = "button";
  trigger.title = "更多";
  trigger.setAttribute("aria-label", "更多操作：" + label);
  const menu = element("div", "sidebar__menu");
  menu.popover = "auto";
  trigger.popoverTargetElement = menu;
  menu.addEventListener("beforetoggle", (event) => {
    if (event.newState !== "open") return;
    const rect = trigger.getBoundingClientRect();
    const below = window.innerHeight - rect.bottom >= 36 * actions.length + 14 || rect.top < window.innerHeight / 2;
    const width = Number.parseFloat(getComputedStyle(menu).width);
    menu.style.right = Math.max(8, window.innerWidth - Math.max(rect.right, width + 8)) + "px";
    menu.style.top = below ? rect.bottom + 4 + "px" : "auto";
    menu.style.bottom = below ? "auto" : window.innerHeight - rect.top + 4 + "px";
  });
  for (const { text, action, danger, disabled } of actions) {
    const item = button(text, (event) => {
      menu.hidePopover();
      trigger.focus();
      action(event);
    }, "button button--ghost sidebar__menu-action");
    if (danger) item.dataset.danger = "true";
    item.disabled = Boolean(disabled);
    menu.append(item);
  }
  return [trigger, menu];
}

export function setStatus(node, text = "", error = false) {
  node.textContent = text;
  node.hidden = !text;
  node.dataset.kind = error ? "error" : "info";
}
