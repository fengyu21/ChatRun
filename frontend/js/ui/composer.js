/** Composer: auto-growing textarea. Enter sends, Shift+Enter inserts a newline. */

export function createComposer({ form, textarea, button, counter, hint, maxLength, onSubmit, onEdit }) {
  let composing = false;

  textarea.addEventListener("compositionstart", () => {
    composing = true;
  });
  textarea.addEventListener("compositionend", () => {
    composing = false;
  });
  textarea.addEventListener("input", () => {
    grow();
    updateCounter();
    onEdit?.();
  });
  textarea.addEventListener("keydown", (event) => {
    // Never treat an IME confirmation as "send" (Chinese input would break).
    if (event.key !== "Enter" || event.shiftKey || composing || event.isComposing) return;
    event.preventDefault();
    submit();
  });
  form.addEventListener("submit", (event) => {
    event.preventDefault();
    submit();
  });

  function submit() {
    const text = textarea.value;
    if (!text.trim() || text.length > maxLength || button.disabled) return;
    if (!onSubmit(text)) return;
    textarea.value = "";
    grow();
    updateCounter();
    onEdit?.();
    textarea.focus();
  }

  /** Grow with the content, up to the CSS max-height (then the textarea scrolls). */
  function grow() {
    textarea.style.height = "auto";
    textarea.style.height = `${textarea.scrollHeight}px`;
  }

  function updateCounter() {
    const length = textarea.value.length;
    counter.textContent = `${length} / ${maxLength}`;
    counter.dataset.limit = length >= maxLength ? "true" : "false";
    counter.hidden = length === 0;
  }

  function render(state, attachmentsReady = true) {
    const disabled = !state.ready || !!state.navigating || !state.conversationId || !attachmentsReady;
    if (button.disabled !== disabled) button.disabled = disabled;
    const noConversation = !state.ready || !state.conversationId;
    if (textarea.disabled !== noConversation) textarea.disabled = noConversation;
    const active = (state.runs ?? []).filter((run) => state.activeRunId ? run.id === state.activeRunId : false);
    const queued = (state.runs ?? []).filter(
      (run) => !["succeeded", "failed", "cancelled", "expired"].includes(run.state),
    );
    let hintText;
    if (!state.ready) hintText = "正在准备会话…";
    else if (state.navigating) hintText = "正在切换会话，暂时无法发送。";
    else if (!state.conversationId) hintText = "点击「新对话」开始。";
    else if (!attachmentsReady) hintText = "请处理待上传、失效或超出数量限制的附件。";
    else if (textarea.value.length > maxLength) hintText = `请将草稿编辑到 ${maxLength} 字以内。`;
    else if (queued.length > 1) hintText = `已排队 ${queued.length} 个 Run，可以继续发送；后端按顺序执行。`;
    else if (queued.length === 1) hintText = active.length
      ? "Run 执行中，可以发送补充信息。"
      : "已排队 1 个 Run，可以继续发送；后端按顺序执行。";
    else hintText = "";
    if (hint.textContent !== hintText) hint.textContent = hintText;
  }

  textarea.maxLength = maxLength;
  grow();
  updateCounter();

  return {
    render,
    setValue(text, focus = true) {
      textarea.value = text;
      grow();
      updateCounter();
      if (focus) textarea.focus();
    },
    focus: () => textarea.focus(),
  };
}
