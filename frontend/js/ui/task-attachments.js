// /files 只列出可读的 ready 文件，摘要通常省略 state。
export function isWorkspaceAttachment(file) {
  if (!file?.id || file.available === false || (file.state !== undefined && file.state !== "ready")) return false;
  if (file.kind === "upload" && file.media_type === "application/pdf") {
    return ["owner", "member", "tenant"].includes(file.access);
  }
  return file.kind === "artifact" && file.media_type === "text/markdown" && file.access === "owner";
}

// 只有提议的 available_attachments 已按来源 Run 授权，可使用精简摘要。
export function isProposalAttachment(file) {
  return isWorkspaceAttachment(file) || Boolean(file?.id && typeof file.name === "string"
    && Object.keys(file).every((key) => key === "id" || key === "name"));
}
