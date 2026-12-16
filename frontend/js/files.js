export const MAX_PDF_BYTES = 10_000_000;
export const MAX_ATTACHMENTS = 12;

export function newOperationKey() {
  return globalThis.crypto?.randomUUID?.() ?? `key-${Date.now()}-${Math.random().toString(16).slice(2)}`;
}

export function attachmentIds(value) {
  return Array.isArray(value) ? [...new Set(value.filter((id) => typeof id === "string" && id))] : [];
}

export function mergeArtifacts(...lists) {
  const byId = new Map();
  for (const list of lists) {
    if (!Array.isArray(list)) continue;
    for (const file of list) {
      if (typeof file?.id !== "string" || !file.id || typeof file.name !== "string") continue;
      byId.set(file.id, { ...file, kind: "artifact" });
    }
  }
  return [...byId.values()];
}

export function formatSize(bytes) {
  if (!Number.isFinite(bytes)) return "";
  if (bytes < 1_000) return `${bytes} B`;
  if (bytes < 1_000_000) return `${(bytes / 1_000).toFixed(1)} KB`;
  return `${(bytes / 1_000_000).toFixed(1)} MB`;
}

export async function pdfDigest(file) {
  if (!globalThis.crypto?.subtle) throw new Error("文件上传需要 HTTPS 或本机开发地址。");
  const digest = await crypto.subtle.digest("SHA-256", await file.arrayBuffer());
  return Array.from(new Uint8Array(digest), (byte) => byte.toString(16).padStart(2, "0")).join("");
}
