/**
 * Server-Sent Events frame parsing.
 *
 * Pure and DOM-free so it can be unit-tested in node. The transport (fetch +
 * ReadableStream) lives in api.js, the reconnect policy in stream.js.
 *
 * Frame shape: `id: 7\nevent: message.delta\ndata: {...}\n\n`
 * Comment frames (`: heartbeat`) carry no data and are dropped.
 */

export function parseFrame(rawFrame) {
  let id = null;
  let event = null;
  const dataLines = [];
  for (let line of rawFrame.split("\n")) {
    if (line.endsWith("\r")) line = line.slice(0, -1);
    if (line === "" || line.startsWith(":")) continue;
    const colon = line.indexOf(":");
    const field = colon === -1 ? line : line.slice(0, colon);
    let value = colon === -1 ? "" : line.slice(colon + 1);
    if (value.startsWith(" ")) value = value.slice(1);
    if (field === "data") dataLines.push(value);
    else if (field === "id") id = value;
    else if (field === "event") event = value;
  }
  if (dataLines.length === 0) return null;
  return { id, event, data: dataLines.join("\n") };
}

/** Incremental parser: feed decoded chunks, get whole frames back. */
export function createSseParser() {
  let buffer = "";
  return {
    push(chunk) {
      buffer = (buffer + (chunk ?? "")).replace(/\r\n/g, "\n");
      const frames = [];
      let index;
      while ((index = buffer.indexOf("\n\n")) >= 0) {
        const frame = parseFrame(buffer.slice(0, index));
        buffer = buffer.slice(index + 2);
        if (frame) frames.push(frame);
      }
      return frames;
    },
    /** Emit a trailing frame when the stream ends without a blank line. */
    flush() {
      const rest = buffer;
      buffer = "";
      const frame = rest.trim() ? parseFrame(rest) : null;
      return frame ? [frame] : [];
    },
  };
}

/** Parse an event payload; malformed frames are ignored rather than fatal. */
export function parseSsePayload(frame) {
  if (!frame?.data) return null;
  try {
    const payload = JSON.parse(frame.data);
    return payload && typeof payload === "object" ? payload : null;
  } catch {
    return null;
  }
}
