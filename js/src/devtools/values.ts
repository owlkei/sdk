import { encodeText } from "../ws/frame.js";

const MAX_MESSAGE_BYTES = 65_536;
const LONGEST_ID = "9".repeat(16);

export const utf8 = new TextEncoder();

export const ignore = (): void => undefined;

export function isRecord(value: unknown): value is Readonly<Record<string, unknown>> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

/** Whether a publish of `data` fits the server's frame: a longer one would close the connection. */
export function fitsMessage(topic: string, data: unknown): boolean {
  const message = encodeText({ type: "publish", topic, id: LONGEST_ID, data });
  return utf8.encode(message).byteLength <= MAX_MESSAGE_BYTES;
}

export function toBase64(bytes: Uint8Array): string {
  let binary = "";
  for (const byte of bytes) binary += String.fromCharCode(byte);
  return btoa(binary);
}

/** The bytes of a base64 member; the server leaves an empty one out. */
export function fromBase64(value: unknown): Uint8Array<ArrayBuffer> {
  return Uint8Array.from(atob(typeof value === "string" ? value : ""), (c) => c.charCodeAt(0));
}
