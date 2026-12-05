import type { Client } from "../ws/client.js";
import type { StreamEvent } from "./devtools.js";
import { fitsMessage, fromBase64, isRecord, toBase64, utf8 } from "./values.js";

export const RUN_TOPIC = "run-request";

/** A request to a route of the app (spec RH2). Only what is given is sent (RH3). */
export interface RunRequest {
  readonly method: "GET" | "HEAD" | "POST" | "PUT" | "PATCH" | "DELETE" | "OPTIONS";
  /** The path as sent, starting with `/`, without the query. */
  readonly path: string;
  readonly query?: string;
  /** The `Host` header. Default: the host of the devtools connection. */
  readonly host?: string;
  /** Lines of the form `Name: value`. */
  readonly headers?: readonly string[];
  /** At most 32,768 bytes. */
  readonly body?: string | Uint8Array;
  /** 100 to 30,000. Default: 10,000. */
  readonly timeoutMs?: number;
}

/** The app's answer to a run (spec RH5, RH6): data of the app, never markup. */
export interface RunResult {
  readonly schema: number;
  /** How the run ended; `code` and `headers` can be missing when it is not `complete`. */
  readonly end: "complete" | "body-limit" | "timeout" | "aborted";
  readonly code?: number;
  /** Lines of the form `Name: value`, sorted by name. */
  readonly headers?: readonly string[];
  readonly is_headers_cut?: boolean;
  /** The whole body kept by the app, its chunks joined. */
  readonly body: Uint8Array;
  readonly body_size?: number;
  readonly duration_us?: number;
  /** The answer's `X-Request-Id`. */
  readonly id?: string;
  /** The `requests` event of the run. */
  readonly trace?: StreamEvent;
}

export function runMessage(request: RunRequest): Readonly<Record<string, unknown>> {
  const { body, timeoutMs, ...rest } = request;
  const head = timeoutMs === undefined ? rest : { ...rest, timeout_ms: timeoutMs };
  if (body === undefined || typeof body === "string") {
    const data = body === undefined ? head : { ...head, body };
    if (fitsMessage(RUN_TOPIC, data)) return data;
  }
  const bytes = typeof body === "string" ? utf8.encode(body) : (body ?? new Uint8Array());
  const data = { ...head, body_base64: toBase64(bytes) };
  if (!fitsMessage(RUN_TOPIC, data)) {
    throw new TypeError("owlkei: the request is over 65,536 bytes");
  }
  return data;
}

export async function publishRun(
  client: Client,
  message: Readonly<Record<string, unknown>>,
): Promise<RunResult> {
  const reply = await client.publish(RUN_TOPIC, message);
  if (!isRecord(reply) || typeof reply["end"] !== "string") throw malformed();
  const { body_id: id, ...result } = reply;
  let body = fromBase64(reply["body"]);
  if (id !== undefined) {
    const whole = new Uint8Array(Number(reply["body_size"]));
    let offset = 0;
    for (;;) {
      if (body.length === 0 || offset + body.length > whole.length) throw malformed();
      whole.set(body, offset);
      offset += body.length;
      if (offset === whole.length) break;
      const next = await client.publish(RUN_TOPIC, { body_id: id, offset });
      if (!isRecord(next) || next["body_id"] !== id || next["offset"] !== offset) throw malformed();
      body = fromBase64(next["body"]);
    }
    body = whole;
  }
  return { ...result, body } as unknown as RunResult;
}

function malformed(): Error {
  return new Error("owlkei: the app sent a malformed run reply");
}
