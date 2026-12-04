import type { Client, Subscription, WebSocketConstructor, WebSocketLike } from "../ws/client.js";
import { fitsMessage, fromBase64, ignore, isRecord, toBase64 } from "./values.js";

const TOPIC = "console";
const NORMAL = 1000;
const ABNORMAL = 1006;
const CONNECTING = 0;
const OPEN = 1;
const CLOSING = 2;
const CLOSED = 3;

/** What the handshake of a console session carries (spec RC2). */
export interface ConsoleOptions {
  /** The `Host` header. Default: the host of the devtools connection. */
  readonly host?: string;
  /** Lines of the form `Name: value`. */
  readonly headers?: readonly string[];
}

export function consoleSocketOf(client: Client, options: ConsoleOptions): WebSocketConstructor {
  return class extends ConsoleSocket {
    constructor() {
      super(client, options);
    }
  };
}

class ConsoleSocket implements WebSocketLike {
  binaryType = "arraybuffer";
  readyState = CONNECTING;
  onopen: WebSocketLike["onopen"] = null;
  onclose: WebSocketLike["onclose"] = null;
  onmessage: WebSocketLike["onmessage"] = null;
  onerror: WebSocketLike["onerror"] = null;

  readonly #client: Client;
  readonly #removers: readonly (() => void)[];
  readonly #utf8 = new TextDecoder("utf-8", { ignoreBOM: true });
  #subscription: Subscription | undefined;
  #session: string | undefined;
  #early: unknown[] = [];

  constructor(client: Client, options: ConsoleOptions) {
    this.#client = client;
    this.#removers = [
      client.on("reconnecting", () => {
        this.#end(ABNORMAL);
      }),
      client.on("close", () => {
        this.#end(NORMAL);
      }),
    ];
    this.#open(options).catch((err: unknown) => {
      this.#refused(err);
    });
  }

  send(data: string | Uint8Array): void {
    if (this.readyState === CONNECTING) throw new Error("owlkei: the console session is not open");
    if (this.readyState !== OPEN) return;
    const frame = typeof data === "string" ? { text: data } : { binary: toBase64(data) };
    const message = { op: "send", session: this.#session, ...frame };
    if (!fitsMessage(TOPIC, message)) {
      this.onerror?.(new TypeError("owlkei: the frame is too long for the console"));
      return;
    }
    this.#client.publish(TOPIC, message).catch((err: unknown) => {
      if (this.readyState !== CLOSED) this.onerror?.(err);
    });
  }

  close(): void {
    if (this.readyState === CONNECTING) {
      this.#end(ABNORMAL);
    } else if (this.readyState === OPEN) {
      this.readyState = CLOSING;
      this.#closeSession(this.#session).catch(() => {
        this.#end(ABNORMAL);
      });
    }
  }

  async #open(options: ConsoleOptions): Promise<void> {
    await this.#client.subscribe(TOPIC, ignore);
    this.#subscription = await this.#client.subscribe(TOPIC, (data) => {
      this.#receive(data);
    });
    if (this.#isClosed()) {
      await this.#subscription.unsubscribe();
      return;
    }
    const reply = await this.#client.publish(TOPIC, { op: "open", ...options });
    const session = isRecord(reply) && reply["status"] === "open" ? reply["session"] : undefined;
    if (typeof session !== "string") {
      this.#refused(reply);
      return;
    }
    if (this.#isClosed()) {
      await this.#closeSession(session);
      return;
    }
    this.#session = session;
    this.readyState = OPEN;
    this.onopen?.({});
    for (const event of this.#early.splice(0)) this.#receive(event);
  }

  #isClosed(): boolean {
    return this.readyState === CLOSED;
  }

  #closeSession(session: string | undefined): Promise<unknown> {
    return this.#client.publish(TOPIC, { op: "close", session });
  }

  #receive(event: unknown): void {
    if (!isRecord(event) || this.readyState === CLOSED) return;
    if (this.#session === undefined) {
      this.#early.push(event);
      return;
    }
    if (event["session"] !== this.#session) return;
    if (event["kind"] === "close") {
      this.#end(Number(event["code"]));
    } else if (event["is_cut"] === true) {
      this.onerror?.(event);
    } else if (event["kind"] === "frame") {
      const bytes = fromBase64(event["data"]);
      this.onmessage?.({
        data: event["frame"] === "binary" ? bytes.buffer : this.#utf8.decode(bytes),
      });
    }
  }

  #refused(reason: unknown): void {
    if (this.readyState === CLOSED) return;
    this.onerror?.(reason);
    this.#end(this.#client.state === "closed" ? NORMAL : ABNORMAL);
  }

  #end(code: number): void {
    if (this.readyState === CLOSED) return;
    this.readyState = CLOSED;
    this.#early = [];
    for (const remove of this.#removers) remove();
    this.#subscription?.unsubscribe().catch(ignore);
    this.onclose?.({ code });
  }
}
