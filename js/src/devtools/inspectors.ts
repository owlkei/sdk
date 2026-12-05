import type { Client } from "../ws/client.js";
import { fitsMessage, ignore, isRecord } from "./values.js";

/** The `cache` section (spec CA1); a `custom` backend has `backend` and `type` alone. */
export interface CacheSection {
  readonly backend: "memory" | "custom";
  readonly type: string;
  readonly entries?: number;
  readonly max_entries?: number;
  readonly bytes?: number;
  readonly max_bytes?: number;
  readonly hits?: number;
  readonly misses?: number;
  readonly evictions?: number;
  readonly expirations?: number;
  readonly shards?: number;
  readonly is_sweeping?: boolean;
}

/** A listed cache key (spec CA3). */
export interface CacheEntry {
  /** The key's name, as text of the app's clients. One that is masked or cut can't be used as a key. */
  readonly key: string;
  readonly size: number;
  /** Left out for an entry that does not expire. */
  readonly ttl_ms?: number;
  /** Left out for shard 0. */
  readonly shard?: number;
  readonly is_masked?: boolean;
  readonly is_cut?: boolean;
}

/** A page of cache keys (spec CA2, CA3): `unlisted` for a backend other than the memory store. */
export interface CacheKeys {
  readonly schema: number;
  readonly status: "page" | "unlisted";
  /** Present with `page`; may be empty while there is a `next`. */
  readonly entries?: readonly CacheEntry[];
  /** The cursor of the next page; left out at the end. */
  readonly next?: number;
  /** The reserved keys passed over. */
  readonly hidden?: number;
}

/** Why a cache action failed (spec AC4, CA6). */
export type CacheFailure = "too-large" | "timeout" | "backend" | "full" | "counter" | "custom";

/** A cache value after masking (spec CA5): text of the app, never markup. */
export interface CacheValue {
  readonly schema: number;
  readonly status: "found" | "missing" | "reserved" | "failed";
  readonly reason?: CacheFailure;
  readonly size?: number;
  readonly ttl_ms?: number;
  readonly kind?: "json" | "text" | "binary" | "large";
  /** Left out when the value is not shown, or is the empty text (`size` 0). */
  readonly value?: string;
  /** How many parts were masked. */
  readonly masked?: number;
  readonly is_cut?: boolean;
}

/** The result of a cache write (spec CA6-CA8). */
export interface CacheResult {
  readonly schema: number;
  readonly status: "stored" | "deleted" | "missing" | "reserved" | "failed";
  readonly reason?: CacheFailure;
  readonly size?: number;
}

/** A configuration key the app declares (spec EN2-EN4). */
export interface EnvKey {
  readonly key: string;
  /** Where the value comes from; left out when the key has none. */
  readonly source?: "process" | "file" | "load" | "set";
  /** With the source `file`: an index into `files`, left out when 0. */
  readonly file?: number;
  /** With the source `load`: the index of the load function, left out when 0. */
  readonly load?: number;
  readonly type?: "string" | "bool" | "int" | "uint" | "float" | "other";
  readonly is_secret?: boolean;
  /** The struct fields that bind the key. */
  readonly bound?: readonly {
    readonly struct: string;
    readonly field: string;
    readonly type: string;
  }[];
  readonly bound_cut?: number;
}

/** The `env` section: the configuration keys the app declares, without a value (spec EN1). */
export interface EnvSection {
  readonly files?: readonly string[];
  readonly keys: readonly EnvKey[];
  readonly keys_cut?: number;
  /** The number of the process's other variables, which are never named. */
  readonly process_other?: number;
}

/** One configuration value (spec EN5). */
export interface EnvValue {
  readonly schema: number;
  readonly status: "value" | "masked" | "unknown" | "unsupported";
  /** With `value`; left out when it is the empty text. */
  readonly value?: string;
  /** With `masked`, for a key whose name is not secret: the value's bytes. */
  readonly length?: number;
  /** With `masked`, for a key with a secret name: whether the value is not empty. */
  readonly is_set?: boolean;
  readonly type?: string;
}

/** A throttler of the app (spec TH1, TH2); the counts are since the start. */
export interface ThrottlerItem {
  readonly id: number;
  readonly kind: "http" | "ws";
  readonly strategy: string;
  readonly limit: number;
  readonly window_ms?: number;
  readonly key: "client-ip" | "custom";
  readonly backend: "memory" | "custom";
  readonly allowed: number;
  readonly refused: number;
  readonly keys?: number;
  readonly max_keys?: number;
  readonly evictions?: number;
  /** The handlers it guards, `*` for the whole app. */
  readonly bound?: readonly string[];
  readonly bound_total?: number;
}

/** The `throttler` section (spec TH1). */
export interface ThrottlerSection {
  readonly items: readonly ThrottlerItem[];
  readonly items_cut?: number;
}

/** The state of one client of a throttler (spec TH3, TH4). */
export interface ThrottlerKey {
  readonly schema: number;
  readonly status: "found" | "none" | "unknown" | "invalid" | "failed";
  readonly reason?: "timeout";
  readonly remaining?: number;
  /** With `found`: left out when the client's next request would be refused. */
  readonly is_allowed?: boolean;
  /** With `found`: when the limit resets, in Unix seconds. */
  readonly reset_s?: number;
}

type InspectorTopic = "cache" | "env" | "throttler";

/** Runs one inspector action; a message too long for the server's frame is never sent. */
export async function inspect(
  client: Client,
  topic: InspectorTopic,
  data: Readonly<Record<string, unknown>>,
): Promise<unknown> {
  if (!fitsMessage(topic, data)) throw new TypeError("owlkei: the request is over 65,536 bytes");
  await client.subscribe(topic, ignore);
  const reply = await client.publish(topic, data);
  if (!isRecord(reply) || typeof reply["status"] !== "string") {
    throw new Error(`owlkei: the app sent a malformed ${topic} reply`);
  }
  return reply;
}
