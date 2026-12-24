import type { RouteChoiceValue, SubscriptionRoute } from "./types.ts";

/**
 * Generate a canonical RFC-9562 lowercase UUIDv7 string (`xxxxxxxx-xxxx-7xxx-[89ab]xxx-xxxxxxxxxxxx`)
 * using standard JS primitives (zero Node/platform imports).
 */
export function generateUuidV7(): string {
  const bytes = new Uint8Array(16);
  const cryptoObj =
    typeof globalThis !== "undefined" && "crypto" in globalThis
      ? (globalThis.crypto as { getRandomValues?: (arr: Uint8Array) => Uint8Array } | undefined)
      : undefined;

  if (cryptoObj && typeof cryptoObj.getRandomValues === "function") {
    cryptoObj.getRandomValues(bytes);
  } else {
    for (let i = 0; i < 16; i += 1) {
      bytes[i] = Math.floor(Math.random() * 256) & 0xff;
    }
  }

  const now = BigInt(Date.now());
  bytes[0] = Number((now >> 40n) & 0xffn);
  bytes[1] = Number((now >> 32n) & 0xffn);
  bytes[2] = Number((now >> 24n) & 0xffn);
  bytes[3] = Number((now >> 16n) & 0xffn);
  bytes[4] = Number((now >> 8n) & 0xffn);
  bytes[5] = Number(now & 0xffn);

  // Version 7 (0b0111)
  bytes[6] = ((bytes[6] ?? 0) & 0x0f) | 0x70;
  // RFC 4122/9562 variant (0b10xx)
  bytes[8] = ((bytes[8] ?? 0) & 0x3f) | 0x80;

  let hex = "";
  for (let i = 0; i < 16; i += 1) {
    hex += (bytes[i] ?? 0).toString(16).padStart(2, "0");
  }
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20, 32)}`;
}

/**
 * Format milliseconds into `m:ss` or `h:mm:ss` for media stages & HUD overlays.
 */
export function formatMediaTimeMs(ms: number | null | undefined): string {
  if (ms === null || ms === undefined || !Number.isFinite(ms) || ms < 0) {
    return "0:00";
  }
  const totalSec = Math.floor(ms / 1000);
  const hours = Math.floor(totalSec / 3600);
  const mins = Math.floor((totalSec % 3600) / 60);
  const secs = totalSec % 60;
  if (hours > 0) {
    return `${hours}:${String(mins).padStart(2, "0")}:${String(secs).padStart(2, "0")}`;
  }
  return `${mins}:${String(secs).padStart(2, "0")}`;
}

/**
 * Format an epoch millisecond timestamp concisely in ISO UTC (`YYYY-MM-DD HH:MM`).
 */
export function formatEpochMs(ms: number | null | undefined): string {
  if (ms === null || ms === undefined || !Number.isFinite(ms) || ms <= 0) {
    return "—";
  }
  try {
    return new Date(ms).toISOString().replace("T", " ").slice(0, 16);
  } catch {
    return "—";
  }
}

/**
 * Convert a Rust externally-tagged `SubscriptionRoute` (or `RouteChoiceValue`)
 * into `RouteChoiceValue`.
 */
export function normalizeRouteChoice(
  raw: RouteChoiceValue | SubscriptionRoute | null | undefined,
): RouteChoiceValue {
  if (!raw || raw === "inherit") return { kind: "inherit" };
  if (raw === "local") return { kind: "local" };
  if (raw === "direct") return { kind: "direct" };
  if (typeof raw === "object") {
    if ("kind" in raw) return raw;
    if ("node" in raw && typeof raw.node === "string") {
      return { kind: "node", node_id: raw.node };
    }
    if ("pool" in raw && typeof raw.pool === "string") {
      return { kind: "pool", pool_id: raw.pool };
    }
  }
  return { kind: "inherit" };
}

/**
 * Convert an internally-tagged `RouteChoiceValue` into Rust's externally-tagged
 * `trove_core::library::catalog::SubscriptionRoute` wire format.
 */
export function routeChoiceToSubscriptionRoute(
  choice: RouteChoiceValue | null | undefined,
): SubscriptionRoute {
  if (!choice || choice.kind === "inherit") return "inherit";
  if (choice.kind === "local") return "local";
  if (choice.kind === "direct") return "direct";
  if (choice.kind === "node") return { node: choice.node_id };
  return { pool: choice.pool_id };
}

/**
 * Parse a `<select>` option string directly into Rust's externally-tagged `SubscriptionRoute`.
 */
export function selectValueToSubscriptionRoute(value: string): SubscriptionRoute {
  return routeChoiceToSubscriptionRoute(selectValueToRouteChoice(value));
}

/**
 * Human-readable label for a `RouteChoiceValue`.
 */
export function formatRouteChoice(choice: RouteChoiceValue | null | undefined): string {
  if (!choice) return "Unconfigured";
  switch (choice.kind) {
    case "inherit":
      return "Inherit";
    case "local":
      return "Local";
    case "direct":
      return "Direct";
    case "node":
      return `Node: ${choice.node_id}`;
    case "pool":
      return `Pool: ${choice.pool_id}`;
  }
}

/**
 * Serialize a `RouteChoiceValue` to a compact deterministic option value string for `<select>`.
 */
export function routeChoiceToSelectValue(choice: RouteChoiceValue | null | undefined): string {
  if (!choice || choice.kind === "inherit") return "inherit";
  if (choice.kind === "local") return "local";
  if (choice.kind === "direct") return "direct";
  if (choice.kind === "node") return `node:${choice.node_id}`;
  return `pool:${choice.pool_id}`;
}

/**
 * Parse a `<select>` option string back into a `RouteChoiceValue`.
 */
export function selectValueToRouteChoice(value: string): RouteChoiceValue {
  if (value === "local") return { kind: "local" };
  if (value === "direct") return { kind: "direct" };
  if (value.startsWith("node:")) {
    return { kind: "node", node_id: value.slice("node:".length) };
  }
  if (value.startsWith("pool:")) {
    return { kind: "pool", pool_id: value.slice("pool:".length) };
  }
  return { kind: "inherit" };
}
