import { execFile } from "node:child_process";
import { readFileSync } from "node:fs";
import { promisify } from "node:util";

/** References to already provisioned production Items, never a directory fixture. */
export interface LibraryInput {
  url: string;
  workspaceId: string;
  token: string;
  folderItemId: string;
  media: { itemId: string; parentItemId: string; hash: string; size: string; seekUs: string };
  replacementHash: string;
  replaceCommand: string[];
  restoreCommand: string[];
}

export function libraryInput(): LibraryInput {
  const path = process.env.TROVE_LIBRARY_INPUT;
  const token = process.env.TROVE_LIBRARY_TOKEN;
  if (!path || !token) throw new Error("Library media requires TROVE_LIBRARY_INPUT and TROVE_LIBRARY_TOKEN for a prepared authenticated production Library; no synthetic directory is available.");
  const input: unknown = JSON.parse(readFileSync(path, "utf8"));
  if (!input || typeof input !== "object") throw new Error("Invalid Library media input receipt.");
  const row = input as Record<string, unknown>;
  const media = row.media as Record<string, unknown> | undefined;
  const text = (value: unknown): value is string => typeof value === "string" && value.length > 0;
  const command = (value: unknown): value is string[] => Array.isArray(value) && value.length > 0 && value.every(text);
  if (!text(row.url) || !text(row.workspaceId) || !text(row.folderItemId) || !media
    || !text(media.itemId) || !text(media.parentItemId) || !text(media.hash) || !/^[a-f0-9]{64}$/.test(media.hash)
    || !text(media.size) || !/^\d+$/.test(media.size) || BigInt(media.size) <= 8_388_608n || BigInt(media.size) > BigInt(Number.MAX_SAFE_INTEGER)
    || !text(media.seekUs) || !/^\d+$/.test(media.seekUs) || BigInt(media.seekUs) <= 0n
    || !text(row.replacementHash) || !/^[a-f0-9]{64}$/.test(row.replacementHash) || row.replacementHash === media.hash
    || !command(row.replaceCommand) || !command(row.restoreCommand)) throw new Error("Library media input must identify real large media, a different ingested version, and explicit replace/restore commands.");
  const url = new URL(row.url);
  if (!["http:", "https:"].includes(url.protocol) || url.username || url.password || url.search || url.hash || url.pathname !== "/") throw new Error("Library media requires a direct HTTP(S) production server origin.");
  return { url: row.url, workspaceId: row.workspaceId, token, folderItemId: row.folderItemId,
    media: { itemId: media.itemId, parentItemId: media.parentItemId, hash: media.hash, size: media.size, seekUs: media.seekUs },
    replacementHash: row.replacementHash, replaceCommand: row.replaceCommand, restoreCommand: row.restoreCommand };
}

export async function replaceVersion(input: LibraryInput, replacement: boolean): Promise<void> {
  const [executable, ...args] = replacement ? input.replaceCommand : input.restoreCommand;
  try {
    // The coordinator supplies commands using the real product Item API. Never
    // echo command output: an operator's diagnostic might contain credentials.
    await promisify(execFile)(executable!, args, { timeout: 30_000, maxBuffer: 64 * 1024 });
  } catch { throw new Error("The production Item replace/restore command failed; inspect its private coordinator log."); }
}
