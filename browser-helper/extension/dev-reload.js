import { uuidv7 } from "./uuidv7.js";

// Deterministic ID of the workspace local development extension reloader.
export const DEV_RELOADER_EXTENSION_ID = "lmdmnmjpompocgcedfjhjeppnefbmmmn";
const PROTOCOL_VERSION = 1;
const MAX_VERIFY_FILES = 16;

function validRelativeFile(relPath) {
  if (typeof relPath !== "string" || relPath.length === 0 || relPath.length > 128) return false;
  if (relPath.startsWith("/") || relPath.endsWith("/") || relPath.includes("\\")) return false;
  if (!/^[A-Za-z0-9._/-]+$/.test(relPath)) return false;
  return relPath.split("/").every((part) => part.length > 0 && part !== "." && part !== "..");
}

async function sha256Hex(buffer, subtle) {
  const digest = await subtle.digest("SHA-256", buffer);
  return Array.from(new Uint8Array(digest), (b) => b.toString(16).padStart(2, "0")).join("");
}

// Register an unpacked-only external hook so the workspace CLI can trigger chrome.runtime.reload()
// and verify the freshly booted service worker without exposing remote debugging or new permissions.
export function registerDevReload(
  api,
  {
    bootId = uuidv7(),
    scheduleReload = (callback) => setTimeout(callback, 25),
    fetchImpl = globalThis.fetch,
    subtle = globalThis.crypto?.subtle,
  } = {},
) {
  if (typeof api?.runtime?.getManifest !== "function"
      || typeof api?.runtime?.onMessageExternal?.addListener !== "function"
      || typeof api?.runtime?.reload !== "function"
      || typeof api?.runtime?.getURL !== "function") {
    return false;
  }
  const initialManifest = api.runtime.getManifest();
  // Packaged / Web Store installations always carry update_url; keep this hook unpacked-only.
  if (!initialManifest || Object.hasOwn(initialManifest, "update_url")) {
    return false;
  }

  api.runtime.onMessageExternal.addListener((message, sender, respond) => {
    if (sender?.id !== DEV_RELOADER_EXTENSION_ID) return false;
    if (!message || typeof message !== "object" || Array.isArray(message)
        || message.version !== PROTOCOL_VERSION) {
      return false;
    }

    if (message.type === "dev_reload") {
      if (Object.keys(message).length !== 2) return false;
      const manifest = api.runtime.getManifest();
      respond({ ok: true, id: api.runtime.id, boot_id: bootId, version: manifest.version });
      scheduleReload(() => { api.runtime.reload(); });
      return false;
    }

    if (message.type === "dev_probe") {
      const keys = Object.keys(message);
      if (keys.length > 3 || keys.some((k) => k !== "version" && k !== "type" && k !== "files")) {
        return false;
      }
      const requestedFiles = message.files === undefined ? [] : message.files;
      if (!Array.isArray(requestedFiles) || requestedFiles.length > MAX_VERIFY_FILES
          || !requestedFiles.every(validRelativeFile)) {
        respond({ ok: false, error: "invalid_files" });
        return false;
      }
      (async () => {
        const files = {};
        for (const relPath of requestedFiles) {
          const response = await fetchImpl(api.runtime.getURL(relPath));
          if (!response.ok) throw new Error("fetch_failed");
          files[relPath] = await sha256Hex(await response.arrayBuffer(), subtle);
        }
        const manifest = api.runtime.getManifest();
        respond({
          ok: true,
          id: api.runtime.id,
          boot_id: bootId,
          manifest: {
            name: manifest.name,
            version: manifest.version,
            manifest_version: manifest.manifest_version,
            service_worker: manifest.background?.service_worker ?? null,
          },
          files,
        });
      })().catch(() => {
        respond({ ok: false, error: "probe_failed" });
      });
      return true;
    }

    return false;
  });
  return true;
}
