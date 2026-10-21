import { networkUrl } from "./protocol.js";

// Same bound as the product's CapturedFileInput ingress. The route/context bound
// is rechecked by Management after it acquires the actual route lease.
export const MAX_SELECTED_CAPTURE_BYTES = 64 * 1024;
const providerPattern = /^[A-Za-z0-9._-]{1,64}$/;

export function validateMediaSelection(value) {
  if (!value || typeof value !== "object" || Array.isArray(value)
      || Object.keys(value).length !== 2 || !Object.hasOwn(value, "provider") || !Object.hasOwn(value, "url")
      || typeof value.provider !== "string" || !providerPattern.test(value.provider) || typeof value.url !== "string"
      || networkUrl(value.url).href !== value.url) throw new Error("Invalid media selection.");
  return Object.freeze({ provider: value.provider, url: value.url });
}

// Select facts from this one scan, never a newly composed media object, quality
// guess, array position, alternate URL or fallback from original to preview.
export function selectNativeMedia(snapshot, selection) {
  if (!selection) return snapshot.media;
  if ((snapshot.provider ?? "browser") !== selection.provider) throw new Error("Selection provider changed.");
  const matches = snapshot.media.filter((item) => item?.url === selection.url);
  if (matches.length !== 1) throw new Error("Selection is absent or ambiguous.");
  return matches;
}
