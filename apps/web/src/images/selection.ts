import type { Api } from "../bindings.ts";

/** Thumbnail candidates use the same Rust hints as the full reader. */
export function isImageFileName(api: Api, name: string, mediaType: string | null = null): boolean {
  return api.mediaSelectionHint({ name, mediaType, platformKind: null }).tag === "Image";
}
