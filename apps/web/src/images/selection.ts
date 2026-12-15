import type { Api } from "@trove/media-ui/bindings";

/** Thumbnail candidates use the same Rust hints as the full reader. */
export function isImageFileName(api: Api, name: string, mediaType: string | null = null): boolean {
  return api.mediaSelectionHint({ name, mediaType, platformKind: null }).tag === "Image";
}
