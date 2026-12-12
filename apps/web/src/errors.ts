import { trove_ffi, type MediaError } from "@trove/media-ui/bindings";

// Each generated overload ties its variant to the corresponding payload.
export function mediaError(message: string, variant: MediaError["variant"]): MediaError {
  switch (variant) {
    case "Closed": return new trove_ffi.MediaError(message, variant, variant);
    case "Cancelled": return new trove_ffi.MediaError(message, variant, variant);
    case "Stale": return new trove_ffi.MediaError(message, variant, variant);
    case "SourceChanged": return new trove_ffi.MediaError(message, variant, variant);
    case "Busy": return new trove_ffi.MediaError(message, variant, variant);
    case "InvalidInput": return new trove_ffi.MediaError(message, variant, variant);
    case "Unsupported": return new trove_ffi.MediaError(message, variant, variant);
    case "Integrity": return new trove_ffi.MediaError(message, variant, variant);
    case "Io": return new trove_ffi.MediaError(message, variant, variant);
    case "Worker": return new trove_ffi.MediaError(message, variant, variant);
    case "Backend": return new trove_ffi.MediaError(message, variant, variant);
  }
}
