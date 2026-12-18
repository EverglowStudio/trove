import { getTroveFfi, type MediaError } from "./bindings.ts";

// Each generated overload ties its variant to the corresponding payload.
export function mediaError(message: string, variant: MediaError["variant"]): MediaError {
  const { MediaError: MediaErrorCtor } = getTroveFfi();
  switch (variant) {
    case "Closed": return new MediaErrorCtor(message, variant, variant);
    case "Cancelled": return new MediaErrorCtor(message, variant, variant);
    case "Stale": return new MediaErrorCtor(message, variant, variant);
    case "SourceChanged": return new MediaErrorCtor(message, variant, variant);
    case "Busy": return new MediaErrorCtor(message, variant, variant);
    case "InvalidInput": return new MediaErrorCtor(message, variant, variant);
    case "Unsupported": return new MediaErrorCtor(message, variant, variant);
    case "Integrity": return new MediaErrorCtor(message, variant, variant);
    case "Io": return new MediaErrorCtor(message, variant, variant);
    case "Worker": return new MediaErrorCtor(message, variant, variant);
    case "Backend": return new MediaErrorCtor(message, variant, variant);
  }
}
