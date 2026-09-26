const imageExtensions = new Set(["png", "jpg", "jpeg", "gif", "tif", "tiff"]);

/** Host routing hints only; Rust still validates the source bytes and identity. */
export function isImageExtension(extension: string): boolean {
  return imageExtensions.has(extension.toLowerCase());
}

export function isImageFileName(name: string): boolean {
  const dot = name.lastIndexOf(".");
  return dot >= 0 && isImageExtension(name.slice(dot + 1));
}
