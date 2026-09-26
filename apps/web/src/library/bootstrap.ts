/** Supplied by the authenticated application bootstrap, never by a media URL. */
export interface LibraryBootstrap { workspaceId: string; url: string; token: string }

declare global { interface Window { __troveLibraryBootstrap?: LibraryBootstrap } }

export function takeLibraryBootstrap(): LibraryBootstrap | null {
  const connection = window.__troveLibraryBootstrap ?? null;
  delete window.__troveLibraryBootstrap;
  return connection;
}
