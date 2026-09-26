import { useLayoutEffect, useRef, useState, useSyncExternalStore } from "react";
import type { RefObject } from "react";
import type { LibraryEntry } from "@trove/media-ui/bindings";
import type { WebLibraryHost } from "./host.ts";
import type { WebMediaHost } from "../host.ts";
import { thumbnailKey } from "./thumbnails.ts";
import "./style.css";

export function LibraryPanel({ library, mount, mediaView }: {
  library: WebLibraryHost; mount: RefObject<HTMLDivElement>; mediaView: ReturnType<WebMediaHost["getSnapshot"]>;
}) {
  const view = useSyncExternalStore(library.subscribe, library.getSnapshot);
  const snapshot = view.snapshot;
  const open = snapshot !== null && !snapshot.closed;
  const busy = view.opening || Boolean(snapshot?.loading || snapshot?.closing);
  const mediaBusy = mediaView.busy;
  const representation = mediaView.libraryInfo?.representation;
  const roi = view.image;
  const image = mediaView.route === "image" || mediaView.libraryInfo?.file.mediaType.startsWith("image/");
  return <section className="server-library" aria-label="Server library" aria-busy={busy}>
    <div className="server-library-heading">
      <h2>Library</h2>
      {!open && <button className="button" disabled={!view.configured || view.opening}
        onClick={() => { void library.open(); }}>{view.opening ? "Opening library…" : "Open library"}</button>}
      {open && <>
        <button className="button" disabled={busy || mediaBusy} onClick={() => { void library.showDirectory(null); }}>Library root</button>
        <button className="button" disabled={busy || mediaBusy} onClick={() => { void library.refresh(); }}>Refresh library</button>
        <button className="button" disabled={Boolean(snapshot.closing)} onClick={() => { void library.close(); }}>Close library</button>
      </>}
    </div>
    {!view.configured && <p>Connect a library through the application to browse server media.</p>}
    {open && <LibraryVideoControls library={library} mount={mount} disabled={busy || mediaBusy} />}
    {open && ((representation && (image || mediaView.previewPending)) || roi) && <div aria-label="Library image preview">
      <p data-testid="library-representation">{roi?.preview?.info.kind ?? representation?.tag}</p>
      {!roi && representation?.tag === "Preview" && representation.original.tag === "Cas"
        && <p data-testid="library-preview-original">Original CAS {representation.original.hash}</p>}
      <button className="button" disabled={busy || !library.canPreview()} data-testid="library-preview"
        onClick={() => { void library.previewImage(); }}>Request 1024px preview</button>
      <button className="button" disabled={busy || !library.canOpenOriginal()} data-testid="library-original"
        onClick={() => { void library.openOriginal(); }}>Open original</button>
      {roi?.preview && <p data-testid="library-preview-original">Original CAS {roi.preview.info.original.hash}</p>}
      {(mediaView.previewPending || roi?.snapshot.phase === "PreparingPreview") && <>
        <p role="status">Requesting image preview…</p>
        <button className="button" data-testid="library-preview-close" onClick={() => { void library.closeMedia(); }}>Close preview request</button>
      </>}
      <p>A whole-image preview is limited to 1024 pixels on its longest edge. Request detail for the current view. The original stays unchanged.</p>
      {roi?.snapshot.sourceValidationPending && <p role="status">Checking the current source…</p>}
      {roi && Boolean(roi.issue || roi.snapshot.error || roi.firstPlatformError) && <p role="alert">{imageIssue(roi.issue ?? roi.snapshot.error ?? roi.firstPlatformError)}</p>}
    </div>}
    {open && <details open onToggle={() => library.thumbnailVisibility()}>
      <summary>{snapshot.parentItemId === null ? "Root directory" : "Selected folder"} · {snapshot.entries.length} items on this page</summary>
      <ul className="server-library-entries" data-testid="library-entries">
        {snapshot.entries.map(entry => <LibraryRow key={thumbnailKey(entry)} entry={entry} library={library} mount={mount}
          disabled={busy || mediaBusy || (entry.kind !== "Folder" && entry.file === null)}
          phase={snapshot.thumbnails.rows.find(row => thumbnailKey(row.source) === thumbnailKey(entry))?.phase ?? null} />)}
      </ul>
      {view.thumbnails?.issue && <p role="alert" data-testid="library-thumbnail-error">Thumbnail unavailable ({view.thumbnails.issue}).</p>}
      {(view.thumbnails?.issue || snapshot.thumbnails.rows.some(row => row.phase === "Failed")) && <button className="button"
        disabled={busy || snapshot.thumbnails.closing} onClick={() => library.retryThumbnails()}>Retry visible thumbnails</button>}
      {!snapshot.entries.length && !snapshot.loading && <p>This directory is empty.</p>}
      <button className="button" disabled={busy || mediaBusy || !snapshot.hasMore} onClick={() => { void library.nextPage(); }}>Next library page</button>
    </details>}
    {(view.issue || snapshot?.error) && <p role="alert">{view.issue ?? "The library request failed. Refresh the directory to try again."}</p>}
    {snapshot?.closed && <p role="status">{view.closeReport?.firstError ? "Library closed with an error." : "Library closed."}</p>}
  </section>;
}

function LibraryVideoControls({ library, mount, disabled }: {
  library: WebLibraryHost; mount: RefObject<HTMLDivElement>; disabled: boolean;
}) {
  const view = useSyncExternalStore(library.subscribe, library.getSnapshot);
  const [item, setItem] = useState("");
  const video = view.video;
  const files = view.snapshot?.entries.filter(entry => entry.kind === "File" && entry.file) ?? [];
  const selected = files.find(entry => entry.itemId === item);
  return <details className="library-video-controls" open={Boolean(video)}>
    <summary>Make an MP4</summary>
    <p>Choose a file, inspect its tracks, then select the tracks to copy. The original stays unchanged.</p>
    {!video && <div className="library-video-source">
      <label>Video file<select aria-label="Video file" disabled={disabled} value={selected ? item : ""} onChange={event => setItem(event.target.value)}>
        <option value="">Choose a file on this page</option>
        {files.map(entry => <option key={thumbnailKey(entry)} value={entry.itemId}>{entry.displayName}</option>)}
      </select></label>
      <button className="button" disabled={disabled || !selected} onClick={() => {
        if (selected && mount.current) void library.inspectVideo(selected, mount.current);
      }}>Inspect video tracks</button>
    </div>}
    {video && <>
      <p role="status">{video.phase === "Inspecting" ? "Inspecting video tracks…" : video.phase === "Remuxing" ? "Creating MP4…"
        : video.phase === "Closing" ? "Finishing video work…" : video.name}</p>
      {video.tracks.length > 0 && <fieldset disabled={disabled || video.phase !== "Choosing" || video.retiring}>
        <legend>Tracks to include</legend>
        {video.tracks.map(track => <label key={track.index} className="library-video-track">
          <input type="checkbox" aria-label={`Track ${track.index} ${track.kind}`} checked={video.selected.includes(track.index)}
            disabled={track.kind === "Other"} onChange={event => library.selectVideoTrack(track.index, event.target.checked)} />
          <span>Track {track.index} · {track.kind} · {track.codec}
            {track.width !== null && track.height !== null ? ` · ${track.width}×${track.height}` : ""}
            {track.sampleRate !== null ? ` · ${track.sampleRate} Hz` : ""}
            {track.channels !== null ? ` · ${track.channels} channels` : ""}</span>
        </label>)}
      </fieldset>}
      {Boolean(video.issue || video.cleanupErrors.length) && <p role="alert">Video work failed. Close it before trying again.</p>}
      <button className="button" disabled={disabled || video.phase !== "Choosing" || video.pending !== 0 || video.selected.length === 0}
        onClick={() => { if (mount.current) void library.createMp4(mount.current); }}>Create MP4</button>
      <button className="button" disabled={video.retiring} onClick={() => { void library.closeVideo(); }}>
        {video.pending ? "Cancel video work" : "Close video options"}
      </button>
    </>}
  </details>;
}

function LibraryRow({ entry, library, mount, disabled, phase }: {
  entry: LibraryEntry; library: WebLibraryHost; mount: RefObject<HTMLDivElement>; disabled: boolean; phase: string | null;
}) {
  const thumbnail = useRef<HTMLSpanElement>(null);
  useLayoutEffect(() => {
    const node = thumbnail.current;
    return node ? library.mountThumbnail(entry.itemId, entry.entryId, node) : undefined;
  }, [library, entry.itemId, entry.entryId]);
  return <li data-library-item={entry.itemId} data-library-entry={entry.entryId ?? ""} data-testid={`library-item-${entry.itemId}`}>
    <button className="button" disabled={disabled} onClick={() => {
      if (entry.kind === "Folder") void library.showDirectory(entry.itemId);
      else if (mount.current) void library.openItem(entry, mount.current);
    }}>
      <span ref={thumbnail} className="library-thumbnail-slot" data-thumbnail-key={thumbnailKey(entry)} data-thumbnail-phase={phase ?? "None"} aria-hidden="true">
        <span className="library-thumbnail-placeholder">{entry.kind === "Folder" ? "Folder" : entry.file?.mediaType.startsWith("image/") ? "Image" : entry.kind}</span>
      </span>
      <strong>{entry.displayName}</strong>
      <span>{entry.kind === "Folder" ? "Folder" : entry.file ? `${entry.file.size.toString()} bytes` : entry.kind}</span>
    </button>
  </li>;
}

function imageIssue(error: unknown): string {
  const variant = error && typeof error === "object" && "variant" in error ? error.variant : null;
  return typeof variant === "string" ? `Image operation failed (${variant}).` : "The image renderer could not finish. Close it before opening another image.";
}

export function LibraryImageControls({ library }: { library: WebLibraryHost }) {
  const image = useSyncExternalStore(library.subscribe, library.getSnapshot).image;
  if (!image) return null;
  const view = image.snapshot;
  const viewport = view.viewport;
  const disabled = image.retiring || !viewport || view.sourceValidationPending;
  return <div className="library-image-controls" aria-label="Library image controls">
    <label>Zoom<input aria-label="Library image zoom" type="range" min="1" max="8" step="0.25"
      disabled={disabled} value={viewport?.zoom ?? 1} onChange={event => library.imageView({ zoom: Number(event.target.value) })} /></label>
    <label>Horizontal<input aria-label="Library image horizontal" type="range" min="0" max="1" step="0.01"
      disabled={disabled} value={viewport?.centerX ?? .5} onChange={event => library.imageView({ centerX: Number(event.target.value) })} /></label>
    <label>Vertical<input aria-label="Library image vertical" type="range" min="0" max="1" step="0.01"
      disabled={disabled} value={viewport?.centerY ?? .5} onChange={event => library.imageView({ centerY: Number(event.target.value) })} /></label>
    <button className="button" data-testid="library-detail" disabled={disabled || !view.originalMetadata || view.pendingEpoch === view.viewEpoch}
      onClick={() => { void library.imageDetail(); }}>Request detail</button>
    {image.detail?.visible && image.detail.complete && <span className="library-image-quality" data-testid="library-detail-quality">
      {image.detail.placement?.resolutionLimited ? "Detail · source resolution limit" : "Detail"}
    </span>}
  </div>;
}

/** Present the actual Library snapshot without fabricating the Original's ImageState. */
export function libraryImagePresentation(library: WebLibraryHost, image: ReturnType<WebLibraryHost["getSnapshot"]>["image"]) {
  if (!image) return undefined;
  const phase = image.snapshot.phase;
  const loading = ["PreparingPreview", "LoadingDetail"].includes(phase) || image.snapshot.sourceValidationPending;
  const label = image.detail?.visible && image.detail.complete ? "Detail" : image.preview?.visible ? "Preview" : phase;
  const error = image.snapshot.error ?? image.issue ?? image.firstPlatformError;
  return { phase, label, loading, canClose: !image.disposed && !image.retiring,
    description: "Library image · immutable original · derived PNG",
    controls: <LibraryImageControls library={library} />,
    onZoom: (factor: number) => library.imageZoom(factor),
    overlay: phase === "Closed" ? <div className="stage-message">Image closed.</div>
      : error && !image.preview?.visible ? <div className="stage-message" role="alert">{imageIssue(error)}</div>
        : !image.preview?.visible && loading ? <div className="stage-message loading-message"><span className="spinner" />{phase}</div> : null };
}
