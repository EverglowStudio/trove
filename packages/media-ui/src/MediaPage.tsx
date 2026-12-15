import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import type { ReactNode, RefObject } from "react";
import { ComicControls, ImageControls } from "./VisualControls.tsx";
import type { VisualProps } from "./VisualControls.tsx";
import type { FileThumbnailPage, MediaCommand, MediaState } from "./bindings.ts";

export interface OpenItem { id: string; name: string; size: number; location: "This device" | "Media channel" }
export interface RemoteDraft { path: string; version: string; size: string; name: string }
export interface MediaPageProps extends VisualProps {
  state: MediaState | null;
  runtime: "loading" | "ready" | "unavailable";
  issue: string | null;
  items: readonly OpenItem[];
  selectedId: string | null;
  busy: boolean;
  surface: RefObject<HTMLDivElement>;
  presentation?: {
    phase: string; label: string; loading: boolean; canClose: boolean; description: string;
    controls: ReactNode; overlay: ReactNode; onZoom(factor: number): void;
  };
  onFiles(files: File[]): void;
  onRemote(draft: RemoteDraft): void;
  onSelect(id: string): void;
  filePage(total: number, page: number): FileThumbnailPage;
  onThumbnail(id: string, mount: HTMLElement | null): void;
  onClose(): void;
  onCommand(command: MediaCommand): void;
}

const seconds = (value: bigint | null | undefined) => Number(value ?? 0n) / 1_000_000;
function time(value: number): string {
  if (!Number.isFinite(value)) return "0:00";
  return `${Math.floor(value / 60)}:${String(Math.floor(value % 60)).padStart(2, "0")}`;
}
function size(value: number): string {
  return value < 1_048_576 ? `${Math.ceil(value / 1024)} KB` : `${(value / 1_048_576).toFixed(1)} MB`;
}
function phaseLabel(state: MediaState | null, runtime: MediaPageProps["runtime"]): string {
  if (runtime === "loading") return "Starting…";
  if (runtime === "unavailable") return "Unavailable";
  if (!state) return "Ready to open";
  return { Opening: "Opening…", Ready: "Ready", Playing: "Playing", Paused: "Paused", Seeking: "Seeking…",
    Buffering: "Buffering…", Ended: "Finished", Unsupported: "Unsupported media", Failed: "Could not open",
    Closing: "Closing…", Closed: "Closed" }[state.phase];
}

export function MediaPage(props: MediaPageProps) {
  const picker = useRef<HTMLInputElement>(null);
  const remote = useRef<HTMLDialogElement>(null);
  const [dragging, setDragging] = useState(false);
  const [seekDraft, setSeekDraft] = useState<number | null>(null);
  const [filePage, setFilePage] = useState(0);
  useEffect(() => setFilePage(0), [props.items]);
  const range = useMemo(() => props.runtime === "ready" && props.items.length > 0
    ? props.filePage(props.items.length, filePage) : null, [props.runtime, props.filePage, props.items.length, filePage]);
  const visibleItems = range ? props.items.slice(range.start, range.end) : [];
  const active = props.items.find(item => item.id === props.selectedId);
  const state = props.state;
  const comicFailure = props.comic?.error && state?.phase !== "Closed" ? (props.comic.error.variant === "Unsupported" ? "Unsupported" : "Failed") : null;
  const phase = props.presentation?.phase ?? props.image?.phase ?? comicFailure ?? (props.comic?.reader ? (props.comic.reader.closed ? "Closed" : "Reading") : state?.phase);
  const loading = props.presentation?.loading ?? (props.busy || (props.route === "image" && ["Probing", "AwaitingMetadata"].includes(props.image?.phase ?? "Probing"))
    || (props.route === "comic" && !props.comic?.info && !props.issue) || (["source", "video"].includes(props.route) && phase === "Opening" && !props.issue));
  const label = props.presentation?.label ?? (props.image ? props.image.phase : comicFailure ?? (props.comic?.reader ? (props.comic.reader.closed ? "Closed" : "Reading") : phaseLabel(state, props.runtime)));
  useEffect(() => setSeekDraft(null), [props.selectedId, state?.generation]);
  const video = !props.presentation && state?.capabilities?.kind === "Video";
  const duration = seconds(state?.capabilities?.durationUs);
  const position = seconds(state?.observedPositionUs);
  const canControl = state?.canControlVideo === true;
  const choose = () => picker.current?.click();
  const commitSeek = (value: number) => {
    setSeekDraft(null);
    props.onCommand({ tag: "Seek", positionUs: BigInt(Math.round(value * 1_000_000)) });
  };

  return <div className="media-app" onDragOver={event => { event.preventDefault(); setDragging(true); }}
    onDragLeave={event => { if (!event.currentTarget.contains(event.relatedTarget as Node | null)) setDragging(false); }}
    onDrop={event => { event.preventDefault(); setDragging(false); props.onFiles(Array.from(event.dataTransfer.files)); }}>
    <header className="app-header">
      <a className="brand" href="./" aria-label="Trove home"><span className="brand-mark" aria-hidden="true">t</span>Trove<span className="brand-divider" /> <span className="brand-section">Media</span></a>
      <div className="header-actions">
        <button className="button button-quiet channel-action" onClick={() => remote.current?.showModal()} disabled={props.runtime !== "ready" || props.busy}>Open channel</button>
        <button className="button button-primary" onClick={choose} disabled={props.runtime !== "ready" || props.busy}><span aria-hidden="true">＋</span> Open files</button>
      </div>
      <input ref={picker} className="sr-only" type="file" multiple aria-label="Choose media files"
        onChange={event => { props.onFiles(Array.from(event.target.files ?? [])); event.target.value = ""; }} />
    </header>

    <aside className="library-panel" aria-label="Open files">
      <div className="section-heading"><h2>In this window</h2><span>{props.items.length}</span></div>
      {props.items.length ? <nav className="file-list" aria-label="Media files">
        {visibleItems.map(item => <FileRow key={item.id} item={item} selected={item.id === props.selectedId}
          busy={props.busy} onSelect={props.onSelect} onThumbnail={props.onThumbnail} />)}
      </nav> : <div className="library-empty"><p>Your open files appear here.</p><p>Drop images, comic archives or videos to begin. Select a video with its WebVTT files to add subtitles.</p></div>}
      {range && range.pageCount > 1 && <nav className="file-pagination" aria-label="File pages">
        <button className="button" disabled={range.index === 0} onClick={() => setFilePage(range.index - 1)}>Previous files</button>
        <span>{range.index + 1} / {range.pageCount}</span>
        <button className="button" disabled={range.index + 1 === range.pageCount} onClick={() => setFilePage(range.index + 1)}>Next files</button>
      </nav>}
      <div className="library-footnote"><span className="privacy-dot" /> Local files stay on this device.</div>
    </aside>

    <main className="viewer-panel">
      <div className="viewer-heading"><div><p className="eyebrow">{active?.location ?? "Your media, in view"}</p><h1>{active?.name ?? "A little room to explore."}</h1></div>
        <button className="button button-quiet" onClick={props.onClose} disabled={props.presentation ? !props.presentation.canClose : !state || phase === "Closed" || props.busy}>Close</button>
      </div>
      <div className={`media-stage ${dragging ? "dragging" : ""}`} aria-label="Media viewer" aria-busy={loading || phase === "Closing"} tabIndex={0} onKeyDown={event => {
          if (!props.comic?.reader || !["ArrowLeft", "ArrowRight"].includes(event.key)) return;
          event.preventDefault();
          props.onComicTurn(event.key === "ArrowRight" ? props.comic.reader.rightTurn : props.comic.reader.leftTurn);
        }} onWheel={event => {
          if (props.presentation && event.ctrlKey) { event.preventDefault(); props.presentation.onZoom(event.deltaY > 0 ? .8 : 1.25); return; }
          if (!props.image?.viewport || !event.ctrlKey) return;
          props.onImageView({ ...props.image.viewport, zoom: Math.max(1, Math.min(8, props.image.viewport.zoom * (event.deltaY > 0 ? .8 : 1.25))) });
        }}>
        <div ref={props.surface} className="native-surface" />
        {props.presentation ? props.presentation.overlay : <>
        {(!state || phase === "Closed") && <div className="stage-message empty-message">
          <div className="empty-art" aria-hidden="true"><span className="art-sun" /><span className="art-hill art-hill-back" /><span className="art-hill" /></div>
          <h2>{phase === "Closed" ? "All clear." : "Open something worth a closer look."}</h2>
          <p>{phase === "Closed" ? "Choose a file from the list, or bring in something new." : "Images, comics and videos, with space to see the details."}</p>
          <button className="button button-primary" onClick={choose} disabled={props.runtime !== "ready" || props.busy}>Choose a file</button>
          <span className="drop-hint">or drop files anywhere</span>
        </div>}
        {(loading || phase === "Closing") && <div className="stage-message loading-message"><span className="spinner" />{label}</div>}
        {(phase === "Failed" || phase === "Unsupported") && <div className="stage-message"><span className="error-glyph" aria-hidden="true">!</span><h2>{phase === "Unsupported" ? "This file needs another viewer." : "We couldn’t open this media."}</h2><p>{phase === "Unsupported" ? "This browser surface supports common photos and videos. Try another file." : "The file may be incomplete, unavailable, or no longer match the selected version."}</p><button className="button" onClick={props.onClose}>Close media</button></div>}
        </>}
        {dragging && <div className="drop-overlay">Drop to open</div>}
      </div>

      {props.presentation ? props.presentation.controls : <><ImageControls {...props} /><ComicControls {...props} /></>}
      {video && <div className="playback-controls" aria-label="Playback controls">
        <button className="icon-button" aria-label={state.desired.intent === "Playing" ? "Pause" : "Play"} disabled={!canControl}
          onClick={() => props.onCommand({ tag: state.desired.intent === "Playing" ? "Pause" : "Play" })}>{state.desired.intent === "Playing" ? "Ⅱ" : "▶"}</button>
        <span className="playback-time">{time(seekDraft ?? position)}</span>
        <input aria-label="Seek" type="range" min="0" max={duration || 1} step="0.05" value={Math.min(duration || 1, seekDraft ?? position)} disabled={!canControl || !duration}
          onChange={event => setSeekDraft(Number(event.target.value))} onPointerUp={event => commitSeek(Number(event.currentTarget.value))}
          onKeyUp={event => { if (["ArrowLeft", "ArrowRight", "Home", "End", "PageUp", "PageDown"].includes(event.key)) commitSeek(Number(event.currentTarget.value)); }} />
        <span className="playback-time duration">{time(duration)}</span>
        <select aria-label="Playback speed" value={state.desired.rate} disabled={!canControl}
          onChange={event => props.onCommand({ tag: "SetRate", rate: Number(event.target.value) })}>
          {[0.5, 1, 1.5, 2, 4].map(rate => <option key={rate} value={rate}>{rate}×</option>)}
        </select>
      </div>}
      {video && <div className="track-controls">{(["Audio", "Subtitle"] as const).map(kind => <label key={kind}>{kind === "Audio" ? "Audio track" : "Subtitles"}
        <select aria-label={kind === "Audio" ? "Audio track" : "Subtitles"} disabled={!canControl}
          value={(kind === "Audio" ? state.desired.audioTrack : state.desired.subtitleTrack) ?? ""}
          onChange={event => props.onCommand({ tag: "SelectTrack", kind, id: event.target.value || null })}>
          <option value="">{kind === "Audio" ? "Default" : "Off"}</option>
          {state.capabilities?.tracks.filter(track => track.kind === kind).map(track => <option key={track.id} value={track.id}>{track.label}</option>)}
        </select></label>)}</div>}
      <footer className="viewer-footer"><span role="status" data-testid="media-phase" data-phase={phase ?? "Empty"}><span className={`status-dot ${phase === "Failed" || phase === "Unsupported" ? "status-error" : ""}`} />{label}</span><span>{props.presentation?.description ?? (active ? `${size(active.size)} · ${video ? "Video" : props.route === "image" ? "Image" : props.route === "comic" ? "Comic archive" : "Original file"}` : "Nothing leaves your device unless you open a media channel.")}</span></footer>
      {props.issue && <p className="issue-banner" role="alert">{props.issue}</p>}
    </main>

    <dialog ref={remote} className="channel-dialog">
      <form onSubmit={event => { event.preventDefault(); const data = new FormData(event.currentTarget); props.onRemote({ path: String(data.get("path")), version: String(data.get("version")), size: String(data.get("size")), name: String(data.get("name")) }); remote.current?.close(); }}>
        <div className="dialog-heading"><h2>Open a media channel</h2><button className="icon-button" aria-label="Cancel channel" type="button" onClick={() => remote.current?.close()}>×</button></div>
        <p>Use a version fixed by your media server. Small previews up to 8 MB can open here.</p>
        <label>Media name<input name="name" required maxLength={240} placeholder="Summer afternoon.mp4" /></label>
        <label>Server path<input name="path" required placeholder="/media/channel/…" autoComplete="off" /></label>
        <label>Version (strong ETag)<input name="version" required placeholder={'"version-id"'} autoComplete="off" /></label>
        <label>Size in bytes<input name="size" required type="number" min="1" max="8388608" step="1" /></label>
        <p className="channel-note">Uses this server’s authenticated session. Redirects and changing versions are rejected.</p>
        <button className="button button-primary" type="submit">Open preview</button>
      </form>
    </dialog>
  </div>;
}

function FileRow({ item, selected, busy, onSelect, onThumbnail }: { item: OpenItem; selected: boolean; busy: boolean;
  onSelect(id: string): void; onThumbnail(id: string, mount: HTMLElement | null): void }) {
  const thumbnail = useCallback((node: HTMLSpanElement | null) => onThumbnail(item.id, node), [item.id, onThumbnail]);
  return <button className={`file-row ${selected ? "selected" : ""}`} aria-current={selected ? "true" : undefined}
    onClick={() => onSelect(item.id)} disabled={busy}>
    <span className="file-thumbnail" ref={thumbnail} aria-hidden="true" />
    <span className="file-description"><strong>{item.name}</strong><span>{size(item.size)} · {item.location}</span></span>
    {selected && <span className="selection-dot" aria-hidden="true" />}
  </button>;
}
