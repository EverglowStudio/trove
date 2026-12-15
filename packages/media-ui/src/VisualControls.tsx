import { useState } from "react";
import type { ImageState, ImageViewport, ComicCursor, ComicError, ComicInfo, ComicIndexPage, ComicReaderState, ComicMode, ComicDirection, ComicTurn } from "./bindings.ts";

export interface ComicViewState {
  info: ComicInfo | null;
  error: ComicError | null;
  reader: ComicReaderState | null;
  index: ComicIndexPage | null;
  pages: ReadonlyArray<{ rank: number; name: string; image: ImageState | null; error: string | null }>;
}
export interface VisualProps {
  image: ImageState | null;
  comic: ComicViewState | null;
  route: "source" | "image" | "comic" | "video";
  onImageView(view: ImageViewport): void;
  onAnimate(enabled: boolean): void;
  onComicLayout(mode: ComicMode, direction: ComicDirection): void;
  onComicTurn(turn: ComicTurn): void;
  onComicPage(rank: number): void;
  onComicIndex(cursor: ComicCursor): void;
}

export function ImageControls({ image, onImageView, onAnimate }: Pick<VisualProps, "image" | "onImageView" | "onAnimate">) {
  if (!image) return null;
  const view = image.viewport;
  const disabled = !image.canAdjustView;
  const move = (patch: Partial<ImageViewport>) => { if (view) onImageView({ ...view, ...patch }); };
  return <section className="image-controls" aria-label="Image controls">
    {view && <>
      <button className="button" onClick={() => move({ zoom: 1, centerX: .5, centerY: .5 })} disabled={disabled}>Fit image</button>
      <label>Zoom <input aria-label="Image zoom" type="range" min="1" max="8" step=".25" value={view.zoom} disabled={disabled}
        onChange={event => move({ zoom: Number(event.target.value) })} /><output>{view.zoom.toFixed(2)}×</output></label>
      <label>Horizontal <input aria-label="Image horizontal position" type="range" min="0" max="1" step=".01" value={view.centerX}
        disabled={disabled || view.zoom === 1} onChange={event => move({ centerX: Number(event.target.value) })} /></label>
      <label>Vertical <input aria-label="Image vertical position" type="range" min="0" max="1" step=".01" value={view.centerY}
        disabled={disabled || view.zoom === 1} onChange={event => move({ centerY: Number(event.target.value) })} /></label>
    </>}
    {image.metadata && <span>{image.metadata.width} × {image.metadata.height}</span>}
    {image.canAnimate && <button className="button" disabled={disabled} onClick={() => onAnimate(!image.animating)}>
      {image.animating ? "Pause animation" : "Play animation"}</button>}
    {image.derivative && <p className="capability-note" role="status">This image needs a derived preview ({image.derivative.reason}).
      The original has not been decoded or replaced.</p>}
    {(image.phase === "Unsupported" || image.phase === "Failed") && <p role="alert">Image preview unavailable: {image.error?.variant ?? image.phase}.</p>}
  </section>;
}

export function ComicControls(props: Pick<VisualProps, "comic" | "onComicLayout" | "onComicTurn" | "onComicPage" | "onComicIndex">) {
  const [draft, setDraft] = useState("");
  const comic = props.comic;
  const reader = comic?.reader;
  const index = comic?.index;
  if (!comic || !reader || reader.closed) return null;
  const layout = (mode: ComicMode, direction: ComicDirection) => props.onComicLayout(mode, direction);
  return <section className="comic-controls" aria-label="Comic controls">
    <div className="reader-toolbar">
      <button className="button" onClick={() => props.onComicTurn("Backward")} disabled={!reader.canTurnBackward}>Previous page</button>
      <span data-testid="comic-position">{reader.visible.map(rank => rank + 1).join(" · ")} / {reader.pageCount}</span>
      <button className="button" onClick={() => props.onComicTurn("Forward")} disabled={!reader.canTurnForward}>Next page</button>
      <label>Layout <select aria-label="Reading layout" value={reader.mode} onChange={event => layout(event.target.value as ComicMode, reader.direction)}>
        <option value="Paged">Single page</option><option value="DoublePage">Double page</option><option value="VerticalStrip">Vertical strip</option>
      </select></label>
      <label>Direction <select aria-label="Reading direction" value={reader.direction} onChange={event => layout(reader.mode, event.target.value as ComicDirection)}>
        <option value="LeftToRight">Left to right</option><option value="RightToLeft">Right to left</option>
      </select></label>
      <form onSubmit={event => { event.preventDefault(); const rank = Number(draft) - 1; if (Number.isInteger(rank) && rank >= 0 && rank < reader.pageCount) props.onComicPage(rank); }}>
        <input type="number" min="1" max={reader.pageCount} aria-label="Go to page" placeholder={String(reader.first + 1)} value={draft} onChange={event => setDraft(event.target.value)} />
        <button className="button">Go</button>
      </form>
    </div>
    {comic.info?.access === "SequentialReplay" && <p className="capability-note">This archive replays earlier entries on a cache miss. Backward navigation can take longer; decoder memory is unknown.</p>}
    <details><summary>Pages in natural order</summary>
      <nav className="comic-index" aria-label="Comic page index">{index?.pages.map((page, offset) => <button className="button" key={page.entry}
        aria-current={reader.visible.includes(index.first + offset) ? "page" : undefined}
        onClick={() => props.onComicPage(index.first + offset)}>{index.first + offset + 1}. {page.name} {page.availability !== "Readable" ? `(${page.availability})` : ""}</button>)}</nav>
      <div className="reader-toolbar"><button className="button" disabled={!index?.previous} onClick={() => { if (index?.previous) props.onComicIndex(index.previous); }}>Earlier entries</button>
        <button className="button" disabled={!index?.next} onClick={() => { if (index?.next) props.onComicIndex(index.next); }}>Later entries</button></div>
    </details>
    {comic.pages.filter(page => page.error || page.image?.derivative).map(page => <p key={page.rank} role="status">
      Page {page.rank + 1} ({page.name}): {page.error ?? `Derived preview required: ${page.image!.derivative!.reason}`}</p>)}
  </section>;
}
