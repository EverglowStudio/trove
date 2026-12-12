import { uuidv7 } from "./uuidv7";
import { useCallback, useEffect, useMemo, useRef, useState, useSyncExternalStore } from "react";
import { createRoot } from "react-dom/client";
import { MediaPage } from "@trove/media-ui";
import { closeRuntime } from "@trove/media-ui/bindings";
import type { OpenItem, RemoteDraft } from "@trove/media-ui";
import { WebMediaHost } from "./host.ts";
import type { SourceInput } from "./source.ts";
import { takeLibraryBootstrap } from "./library/bootstrap.ts";
import { WebLibraryHost } from "./library/host.ts";
import { LibraryPanel, libraryImagePresentation } from "./library/panel.tsx";
import "@trove/media-ui/style.css";

import { BrowserThumbnails } from "./reader/thumbnails.ts";

const thumbnails = new BrowserThumbnails();
const host = new WebMediaHost();
const library = new WebLibraryHost(host, takeLibraryBootstrap());
// Only the page owns the platform. A single media or Library close must leave
// it available to other owners and to post-close observers.
async function shutdown() {
  const [report, mediaDrained] = await Promise.all([library.shutdown(), host.shutdown(), thumbnails.shutdown()]);
  const libraryDrained = report ? report.mediaDrained && report.clientLocalDrained : !library.getSnapshot().snapshot;
  if (mediaDrained && libraryDrained) await closeRuntime();
}

if (import.meta.env.MODE === "contract") {
  void import("./reader/evidence.ts").then(({ installUiEvidence }) => installUiEvidence(host, thumbnails));
  void import("./contracts.ts").then(({ installContracts }) => installContracts(host));
  void import("./library/evidence.ts").then(({ installLibraryEvidence }) => installLibraryEvidence(library));
}
interface FileChoice { item: OpenItem; input: SourceInput }

function App() {
  const view = useSyncExternalStore(host.subscribe, host.getSnapshot);
  const libraryView = useSyncExternalStore(library.subscribe, library.getSnapshot);
  const surface = useRef<HTMLDivElement>(null);
  const [choices, setChoices] = useState<FileChoice[]>([]);
  const choiceRef = useRef(choices);
  choiceRef.current = choices;
  const thumbnailMounts = useRef(new Map<string, HTMLElement>());
  const onThumbnail = useCallback((id: string, node: HTMLElement | null) => {
    if (node) thumbnailMounts.current.set(id, node); else thumbnailMounts.current.delete(id);
    queueMicrotask(() => { void thumbnails.set([...thumbnailMounts.current].flatMap(([id, mount]) => {
      const choice = choiceRef.current.find(value => value.item.id === id);
      return choice ? [{ id, input: choice.input, mount }] : [];
    })); });
  }, []);
  const open = (choice: FileChoice) => {
    void thumbnails.set([...thumbnailMounts.current].flatMap(([id, mount]) => {
      const selected = choiceRef.current.find(value => value.item.id === id);
      return selected ? [{ id, input: selected.input, mount }] : [];
    }));
    const mount = surface.current;
    if (mount) void library.closeMedia().then(() => host.open(choice.input, choice.item.id, mount));
  };
  const addFiles = (files: File[]) => {
    if (!files.length || view.busy || view.runtime !== "ready") return;
    const subtitles = files.filter(file => /\.vtt$/i.test(file.name)).map(file => ({ file, label: file.name.slice(0, 128), language: "und" }));
    const added: FileChoice[] = files.filter(file => !/\.vtt$/i.test(file.name) || files.length === 1).map(file => ({
      item: { id: uuidv7(), name: file.name, size: file.size, location: "This device" as const }, input: { file, videoSubtitles: subtitles },
    }));
    if (!added.length) return;
    choiceRef.current = added;
    setChoices(added);
    open(added[0]!);
  };
  const addRemote = (remote: RemoteDraft) => {
    const choice: FileChoice = { item: { id: uuidv7(), name: remote.name, size: Number(remote.size), location: "Media channel" }, input: { remote } };
    setChoices(current => [choice, ...current].slice(0, 64));
    open(choice);
  };
  useEffect(() => {
    const hide = (event: PageTransitionEvent) => {
      if (event.persisted) {
        void library.close();
        void thumbnails.set([]);
        void library.closeMedia();
      } else void shutdown();
    };
    window.addEventListener("pagehide", hide);
    return () => { window.removeEventListener("pagehide", hide); void shutdown(); };
  }, []);
  const items = useMemo(() => choices.map(choice => choice.item), [choices]);
  const presentation = libraryImagePresentation(library, libraryView.image);
  return <><LibraryPanel library={library} mount={surface} mediaView={view} /><MediaPage {...view} items={items} surface={surface} {...(presentation ? { presentation } : {})}
    onThumbnail={onThumbnail} onImageView={view => host.imageView(view)} onAnimate={enabled => host.animate(enabled)}
    onComicLayout={(mode, direction) => host.comicLayout(mode, direction)} onComicTurn={turn => host.comicTurn(turn)}
    onComicPage={rank => host.comicPage(rank)} onComicIndex={start => host.comicIndex(start)} onFiles={addFiles} onRemote={addRemote} onSelect={id => { const choice = choices.find(value => value.item.id === id); if (choice) open(choice); }}
    onClose={() => { void thumbnails.set([]); void library.closeMedia(); }} onCommand={command => host.command(command)} /></>;
}

createRoot(document.getElementById("root")!).render(<App />);
