import { useCallback, useEffect, useMemo, useRef, useState, useSyncExternalStore } from "react";
import { createRoot } from "react-dom/client";
import { MediaPage } from "@trove/media-ui";
import type { OpenItem, RemoteDraft } from "@trove/media-ui";
import { WebMediaHost } from "./host.ts";
import type { SourceInput } from "./source.ts";
import "@trove/media-ui/style.css";

import { BrowserThumbnails } from "./reader/thumbnails.ts";

const thumbnails = new BrowserThumbnails();
const host = new WebMediaHost();
if (import.meta.env.MODE === "contract") {
  void import("./reader/evidence.ts").then(({ installUiEvidence }) => installUiEvidence(host, thumbnails));
  void import("./contracts.ts").then(({ installContracts }) => installContracts(host));
}
interface FileChoice { item: OpenItem; input: SourceInput }

function App() {
  const view = useSyncExternalStore(host.subscribe, host.getSnapshot);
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
    if (surface.current) void host.open(choice.input, choice.item.id, surface.current);
  };
  const addFiles = (files: File[]) => {
    if (!files.length || view.busy || view.runtime !== "ready") return;
    const subtitles = files.filter(file => /\.vtt$/i.test(file.name)).map(file => ({ file, label: file.name.slice(0, 128), language: "und" }));
    const added: FileChoice[] = files.filter(file => !/\.vtt$/i.test(file.name) || files.length === 1).map(file => ({
      item: { id: crypto.randomUUID(), name: file.name, size: file.size, location: "This device" as const }, input: { file, videoSubtitles: subtitles },
    }));
    if (!added.length) return;
    choiceRef.current = added;
    setChoices(added);
    open(added[0]!);
  };
  const addRemote = (remote: RemoteDraft) => {
    const choice: FileChoice = { item: { id: crypto.randomUUID(), name: remote.name, size: Number(remote.size), location: "Media channel" }, input: { remote } };
    setChoices(current => [choice, ...current].slice(0, 64));
    open(choice);
  };
  useEffect(() => {
    const hide = () => { void thumbnails.set([]); void host.close(); };
    window.addEventListener("pagehide", hide);
    return () => { window.removeEventListener("pagehide", hide); void thumbnails.set([]); void host.shutdown(); };
  }, []);
  const items = useMemo(() => choices.map(choice => choice.item), [choices]);
  return <MediaPage {...view} items={items} surface={surface}
    onThumbnail={onThumbnail} onImageView={view => host.imageView(view)} onAnimate={enabled => host.animate(enabled)}
    onComicLayout={(mode, direction) => host.comicLayout(mode, direction)} onComicTurn={turn => host.comicTurn(turn)}
    onComicPage={rank => host.comicPage(rank)} onComicIndex={start => host.comicIndex(start)} onFiles={addFiles} onRemote={addRemote} onSelect={id => { const choice = choices.find(value => value.item.id === id); if (choice) open(choice); }}
    onClose={() => { void thumbnails.set([]); void host.close(); }} onCommand={command => host.command(command)} />;
}

createRoot(document.getElementById("root")!).render(<App />);
