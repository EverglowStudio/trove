import { useEffect, useRef, useState, useSyncExternalStore } from "react";
import { createRoot } from "react-dom/client";
import { MediaPage } from "@trove/media-ui";
import type { OpenItem, RemoteDraft } from "@trove/media-ui";
import { WebMediaHost } from "./host.ts";
import type { SourceInput } from "./source.ts";
import "@trove/media-ui/style.css";

const host = new WebMediaHost();
if (import.meta.env.MODE === "contract") {
  void import("./contracts.ts").then(({ installContracts }) => installContracts(host));
}
interface FileChoice { item: OpenItem; input: SourceInput }

function App() {
  const view = useSyncExternalStore(host.subscribe, host.getSnapshot);
  const surface = useRef<HTMLDivElement>(null);
  const [choices, setChoices] = useState<FileChoice[]>([]);
  const open = (choice: FileChoice) => {
    if (surface.current) void host.open(choice.input, choice.item.id, surface.current);
  };
  const addFiles = (files: File[]) => {
    if (!files.length || view.busy || view.runtime !== "ready") return;
    const added = files.slice(0, 64).map(file => ({
      item: { id: crypto.randomUUID(), name: file.name, size: file.size, location: "This device" as const }, input: { file },
    }));
    setChoices(added);
    open(added[0]!);
  };
  const addRemote = (remote: RemoteDraft) => {
    const choice: FileChoice = { item: { id: crypto.randomUUID(), name: remote.name, size: Number(remote.size), location: "Media channel" }, input: { remote } };
    setChoices(current => [choice, ...current].slice(0, 64));
    open(choice);
  };
  useEffect(() => {
    const hide = () => { void host.close(); };
    window.addEventListener("pagehide", hide);
    return () => { window.removeEventListener("pagehide", hide); void host.shutdown(); };
  }, []);
  return <MediaPage {...view} items={choices.map(choice => choice.item)} surface={surface}
    onFiles={addFiles} onRemote={addRemote} onSelect={id => { const choice = choices.find(value => value.item.id === id); if (choice) open(choice); }}
    onClose={() => { void host.close(); }} onCommand={command => host.command(command)} />;
}

createRoot(document.getElementById("root")!).render(<App />);
