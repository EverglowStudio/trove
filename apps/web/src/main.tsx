import { uuidv7 } from "./uuidv7";
import { useCallback, useEffect, useMemo, useRef, useState, useSyncExternalStore } from "react";
import { createRoot } from "react-dom/client";
import { MediaPage } from "@trove/media-ui";
import type { OpenItem, RemoteDraft } from "@trove/media-ui";
import type { InspectorMemberSummary, ViewRow } from "@trove/panels";
import { closeWebBindings, fileThumbnailPage } from "./bindings.ts";
import { WebMediaHost } from "./host.ts";
import type { SourceInput } from "./source.ts";
import { takeLibraryBootstrap } from "./library/bootstrap.ts";
import { WebLibraryHost } from "./library/host.ts";
import { LibraryPanel, libraryImagePresentation } from "./library/panel.tsx";
import { BrowserThumbnails } from "./reader/thumbnails.ts";
import { TroveUiWorkerClient } from "./worker/client.ts";
import { WebWorkspaceView } from "./workspace/WebWorkspaceView.tsx";
import "./style.css";

type WebAppSurface = "media" | "workspace";

function readInitialSurface(): WebAppSurface {
  const hash = window.location.hash.toLowerCase();
  const params = new URLSearchParams(window.location.search);
  if (hash.startsWith("#/workspace") || params.get("surface") === "workspace") {
    return "workspace";
  }
  return "media";
}

const initialBootstrap = takeLibraryBootstrap();
const thumbnails = new BrowserThumbnails();
const host = new WebMediaHost({ autoStart: false });
const library = new WebLibraryHost(host, initialBootstrap);
let workerClient: TroveUiWorkerClient | null = null;

function ensureWorkerClient(): TroveUiWorkerClient {
  if (!workerClient || workerClient.isClosed) {
    workerClient = new TroveUiWorkerClient();
  }
  return workerClient;
}

// Host-controlled initialization for the default media stage (never triggered by importing bindings).
void host.start();

// Only the page owns the platform. A single media or Library close must leave
// it available to other owners and to post-close observers.
async function shutdown() {
  const activeWorker = workerClient;
  workerClient = null;
  const [report, mediaDrained] = await Promise.all([
    library.shutdown(),
    host.shutdown(),
    thumbnails.shutdown(),
    activeWorker ? activeWorker.close() : Promise.resolve(null),
  ]);
  const libraryDrained = report ? report.mediaDrained && report.clientLocalDrained : !library.getSnapshot().snapshot;
  if (mediaDrained && libraryDrained) await closeWebBindings();
}

if (import.meta.env.MODE === "contract") {
  void import("./reader/evidence.ts").then(({ installUiEvidence }) => installUiEvidence(host, thumbnails));
  void import("./contracts.ts").then(({ installContracts }) => installContracts(host));
  void import("./library/evidence.ts").then(({ installLibraryEvidence }) => installLibraryEvidence(library));
}

interface FileChoice { item: OpenItem; input: SourceInput }

function App() {
  const [surfaceMode, setSurfaceMode] = useState<WebAppSurface>(readInitialSurface);
  const view = useSyncExternalStore(host.subscribe, host.getSnapshot);
  const libraryView = useSyncExternalStore(library.subscribe, library.getSnapshot);
  const surface = useRef<HTMLDivElement>(null);
  const [choices, setChoices] = useState<FileChoice[]>([]);
  const choiceRef = useRef(choices);
  choiceRef.current = choices;
  const thumbnailMounts = useRef(new Map<string, HTMLElement>());

  const activeWorkerClient = useMemo(
    () => (surfaceMode === "workspace" ? ensureWorkerClient() : null),
    [surfaceMode],
  );

  const switchSurface = useCallback((next: WebAppSurface) => {
    setSurfaceMode(next);
    const nextHash = next === "workspace" ? "#/workspace" : "#/media";
    if (window.location.hash !== nextHash) {
      window.history.replaceState(null, "", nextHash);
    }
  }, []);

  useEffect(() => {
    const onHashChange = () => setSurfaceMode(readInitialSurface());
    window.addEventListener("hashchange", onHashChange);
    return () => window.removeEventListener("hashchange", onHashChange);
  }, []);

  const refreshThumbnails = useCallback(() => {
    void thumbnails.set([...thumbnailMounts.current].flatMap(([id, mount]) => {
      const choice = choiceRef.current.find(value => value.item.id === id);
      return choice ? [{ input: choice.input, mount }] : [];
    }));
  }, []);
  const onThumbnail = useCallback((id: string, node: HTMLElement | null) => {
    if (node) thumbnailMounts.current.set(id, node); else thumbnailMounts.current.delete(id);
    refreshThumbnails();
  }, [refreshThumbnails]);
  const open = (choice: FileChoice) => {
    refreshThumbnails();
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

  const openWorkspaceMediaRow = useCallback((row: ViewRow) => {
    if (activeWorkerClient && row.media_ref) {
      void activeWorkerClient
        .openMediaTarget({
          itemId: row.media_ref.file_id,
          entryId: row.binding?.binding_id ?? row.row_id,
          displayName: row.title,
          expectedHash: row.media_ref.expected_hash,
          expectedSize: row.media_ref.expected_size,
          mediaType: row.media_ref.media_type,
        })
        .catch(() => {});
    }
    switchSurface("media");
  }, [activeWorkerClient, switchSurface]);

  const openWorkspaceMember = useCallback((member: InspectorMemberSummary) => {
    if (activeWorkerClient) {
      void activeWorkerClient
        .openMediaTarget({
          itemId: member.file_id,
          entryId: member.binding_id,
          displayName: member.title,
          expectedHash: member.expected_hash,
          expectedSize: member.expected_size,
          mediaType: member.media_kind === "video" ? "video/mp4" : "image/png",
        })
        .catch(() => {});
    }
    switchSurface("media");
  }, [activeWorkerClient, switchSurface]);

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

  return (
    <>
      <nav className="web-surface-bar" aria-label="Application surface" data-testid="web-surface-bar">
        <div className="web-surface-nav" role="tablist" aria-label="Web surfaces">
          <button
            type="button"
            role="tab"
            aria-selected={surfaceMode === "media"}
            className={surfaceMode === "media" ? "trove-btn trove-btn-primary" : "trove-btn"}
            data-testid="surface-tab-media"
            onClick={() => switchSurface("media")}
          >
            Media Stage
          </button>
          <button
            type="button"
            role="tab"
            aria-selected={surfaceMode === "workspace"}
            className={surfaceMode === "workspace" ? "trove-btn trove-btn-primary" : "trove-btn"}
            data-testid="surface-tab-workspace"
            onClick={() => switchSurface("workspace")}
          >
            Library &amp; Rating Workspace
          </button>
        </div>
      </nav>

      {surfaceMode === "workspace" && activeWorkerClient ? (
        <WebWorkspaceView
          client={activeWorkerClient}
          remoteBootstrap={initialBootstrap}
          onOpenMediaRow={openWorkspaceMediaRow}
          onOpenMember={openWorkspaceMember}
          onSwitchToMediaStage={() => switchSurface("media")}
        />
      ) : (
        <>
          <LibraryPanel library={library} mount={surface} mediaView={view} />
          <MediaPage
            {...view}
            items={items}
            surface={surface}
            {...(presentation ? { presentation } : {})}
            filePage={fileThumbnailPage}
            onThumbnail={onThumbnail}
            onImageView={view => host.imageView(view)}
            onAnimate={enabled => host.animate(enabled)}
            onComicLayout={(mode, direction) => host.comicLayout(mode, direction)}
            onComicTurn={turn => host.comicTurn(turn)}
            onComicPage={rank => host.comicPage(rank)}
            onComicIndex={start => host.comicIndex(start)}
            onFiles={addFiles}
            onRemote={addRemote}
            onSelect={id => { const choice = choices.find(value => value.item.id === id); if (choice) open(choice); }}
            onClose={() => { void thumbnails.set([]); void library.closeMedia(); }}
            onCommand={command => host.command(command)}
          />
        </>
      )}
    </>
  );
}

createRoot(document.getElementById("root")!).render(<App />);
