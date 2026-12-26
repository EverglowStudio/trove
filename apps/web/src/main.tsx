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
import { normalizeLosslessU64 } from "./worker/protocol.ts";
import { WebSurfaceShell } from "./workspace/WebSurfaceShell.tsx";
import type { WebAppSurface } from "./workspace/WebSurfaceShell.tsx";
import { createLazyMediaHostStarter, resolveInitialWebSurface } from "./workspace/surface-boot.ts";
import { WebWorkspaceView } from "./workspace/WebWorkspaceView.tsx";
import "./style.css";

function readInitialSurface(): WebAppSurface {
  return resolveInitialWebSurface(
    window.location.hash,
    window.location.search,
    import.meta.env.MODE,
  );
}

const smokeWorkspace = import.meta.env.MODE === "ui-smoke"
  ? new URLSearchParams(window.location.search).get("smokeWorkspace")
  : null;
const initialBootstrap = takeLibraryBootstrap();
const thumbnails = new BrowserThumbnails();
const host = new WebMediaHost({ autoStart: false });
const library = new WebLibraryHost(host, initialBootstrap);
const mediaHostStarter = createLazyMediaHostStarter(() => host.start());
let workerClient: TroveUiWorkerClient | null = null;

function ensureWorkerClient(): TroveUiWorkerClient {
  if (!workerClient || workerClient.isClosed) {
    workerClient = new TroveUiWorkerClient();
  }
  return workerClient;
}

// Standalone `#/media` WASM host starts lazily ONLY when the user enters `#/media`.
// Cold-starting `#/workspace` runs ZERO WASM on the browser main thread!
mediaHostStarter.startForSurface(readInitialSurface());

// Only the page owns the platform. A single media or Library close must leave
// it available to other owners and to post-close observers.
async function shutdown() {
  const activeWorker = workerClient;
  workerClient = null;
  const mediaWasStarted = mediaHostStarter.isStarted();
  const [report, mediaDrained, , workerReport] = await Promise.all([
    library.shutdown(),
    mediaWasStarted ? host.shutdown() : Promise.resolve(true),
    thumbnails.shutdown(),
    activeWorker ? activeWorker.close() : Promise.resolve(null),
  ]);
  const libraryDrained = report ? report.mediaDrained && report.clientLocalDrained : !library.getSnapshot().snapshot;
  if (mediaWasStarted && mediaDrained && libraryDrained) await closeWebBindings();
  return workerReport;
}

if (import.meta.env.MODE === "ui-smoke") {
  if (!smokeWorkspace || !/^ui-smoke-[a-zA-Z0-9_-]+$/.test(smokeWorkspace)) {
    throw new Error("Expected an isolated smoke workspace");
  }
  const client = ensureWorkerClient();
  Object.assign(window, { troveSmoke: {
    async seed() {
      const fixture = await client.smokeRequest!("ui_smoke_seed", smokeWorkspace);
      const report = await shutdown();
      if (!report?.clean || !report.wasmClosed) throw new Error("Preparation Worker did not drain");
      return fixture;
    },
    facts: () => client.smokeRequest!("ui_smoke_facts", smokeWorkspace),
    async close() {
      const report = await shutdown();
      if (!report?.smoke) throw new Error(report?.errors.join(", ") || "Missing Worker close report");
      return report.smoke;
    },
  } });
}

if (import.meta.env.MODE === "contract") {
  void import("./reader/evidence.ts").then(({ installUiEvidence }) => installUiEvidence(host, thumbnails));
  void import("./contracts.ts").then(({ installContracts }) => installContracts(host));
  void import("./library/evidence.ts").then(({ installLibraryEvidence }) => installLibraryEvidence(library));
}

interface FileChoice { item: OpenItem; input: SourceInput }

function App() {
  const [surfaceMode, setSurfaceMode] = useState<WebAppSurface>(readInitialSurface);
  const [workspaceMounted, setWorkspaceMounted] = useState(() => readInitialSurface() === "workspace");
  const view = useSyncExternalStore(host.subscribe, host.getSnapshot);
  const libraryView = useSyncExternalStore(library.subscribe, library.getSnapshot);
  const surface = useRef<HTMLDivElement>(null);
  const [choices, setChoices] = useState<FileChoice[]>([]);
  const choiceRef = useRef(choices);
  choiceRef.current = choices;
  const thumbnailMounts = useRef(new Map<string, HTMLElement>());

  const activeWorkerClient = useMemo(
    () => (workspaceMounted ? ensureWorkerClient() : null),
    [workspaceMounted],
  );

  const switchSurface = useCallback((next: WebAppSurface) => {
    if (next === "workspace") {
      setWorkspaceMounted(true);
    } else {
      mediaHostStarter.startForSurface("media");
    }
    setSurfaceMode(next);
    const nextHash = next === "workspace" ? "#/workspace" : "#/media";
    if (window.location.hash !== nextHash) {
      window.history.replaceState(null, "", nextHash);
    }
  }, []);

  useEffect(() => {
    const onHashChange = () => {
      const next = readInitialSurface();
      if (next === "workspace") {
        setWorkspaceMounted(true);
      } else {
        mediaHostStarter.startForSurface("media");
      }
      setSurfaceMode(next);
    };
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

  const openWorkspaceMediaRow = useCallback(async (row: ViewRow) => {
    if (activeWorkerClient && row.media_ref) {
      await activeWorkerClient.openMediaTarget({
        itemId: row.media_ref.file_id,
        entryId: row.binding?.binding_id ?? row.row_id,
        displayName: row.title,
        expectedHash: row.media_ref.expected_hash,
        expectedSize: normalizeLosslessU64(row.media_ref.expected_size, "expectedSize"),
        mediaType: row.media_ref.media_type,
      });
    }
    switchSurface("media");
  }, [activeWorkerClient, switchSurface]);

  const openWorkspaceMember = useCallback(async (member: InspectorMemberSummary) => {
    if (activeWorkerClient) {
      await activeWorkerClient.openMediaTarget({
        itemId: member.file_id,
        entryId: member.binding_id,
        displayName: member.title,
        expectedHash: member.expected_hash,
        expectedSize: normalizeLosslessU64(member.expected_size, "expectedSize"),
        mediaType: member.media_kind === "video" ? "video/mp4" : "image/png",
      });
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
    <WebSurfaceShell
      surfaceMode={surfaceMode}
      onSwitchSurface={switchSurface}
      mediaStage={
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
      }
      workspace={
        activeWorkerClient ? (
          <WebWorkspaceView
            client={activeWorkerClient}
            smokeWorkspace={smokeWorkspace}
            remoteBootstrap={initialBootstrap}
            onOpenMediaRow={openWorkspaceMediaRow}
            onOpenMember={openWorkspaceMember}
            onSwitchToMediaStage={() => switchSurface("media")}
          />
        ) : null
      }
    />
  );
}

createRoot(document.getElementById("root")!).render(<App />);
