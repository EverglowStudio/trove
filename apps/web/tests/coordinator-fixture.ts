import type { WorkspacePaneNode, WorkspaceSnapshot } from "@trove/panels";
import type {
  WorkerAsyncStream, WorkerCoordinatorHandle, WorkerSessionHandle, WorkerUiAppHandle,
  WorkerSnapshotEnvelope, WorkerLibraryMediaHandle,
} from "../src/worker/runtime.ts";
import type { WorkerPortableManagementHandle, PortableManagementDomain } from "../src/worker/management-bridge.ts";
import { createInitialWorkspaceSnapshot } from "../src/worker/protocol.ts";
import { resetStream } from "./row-fixtures.ts";

function empty<T>(): WorkerAsyncStream<T> {
  return { async *[Symbol.asyncIterator]() {} };
}

function jsonStream(session: WorkerSessionHandle): WorkerAsyncStream<string> {
  const source = session.states();
  return {
    cancel: () => source.cancel?.(),
    async *[Symbol.asyncIterator]() {
      for await (const frame of source) yield frame.json;
    },
  };
}

export function portableFixture(
  overrides: Partial<WorkerPortableManagementHandle> = {},
): WorkerPortableManagementHandle {
  return {
    snapshotJson: () => "{}",
    statesJson: empty,
    transportKind: () => "web_worker_bridge",
    dispatchSubscriptionsJson: async () => "{}",
    dispatchRoutesJson: async () => "{}",
    dispatchActivityJson: async () => "{}",
    revokeAuthorization: () => {},
    close: async () => ({ clean: true, errors: [] }),
    ...overrides,
  };
}

export function claimFixture(
  domain: PortableManagementDomain,
  claim: () => string | Promise<string>,
  complete: (id: bigint, json: string) => Promise<unknown>,
  cancel: (id: bigint) => Promise<unknown> = async () => {},
): WorkerPortableManagementHandle {
  return portableFixture({
    transportKind: () => "host_claim",
    pendingUpdatesJson: empty,
    claimReadyJson: (d) => d === domain ? claim() : "[]",
    completeWorkJson: async (d, id, json) => {
      if (d !== domain) throw new Error("Unexpected work domain");
      await complete(id, json);
      return "{}";
    },
    acknowledgeCancelledBatch: async (_, ids) => {
      await Promise.all(ids.map(cancel));
      return ids.length;
    },
  });
}

export type WorkSession = WorkerSessionHandle & {
  activeMedia?: () => WorkerLibraryMediaHandle | null;
  pendingWorkJson?: () => string;
  completeWorkJson?: (id: bigint, json: string) => Promise<WorkerSnapshotEnvelope>;
};

type ViewFixture = WorkerSessionHandle & Partial<Pick<import("../src/worker/runtime.ts").WorkerViewSessionHandle, "rowUpdates">>;

interface SessionFixtures {
  connection: (nodeId: string, workspaceId: string) => WorkerSessionHandle;
  workspace?: (persisted: string | null) => WorkerSessionHandle;
  actions: () => WorkerSessionHandle;
  thumbnails?: () => WorkSession;
  view: (session: string, view: string) => Promise<ViewFixture>;
  inspector: () => WorkerSessionHandle;
  media?: (paneId: string) => WorkSession;
  rating?: (id: string) => string | null;
}

// Fixture sessions live inside one coordinator. Only its JSON and row streams
// cross the worker boundary. The coordinator owns retirement and final drain.
export function coordinatorFixture(
  fixtures: SessionFixtures,
  workspaceId: string,
  nodeId = "web-worker",
  release: (session: WorkerSessionHandle) => void = () => {},
): WorkerUiAppHandle["openCoordinator"] {
  return (persisted) => {
    const sessions = new Set<WorkerSessionHandle>();
    const own = <T extends WorkerSessionHandle>(session: T): T => {
      sessions.add(session);
      return session;
    };
    const connection = own(fixtures.connection(nodeId, workspaceId));
    const workspace = fixtures.workspace && own(fixtures.workspace(persisted));
    let initial = createInitialWorkspaceSnapshot(workspaceId);
    const workspaceSnapshotJson = () => workspace?.snapshot().json ?? JSON.stringify(initial);
    const views = new Map<string, ViewFixture>();
    const inspectors = new Map<string, WorkerSessionHandle>();
    const stages = new Map<string, WorkSession>();
    const draining: Promise<unknown>[] = [];
    const getStage = (id: string) => {
      if (!stages.has(id)) stages.set(id, own(fixtures.media!(id)));
      return stages.get(id)!;
    };
    const inspector = (id: string) => {
      if (!inspectors.has(id)) inspectors.set(id, own(fixtures.inspector()));
      return inspectors.get(id)!;
    };
    let actions: WorkerSessionHandle;
    let thumbs: WorkSession;
    const coord: WorkerCoordinatorHandle = {
      connectionSnapshotJson: () => connection.snapshot().json,
      connectionStatesJson: () => jsonStream(connection),
      dispatchConnectionJson: async (intent) => (await connection.dispatchJson(intent)).json,
      workspaceSnapshotJson,
      workspaceStatesJson: () => workspace ? jsonStream(workspace) : empty(),
      dispatchWorkspaceJson: async (json) => {
        if (workspace) return (await workspace.dispatchJson(json)).json;
        const intent = JSON.parse(json);
        if (intent.kind === "add_view_tab") {
          const tab = initial.tabs["tab-recent"]!;
          initial = {
            ...initial,
            active_tab_id: intent.tab_id,
            tabs: {
              ...initial.tabs,
              [intent.tab_id]: {
                ...tab, tab_id: intent.tab_id, kind: { kind: "independent", view_id: intent.view_id },
                root: { ...tab.root, node: "leaf", pane_id: intent.tab_id,
                  kind: { kind: "view", session_id: intent.tab_id, context: { view_id: intent.view_id, layout: "list" } } },
              },
            },
          };
        }
        if (intent.kind === "select_fixed_bottom") initial = { ...initial, active_fixed_entry: intent.entry };
        return workspaceSnapshotJson();
      },
      actionCenterSnapshotJson: () => actions.snapshot().json,
      actionCenterStatesJson: () => jsonStream(actions = own(fixtures.actions())),
      dispatchActionJson: async (intent) => (await actions.dispatchJson(intent)).json,
      snapshotJson: () => JSON.stringify({
        active_view_pane_ids: [...views.keys()],
        active_inspector_pane_ids: [...inspectors.keys()],
        active_media_pane_ids: [...stages.keys()],
      }),
      reconcilePanesJson: async () => {
        const ws: WorkspaceSnapshot = JSON.parse(workspaceSnapshotJson());
        const panes: WorkspacePaneNode[] = [];
        const collect = (p: WorkspacePaneNode) => {
          if (p.node === "leaf") panes.push(p);
          else { collect(p.first); collect(p.second); }
        };
        for (const tab of Object.values(ws.tabs)) {
          if (workspace || tab.tab_id === ws.active_tab_id) collect(tab.root);
        }
        const retired = [...views.keys()].filter((id) => !panes.some(p => p.node === "leaf" && p.pane_id === id));
        for (const id of retired) {
          const view = views.get(id)!;
          views.delete(id);
          sessions.delete(view);
          draining.push(view.close().finally(() => release(view)));
        }
        for (const p of panes) {
          if (p.node !== "leaf") continue;
          if (p.kind.kind === "view" && !views.has(p.pane_id)) {
            views.set(p.pane_id, own(await fixtures.view(p.kind.session_id, p.kind.context.view_id)));
            inspector(p.pane_id);
          }
          if (p.kind.kind === "media" && p.kind.binding && !stages.has(p.pane_id)) {
            await getStage(p.pane_id).dispatchJson(JSON.stringify({
              kind: "restore_target", target: p.kind.binding, position_ms: p.kind.position_ms,
            }));
          }
        }
        return JSON.stringify({ retired_view_panes: retired });
      },
      viewSnapshotJson: (id) => views.get(id)!.snapshot().json,
      viewStatesJson: (id) => jsonStream(views.get(id)!),
      viewRowUpdates: (id) => {
        const view = views.get(id)!;
        return view.rowUpdates?.() ?? resetStream(id, view.states(), view.snapshot());
      },
      dispatchViewJson: async (id, intent) => {
        const result = await views.get(id)!.dispatchJson(intent);
        const view = JSON.parse(result.json);
        // Model the coordinator's automatic route before exposing the split to the worker.
        if (JSON.parse(intent).kind === "open_media" && view.resolved_media) {
          const ws: WorkspaceSnapshot = JSON.parse(workspaceSnapshotJson());
          const tab = Object.values(ws.tabs).find(t => t.root.node === "leaf" && t.root.pane_id === id);
          if (!tab || !workspace) throw new Error("Expected a source view tab");
          await getStage("media-pane-1").dispatchJson(JSON.stringify({
            kind: "open_target", target: view.resolved_media,
          }));
          await workspace.dispatchJson(JSON.stringify({
            kind: "double_click_media", tab_id: tab.tab_id, pane_id: id, media: view.resolved_media,
          }));
        }
        return JSON.stringify({ ...view, revision: String(result.revision) });
      },
      inspectorSnapshotJson: (id) => inspector(id).snapshot().json,
      inspectorStatesJson: (id) => jsonStream(inspector(id)),
      dispatchInspectorJson: async (id, intent) => (await inspector(id).dispatchJson(intent)).json,
      resolveWorkRatingContextJson: (id) => fixtures.rating?.(id) ?? null,
      openMediaFromViewJson: async () => {
        throw new Error("View activation already routes media through the coordinator");
      },
      mediaStageSnapshotJson: (id) => getStage(id).snapshot().json,
      mediaStageStatesJson: (id) => jsonStream(getStage(id)),
      dispatchMediaStageJson: async (id, intent) => (await getStage(id).dispatchJson(intent)).json,
      activeMediaForPane: (id) => getStage(id).activeMedia?.() ?? null,
      mediaStagePendingWorkJson: (id) => getStage(id).pendingWorkJson!(),
      completeMediaStageWorkJson: async (id, task, json) =>
        (await getStage(id).completeWorkJson!(task.taskId, json)).json,
      acknowledgeMediaStageWork: () => true,
      thumbnailsStatesJson: () => fixtures.thumbnails ? jsonStream(thumbs = own(fixtures.thumbnails())) : empty(),
      thumbnailsSnapshotJson: () => thumbs?.snapshot().json ?? '{"generation":"1","ready_leases":[]}',
      dispatchThumbnailsJson: async (intent) => (await thumbs.dispatchJson(intent)).json,
      thumbnailsPendingWorkJson: () => thumbs?.pendingWorkJson?.() ?? "[]",
      thumbnailsPendingUpdatesJson: empty,
      completeThumbnailWorkJson: async (task, json) => (await thumbs.completeWorkJson!(task.taskId, json)).json,
      acknowledgeThumbnailBatch: (tasks) => tasks.length,
      reportPaneThumbnailRange: async () => {},
      close: async () => {
        const results = await Promise.all([...sessions].map(s => s.close().finally(() => release(s))));
        await Promise.all(draining);
        const errors = results.flatMap(r => r?.errors ?? []);
        return { clean: !errors.length, errors };
      },
    };
    return coord;
  };
}
