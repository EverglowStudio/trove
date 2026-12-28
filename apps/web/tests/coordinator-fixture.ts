import type { MediaStageSnapshot, WorkspacePaneNode, WorkspaceSnapshot } from "@trove/panels";
import type {
  WorkerAsyncStream,
  WorkerCoordinatorHandle,
  WorkerLibraryMediaHandle,
  WorkerPortableManagementHandle,
  WorkerSessionHandle,
  WorkerSnapshotEnvelope,
  WorkerTaskRef,
  WorkerUiAppHandle,
} from "../src/worker/runtime.ts";
import type { RowFrame } from "../src/worker/row-frames.ts";
import { createInitialWorkspaceSnapshot } from "../src/worker/protocol.ts";
import { resetStream } from "./row-fixtures.ts";

export function makeEnvelope(
  json: string,
  opts: {
    readonly instanceId?: string;
    readonly sequence?: bigint;
    readonly revision?: bigint;
    readonly viewRevision?: bigint;
    readonly pendingRevision?: bigint;
    readonly eventCursor?: bigint;
    readonly generation?: bigint;
    readonly decisionJson?: string | null;
  } = {},
): WorkerSnapshotEnvelope {
  const rev = opts.revision ?? 1n;
  return {
    instanceId: opts.instanceId ?? crypto.randomUUID(),
    decisionJson: opts.decisionJson ?? null,
    sequence: opts.sequence ?? rev,
    revision: rev,
    viewRevision: opts.viewRevision ?? rev,
    pendingRevision: opts.pendingRevision ?? 0n,
    eventCursor: opts.eventCursor ?? rev,
    generation: opts.generation ?? 0n,
    json,
  };
}

export function encodeEnvelopeJson(env: WorkerSnapshotEnvelope): string {
  return JSON.stringify({
    instance_id: env.instanceId,
    ...(env.decisionJson != null ? { decision_json: env.decisionJson } : {}),
    sequence: env.sequence.toString(10),
    revision: env.revision.toString(10),
    view_revision: env.viewRevision.toString(10),
    pending_revision: env.pendingRevision.toString(10),
    event_cursor: env.eventCursor.toString(10),
    generation: env.generation.toString(10),
    json: env.json,
  });
}

export function makeDecisionJson(
  env: Pick<
    WorkerSnapshotEnvelope,
    "instanceId" | "sequence" | "revision" | "viewRevision" | "pendingRevision" | "eventCursor"
  >,
  admission = "applied",
  factsJson: readonly string[] = [],
): string {
  return JSON.stringify({
    admission,
    instance_id: env.instanceId,
    sequence: env.sequence.toString(10),
    revision: env.revision.toString(10),
    view_revision: env.viewRevision.toString(10),
    pending_revision: env.pendingRevision.toString(10),
    event_cursor: env.eventCursor.toString(10),
    facts_json: factsJson,
  });
}

function empty<T>(): WorkerAsyncStream<T> {
  return { async *[Symbol.asyncIterator]() {} };
}

function envelopeJsonStream(session: WorkerSessionHandle): WorkerAsyncStream<string> {
  const first = session.snapshot();
  const source = session.states();
  return {
    cancel: () => source.cancel?.(),
    async *[Symbol.asyncIterator]() {
      yield encodeEnvelopeJson(first);
      for await (const frame of source) yield encodeEnvelopeJson(frame);
    },
  };
}

export function portableFixture(
  overrides: Partial<WorkerPortableManagementHandle> = {},
): WorkerPortableManagementHandle {
  const instanceId = crypto.randomUUID();
  const initialEnv = makeEnvelope("{}", { instanceId, revision: 1n });
  return {
    managementInstanceId: () => instanceId,
    snapshotEnvelope: () => initialEnv,
    snapshotJson: () => "{}",
    statesJson: () => ({
      async *[Symbol.asyncIterator]() {
        yield encodeEnvelopeJson(initialEnv);
      },
    }),
    transportKind: () => "https_connect",
    dispatchSubscriptionsJson: async () => "{}",
    dispatchRoutesJson: async () => "{}",
    dispatchActivityJson: async () => "{}",
    revokeAuthorization: () => {},
    close: async () => ({ clean: true, errors: [] }),
    ...overrides,
  };
}

export type WorkSession = WorkerSessionHandle & {
  activeMedia?: () => WorkerLibraryMediaHandle | null;
  pendingWorkJson?: () => string;
  completeWorkJson?: (task: WorkerTaskRef, json: string) => Promise<WorkerSnapshotEnvelope>;
};

export type ViewFixture = WorkerSessionHandle & {
  rowUpdates?: () => WorkerAsyncStream<RowFrame>;
};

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

export function coordinatorFixture(
  fixtures: SessionFixtures,
  workspaceId: string,
  nodeId = "web-worker",
  release: (session: WorkerSessionHandle) => void = () => {},
): WorkerUiAppHandle["openCoordinator"] {
  return async (persisted) => {
    const sessions = new Set<WorkerSessionHandle>();
    const own = <T extends WorkerSessionHandle>(session: T): T => {
      sessions.add(session);
      return session;
    };
    let connection: WorkerSessionHandle;
    let workspace: WorkerSessionHandle | undefined;
    let actions: WorkerSessionHandle;
    let thumbs: WorkSession | null;
    try {
      connection = own(fixtures.connection(nodeId, workspaceId));
      workspace = fixtures.workspace && own(fixtures.workspace(persisted));
      actions = own(fixtures.actions());
      thumbs = fixtures.thumbnails ? own(fixtures.thumbnails()) : null;
    } catch (error) {
      for (const s of sessions) {
        await s.close().catch(() => {});
        release(s);
      }
      throw error;
    }
    const fallbackWsInstanceId = crypto.randomUUID();
    let fallbackWsRev = 1n;
    let initial = createInitialWorkspaceSnapshot(workspaceId);
    const wsWaiters: Array<(env: WorkerSnapshotEnvelope) => void> = [];
    const wsEnv = (): WorkerSnapshotEnvelope =>
      workspace
        ? workspace.snapshot()
        : makeEnvelope(JSON.stringify(initial), { instanceId: fallbackWsInstanceId, revision: fallbackWsRev });
    const emitFallbackWs = () => {
      fallbackWsRev += 1n;
      const env = wsEnv();
      for (const cb of wsWaiters) cb(env);
      return env;
    };
    const workspaceSnapshotJson = () => wsEnv().json;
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
    const thumbsInstanceId = crypto.randomUUID();
    const thumbsEnv = () =>
      thumbs
        ? thumbs.snapshot()
        : makeEnvelope('{"viewport_id":"coord","generation":"1","ready_leases":[]}', {
            instanceId: thumbsInstanceId,
            revision: 1n,
            generation: 1n,
          });

    const coord: WorkerCoordinatorHandle = {
      connectionInstanceId: () => connection.snapshot().instanceId,
      connectionSnapshotEnvelope: () => connection.snapshot(),
      connectionSnapshotJson: () => connection.snapshot().json,
      connectionStatesJson: () => envelopeJsonStream(connection),
      dispatchConnectionJson: async (intent) => makeDecisionJson(await connection.dispatchJson(intent)),
      workspaceInstanceId: () => wsEnv().instanceId,
      workspaceSnapshotEnvelope: wsEnv,
      workspaceSnapshotJson,
      workspaceStatesJson: () => {
        if (workspace) return envelopeJsonStream(workspace);
        const queue: WorkerSnapshotEnvelope[] = [wsEnv()];
        let resolveNext: (() => void) | null = null;
        let closed = false;
        const onPush = (env: WorkerSnapshotEnvelope) => {
          queue.push(env);
          resolveNext?.();
          resolveNext = null;
        };
        wsWaiters.push(onPush);
        return {
          cancel: () => {
            closed = true;
            resolveNext?.();
          },
          async *[Symbol.asyncIterator]() {
            while (!closed) {
              if (queue.length > 0) yield encodeEnvelopeJson(queue.shift()!);
              else await new Promise<void>((r) => { resolveNext = r; });
            }
          },
        };
      },
      workspacePendingWorkJson: () => "[]",
      workspacePendingUpdatesJson: empty,
      completeWorkspaceWorkJson: async () => makeDecisionJson(wsEnv()),
      acknowledgeWorkspaceWork: () => true,
      dispatchWorkspaceJson: async (json) => {
        if (workspace) return makeDecisionJson(await workspace.dispatchJson(json));
        const intent = JSON.parse(json);
        if (intent.kind === "add_view_tab") {
          const tab = initial.tabs["tab-recent"]!;
          initial = {
            ...initial,
            active_tab_id: intent.tab_id,
            tabs: {
              ...initial.tabs,
              [intent.tab_id]: {
                ...tab,
                tab_id: intent.tab_id,
                kind: { kind: "independent", view_id: intent.view_id },
                root: {
                  ...tab.root,
                  node: "leaf",
                  pane_id: intent.tab_id,
                  kind: {
                    kind: "view",
                    session_id: intent.tab_id,
                    context: { view_id: intent.view_id, layout: "list" },
                  },
                },
              },
            },
          };
        }
        if (intent.kind === "select_fixed_bottom") initial = { ...initial, active_fixed_entry: intent.entry };
        return makeDecisionJson(emitFallbackWs());
      },
      actionCenterInstanceId: () => actions.snapshot().instanceId,
      actionCenterSnapshotEnvelope: () => actions.snapshot(),
      actionCenterSnapshotJson: () => actions.snapshot().json,
      actionCenterStatesJson: () => envelopeJsonStream(actions),
      dispatchActionJson: async (intent) => makeDecisionJson(await actions.dispatchJson(intent)),
      snapshotJson: () =>
        JSON.stringify({
          active_view_pane_ids: [...views.keys()],
          active_inspector_pane_ids: [...inspectors.keys()],
          active_media_pane_ids: [...stages.keys()],
          closed: false,
        }),
      reconcilePanesJson: async () => {
        const ws: WorkspaceSnapshot = JSON.parse(workspaceSnapshotJson());
        const panes: WorkspacePaneNode[] = [];
        const collect = (p: WorkspacePaneNode) => {
          if (p.node === "leaf") panes.push(p);
          else {
            collect(p.first);
            collect(p.second);
          }
        };
        for (const tab of Object.values(ws.tabs)) {
          if (workspace || tab.tab_id === ws.active_tab_id) collect(tab.root);
        }
        const retired = [...views.keys()].filter(
          (id) => !panes.some((p) => p.node === "leaf" && p.pane_id === id),
        );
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
            await getStage(p.pane_id).dispatchJson(
              JSON.stringify({
                kind: "restore_target",
                target: p.kind.binding,
                position_ms: p.kind.position_ms,
              }),
            );
          }
        }
        return JSON.stringify({
          spawned_view_panes: [],
          spawned_media_panes: [],
          spawned_inspector_panes: [],
          retired_view_panes: retired,
          retired_media_panes: [],
          retired_inspector_panes: [],
        });
      },
      viewPaneInstanceId: (id) => views.get(id)!.snapshot().instanceId,
      viewSnapshotEnvelope: (id) => views.get(id)!.snapshot(),
      viewSnapshotJson: (id) => views.get(id)!.snapshot().json,
      viewStatesJson: (id) => envelopeJsonStream(views.get(id)!),
      viewRowUpdates: (id) => {
        const view = views.get(id)!;
        return view.rowUpdates?.() ?? resetStream(id, view.states(), view.snapshot());
      },
      dispatchViewJson: async (id, intent) => {
        const result = await views.get(id)!.dispatchJson(intent);
        const view = JSON.parse(result.json);
        if (JSON.parse(intent).kind === "open_media" && view.resolved_media) {
          const ws: WorkspaceSnapshot = JSON.parse(workspaceSnapshotJson());
          const tab = Object.values(ws.tabs).find((t) => t.root.node === "leaf" && t.root.pane_id === id);
          if (!tab || !workspace) throw new Error("Expected a source view tab");
          await getStage("media-pane-1").dispatchJson(
            JSON.stringify({ kind: "open_target", target: view.resolved_media }),
          );
          await workspace.dispatchJson(
            JSON.stringify({
              kind: "double_click_media",
              tab_id: tab.tab_id,
              pane_id: id,
              media: view.resolved_media,
            }),
          );
        }
        return makeDecisionJson(result);
      },
      inspectorPaneInstanceId: (id) => inspector(id).snapshot().instanceId,
      inspectorSnapshotEnvelope: (id) => inspector(id).snapshot(),
      inspectorSnapshotJson: (id) => inspector(id).snapshot().json,
      inspectorStatesJson: (id) => envelopeJsonStream(inspector(id)),
      dispatchInspectorJson: async (id, intent) => makeDecisionJson(await inspector(id).dispatchJson(intent)),
      resolveWorkRatingContextJson: (id) => fixtures.rating?.(id) ?? null,
      openMediaFromViewJson: async () => {
        throw new Error("View activation already routes media through the coordinator");
      },
      mediaStageInstanceId: (id) => getStage(id).snapshot().instanceId,
      mediaStageSnapshotEnvelope: (id) => getStage(id).snapshot(),
      mediaStageSnapshotJson: (id) => getStage(id).snapshot().json,
      mediaStageStatesJson: (id) => envelopeJsonStream(getStage(id)),
      dispatchMediaStageJson: async (id, intent) => makeDecisionJson(await getStage(id).dispatchJson(intent)),
      activeMediaForPane: (id) => getStage(id).activeMedia?.() ?? null,
      activeMediaForInstance: (id, expectedInstanceId, expectedMediaGeneration) => {
        const stage = getStage(id);
        const snap = stage.snapshot();
        if (snap.instanceId !== expectedInstanceId) {
          throw {
            code: "failed_precondition",
            message: `stale media pane instance_id ${expectedInstanceId} for pane ${id}`,
          };
        }
        const parsed = JSON.parse(snap.json) as MediaStageSnapshot;
        if (
          parsed.active_media_generation == null ||
          BigInt(parsed.active_media_generation) !== expectedMediaGeneration ||
          BigInt(parsed.media_generation) !== expectedMediaGeneration
        ) {
          return null;
        }
        return stage.activeMedia?.() ?? null;
      },
      mediaStagePendingWorkJson: (id) => getStage(id).pendingWorkJson?.() ?? "[]",
      mediaStagePendingUpdatesJson: empty,
      completeMediaStageWorkJson: async (id, task, json) =>
        makeDecisionJson(await getStage(id).completeWorkJson!(task, json)),
      acknowledgeMediaStageWork: () => true,
      thumbnailsInstanceId: () => thumbsEnv().instanceId,
      thumbnailsSnapshotEnvelope: thumbsEnv,
      thumbnailsStatesJson: () => (thumbs ? envelopeJsonStream(thumbs) : empty()),
      thumbnailsSnapshotJson: () => thumbsEnv().json,
      dispatchThumbnailsJson: async (intent) =>
        makeDecisionJson(thumbs ? await thumbs.dispatchJson(intent) : thumbsEnv()),
      thumbnailsPendingWorkJson: () => thumbs?.pendingWorkJson?.() ?? "[]",
      thumbnailsPendingUpdatesJson: empty,
      completeThumbnailWorkJson: async (task, json) =>
        makeDecisionJson(await thumbs!.completeWorkJson!(task, json)),
      acknowledgeThumbnailBatch: (tasks) => tasks.length,
      reportPaneThumbnailRange: async () => {},
      close: async () => {
        const results = await Promise.all([...sessions].map((s) => s.close().finally(() => release(s))));
        await Promise.all(draining);
        const errors = results.flatMap((r) => r?.errors ?? []);
        return { clean: !errors.length, errors };
      },
    };
    return coord;
  };
}
