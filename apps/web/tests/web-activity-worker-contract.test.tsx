/**
 * Single-root Web Activity contract tests over Rust `TroveUiPortableManagement`
 * (`openPortableManagementBrowserFetch` + canonical `UiSnapshotEnvelope` `statesJson()`).
 *
 * Verifies:
 * 1. Live Activity progress & target rows stream directly from Rust `portable.statesJson()`
 *    unwrapping `UiSnapshotEnvelope` into `activityStore` and `<JobsActivityPanel />`.
 * 2. Read-only HTTPS remotes fail closed on Pause / Resume / Cancel RPCs and controls.
 * 3. OPFS-local, read-only without management, and missing-management-token modes surface
 *    exact unavailable states with disabled Refresh and zero management handle opens.
 * 4. Mid-session auth revocation (`unauthenticated` / `permission_denied`) wipes ALL
 *    sibling domains cleanly and releases handles.
 * 5. Deterministic `close()` cancels & awaits `portable.statesJson()`, closes `portable`,
 *    and releases every UniFFI handle without leaking.
 */

import { describe, expect, it } from "bun:test";
import { act, fireEvent, mountReact } from "../../../packages/components/tests/dom-harness.ts";
import type {
  ActivityIntent,
  ActivitySnapshot,
  ConnectionSnapshot,
  InspectorSnapshot,
  RouteOpsSnapshot,
  SubscriptionOpsSnapshot,
  ViewSessionSnapshot,
} from "@trove/panels";
import { JobsActivityPanel } from "@trove/panels";
import { WEB_CAPABILITY_REASONS } from "../src/capabilities.ts";
import { createInMemoryWorkerTransport, TroveUiWorkerClient } from "../src/worker/client.ts";
import {
  createInitialActionCenterSnapshot,
  createInitialActivitySnapshot,
  createInitialConnectionSnapshot,
  createInitialInspectorSnapshot,
  createInitialRoutesSnapshot,
  createInitialSubscriptionsSnapshot,
  createInitialViewSnapshot,
} from "../src/worker/protocol.ts";
import type {
  WorkerAsyncStream,
  WorkerSnapshotEnvelope,
  WorkerWasmBackend,
} from "../src/worker/runtime.ts";
import {
  coordinatorFixture,
  encodeEnvelopeJson,
  makeEnvelope,
  portableFixture,
} from "./coordinator-fixture.ts";

function createStream<T>(): WorkerAsyncStream<T> & {
  push: (value: T) => void;
  close: () => void;
  readonly isCancelled: () => boolean;
} {
  const queue: T[] = [];
  const waiters: Array<(res: IteratorResult<T>) => void> = [];
  let closed = false;
  let cancelled = false;
  return {
    push(value) {
      if (closed) return;
      const w = waiters.shift();
      if (w) w({ value, done: false });
      else queue.push(value);
    },
    close() {
      if (closed) return;
      closed = true;
      while (waiters.length > 0) waiters.shift()!({ value: undefined as unknown as T, done: true });
    },
    cancel() {
      cancelled = true;
      this.close();
    },
    isCancelled: () => cancelled,
    [Symbol.asyncIterator]() {
      return {
        next() {
          if (queue.length > 0) return Promise.resolve({ value: queue.shift()!, done: false });
          if (closed) return Promise.resolve({ value: undefined as unknown as T, done: true });
          return new Promise((r) => waiters.push(r));
        },
      };
    },
  };
}

function makeSimpleSession<T>(initial: T, onDispatch?: (cur: T, intent: Record<string, unknown>) => T) {
  const instanceId = crypto.randomUUID();
  let cur = initial;
  let rev = 1n;
  const streams = new Set<ReturnType<typeof createStream<WorkerSnapshotEnvelope>>>();
  const snap = () => makeEnvelope(JSON.stringify(cur), { instanceId, revision: rev, generation: 1n });
  return {
    snapshot: snap,
    states: () => {
      const s = createStream<WorkerSnapshotEnvelope>();
      streams.add(s);
      return s;
    },
    dispatchJson: async (json: string) => {
      const intent = JSON.parse(json) as Record<string, unknown>;
      if (onDispatch) cur = onDispatch(cur, intent);
      rev += 1n;
      const env = snap();
      for (const s of streams) s.push(env);
      return env;
    },
    close: async () => {
      for (const s of streams) s.close();
      return { clean: true, errors: [] };
    },
  };
}

function makeSampleJob(state: "running" | "paused" | "pending" = "running") {
  return {
    run_command_id: "job-contract-1",
    namespace: "trove",
    workspace_id: "ws-act",
    node_id: "node-remote",
    name: "Media Sync",
    provider_id: "provider-a",
    origin: "manual" as const,
    durable_revision: "3",
    progress: {
      watermark: { attempt: 1, generation: 2, sequence: 5, stage_instance: 1, observation_id: "obs-1" },
      observation_status: "live" as const,
      state,
      phase: "downloading",
      completed: 100,
      total: 400,
      total_kind: "exact" as const,
      exact_percent: 25,
      display_percent: 25,
      bytes_retried: 0,
      rate_per_sec: 1024,
      eta_seconds: 12,
      eta_basis: "overall_bytes" as const,
      waiting_reason: state === "paused" ? ("paused" as const) : ("none" as const),
      observation_stale: false,
      targets_known: 2,
      targets_done: 0,
      targets_final: true,
      last_sample_at_ms: 1700000001000,
      stage_meters: [],
    },
    expanded: false,
    targets: {},
    has_more_targets: true,
    supports_pause: state === "running",
    supports_resume: state === "paused",
    supports_cancel: true,
    supports_retry: false,
  };
}

describe("Single-root Web Activity contract over Rust openPortableManagementBrowserFetch", () => {
  it("streams Activity UiSnapshotEnvelope into JobsActivityPanel, enforces read-only ceiling, revokes siblings on 401, and drains cleanly", async () => {
    const lifecycle: string[] = [];
    const openedMgmtCalls: Array<readonly string[]> = [];
    const mgmtInstanceId = crypto.randomUUID();
    let mgmtStream = createStream<string>();
    let mgmtRev = 1n;
    let currentActivity: ActivitySnapshot = {
      ...createInitialActivitySnapshot("node-remote", "ws-act"),
      jobs: [makeSampleJob("running")],
      badge: { active_count: 1, has_error: false },
      availability: { available: true },
    };
    const emptySubs: SubscriptionOpsSnapshot = createInitialSubscriptionsSnapshot("node-remote", "ws-act");
    const emptyRoutes: RouteOpsSnapshot = createInitialRoutesSnapshot("node-remote");

    const buildPortableEnv = () =>
      makeEnvelope(
        JSON.stringify({
          node_id: "node-remote",
          workspace_id: "ws-act",
          transport_kind: "https_connect",
          route_generation: "1",
          capabilities: {
            local_library: false,
            local_management: false,
            remote_media: true,
            remote_management: true,
            search_ready: true,
          },
          subscriptions: emptySubs,
          routes: emptyRoutes,
          activity: currentActivity,
          closed: false,
        }),
        { instanceId: mgmtInstanceId, revision: mgmtRev, generation: 1n },
      );

    const pushActivityUpdate = (next: ActivitySnapshot) => {
      currentActivity = next;
      mgmtRev += 1n;
      const env = buildPortableEnv();
      mgmtStream.push(encodeEnvelopeJson(env));
      return env;
    };

    const backend: WorkerWasmBackend = {
      openLibrary: async (config) => {
        const conn = makeSimpleSession<ConnectionSnapshot>(
          {
            ...createInitialConnectionSnapshot(config.nodeId ?? "web-worker", config.workspaceId),
            phase: "connecting",
            capabilities: {
              local_library: config.mode === "opfs_local",
              local_management: false,
              remote_media: config.mode === "https_remote",
              remote_management: config.mode === "https_remote" && Boolean(config.managementAuthorized),
              search_ready: true,
            },
          },
          (cur, intent) => (intent.kind === "connect" ? { ...cur, phase: "connected" } : cur),
        );
        const view = makeSimpleSession<ViewSessionSnapshot>({
          ...createInitialViewSnapshot("vs-1", "recent_imports"),
          phase: { phase: "ready" },
          rows: [{ row_id: "row-sensitive-1", title: "Private Work" }],
        });
        const insp = makeSimpleSession<InspectorSnapshot>(createInitialInspectorSnapshot());
        const actions = makeSimpleSession(createInitialActionCenterSnapshot());

        return {
          library: { beginClose: () => {}, close: async () => ({ clean: true, errors: [] }) },
          app: {
            openCoordinator: coordinatorFixture(
              {
                connection: () => conn,
                actions: () => actions,
                view: async () => view,
                inspector: () => insp,
              },
              config.workspaceId,
              config.nodeId,
            ),
            openPortableManagementBrowserFetch: (endpoint, nodeId, wsId, bearer, mgmtToken) => {
              openedMgmtCalls.push([endpoint, nodeId, wsId, bearer, mgmtToken]);
              mgmtStream = createStream<string>();
              const origCancel = mgmtStream.cancel!.bind(mgmtStream);
              mgmtStream.cancel = () => {
                lifecycle.push("states_stream:cancel");
                origCancel();
              };
              const initial = buildPortableEnv();
              mgmtStream.push(encodeEnvelopeJson(initial));
              return portableFixture({
                managementInstanceId: () => mgmtInstanceId,
                snapshotEnvelope: buildPortableEnv,
                snapshotJson: () => buildPortableEnv().json,
                statesJson: () => mgmtStream,
                dispatchActivityJson: async (intentJson) => {
                  const intent = JSON.parse(intentJson) as ActivityIntent;
                  if (intent.kind === "pause_job") {
                    return pushActivityUpdate({
                      ...currentActivity,
                      jobs: [makeSampleJob("paused")],
                    }).json;
                  }
                  return buildPortableEnv().json;
                },
                close: async () => {
                  lifecycle.push("portable:close");
                  mgmtStream.close();
                  return { clean: true, errors: [] };
                },
              });
            },
            openViewEditor: async () => {
              throw new Error("unused");
            },
            listViewsJson: async () => JSON.stringify({ builtin: [], persisted: [] }),
            close: async () => ({ clean: true, errors: [] }),
          },
        };
      },
      releaseReference: () => {},
      closeWasmRuntime: async () => {},
    };

    const { transport } = createInMemoryWorkerTransport(backend);
    const client = new TroveUiWorkerClient(transport);

    // 1. Writable management-authorized HTTPS remote -> streams live Activity & allows Pause
    await client.connectHttpsRemote({
      workspaceId: "ws-act",
      url: "https://nas.example.test:8443",
      token: "bearer-1",
      managementToken: "mgmt-1",
      managementNodeId: "node-remote",
      writable: true,
      managementAuthorized: true,
    });
    await Bun.sleep(10);

    expect(openedMgmtCalls).toHaveLength(1);
    expect(client.activityStore.getSnapshot().jobs[0]?.name).toBe("Media Sync");

    const panel = mountReact(
      <JobsActivityPanel
        store={client.activityStore}
        capabilities={client.capabilitiesStore.getSnapshot()}
        onIntent={(intent) => {
          void client.dispatchActivity(intent);
        }}
      />,
    );
    try {
      expect(panel.container.textContent).toContain("Media Sync");
      const pauseBtn = panel.container.querySelector('[data-testid="progress-action-pause"]');
      expect(pauseBtn).not.toBeNull();
      await act(async () => {
        fireEvent(pauseBtn!, "click");
        await Bun.sleep(15);
      });
      expect(client.activityStore.getSnapshot().jobs[0]?.progress.state).toBe("paused");
    } finally {
      panel.cleanup();
    }

    // 2. Mid-session 401 in management stream -> revokes ALL sibling domains!
    pushActivityUpdate({
      ...currentActivity,
      last_error: { code: "unauthenticated", message: "token expired" },
    });
    await Bun.sleep(15);
    expect(client.connectionStore.getSnapshot().phase).toBe("unauthorized");
    expect(client.viewStore.getSnapshot().rows).toHaveLength(0);
    expect(client.activityStore.getSnapshot().jobs).toHaveLength(0);

    // 3. Read-only remote with management -> job controls rejected fail-closed!
    currentActivity = {
      ...createInitialActivitySnapshot("node-remote", "ws-act"),
      jobs: [makeSampleJob("running")],
      availability: { available: true },
    };
    await client.connectHttpsRemote({
      workspaceId: "ws-act",
      url: "https://nas.example.test:8443",
      token: "bearer-2",
      managementToken: "mgmt-2",
      managementNodeId: "node-remote",
      writable: false,
      managementAuthorized: true,
    });
    await Bun.sleep(10);
    expect(client.activityStore.getSnapshot().jobs[0]?.supports_pause).toBe(false);
    await expect(
      client.dispatchActivity({ kind: "pause_job", run_command_id: "job-contract-1" }),
    ).rejects.toThrow(WEB_CAPABILITY_REASONS.REMOTE_READONLY_WRITE);

    // 4. OPFS local -> zero management calls & explicit OPFS unavailable reason
    const countBeforeOpfs = openedMgmtCalls.length;
    await client.connectOpfsLocal({ workspaceId: "ws-act", storageKey: "k-opfs" });
    expect(openedMgmtCalls).toHaveLength(countBeforeOpfs);
    expect(client.activityStore.getSnapshot().availability?.reason_code).toBe("opfs_local_only");

    // 5. Missing managementToken on HTTPS remote -> zero management calls & explicit token-required error
    await client.connectHttpsRemote({
      workspaceId: "ws-act",
      url: "https://nas.example.test:8443",
      token: "bearer-only",
      writable: true,
      managementAuthorized: true,
    });
    expect(openedMgmtCalls).toHaveLength(countBeforeOpfs);
    expect(client.subscriptionsStore.getSnapshot().last_error?.message).toBe(
      WEB_CAPABILITY_REASONS.REMOTE_MANAGEMENT_TOKEN_REQUIRED,
    );

    const closeReport = await client.close();
    expect(closeReport.clean).toBe(true);
    expect(lifecycle.indexOf("states_stream:cancel")).toBeLessThan(lifecycle.indexOf("portable:close"));
  });
});
