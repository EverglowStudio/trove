import { lookupDescriptor } from "./import-status.js";
import { articlePublication, captureBatch } from "./capture-receipts.js";
import { createImportTasks } from "./popup-tasks.js";
import { uuidv7 } from "./uuidv7.js";
import { canRetryPublication, hasPaidPreview, relayPublicationName } from "./relay-import.js";
import { pageUrl, prepareCapture } from "./protocol.js";
import { captureHeaders, collectDeepSearchSources } from "./page-capture.js";
import { extractGenericPageSnapshot } from "./page-metadata.js";
import {
  DEFAULT_MIN_IMAGE_DIMENSION,
  deduplicateMediaItems,
  desensitizeUrl,
  extractDeepSearchCandidates,
  sanitizePassiveObservation
} from "./sniffer.js";
import {
  isSubscribableAuthor,
  matchSiteAdapter,
  resolveAuthorForUrl,
  sanitizeThumbnailSprite,
  selectDefaultQuality,
  validateReusableLinkCapture
} from "./adapters/registry.js";
import { registerInstalledAdapters } from "./adapters/installed.js";

export { selectDefaultQuality };

export function computeEstimatedSizeBytes(item) {
  if (!item || typeof item !== "object") return null;
  if (Number.isFinite(item.sizeBytes) && item.sizeBytes > 0) return null;
  if (Number.isFinite(item.estimatedSizeBytes) && item.estimatedSizeBytes > 0) {
    return Math.round(item.estimatedSizeBytes);
  }
  if (Number.isFinite(item.durationMs) && item.durationMs > 0
      && Number.isFinite(item.bitrateBps) && item.bitrateBps > 0) {
    return Math.round((item.durationMs / 1000) * item.bitrateBps / 8);
  }
  return null;
}

export function applyQualitySelection(item, qualityId = null) {
  if (!item || !Array.isArray(item.qualities) || !item.qualities.length) return item;
  const chosen = selectDefaultQuality(item.qualities, qualityId);
  if (!chosen) return item;
  if (!item._baseSnapshot) {
    const ownBaseSourceKey = "base_source_key" in item
      ? (item.base_source_key ?? null)
      : ("baseSourceKey" in item
        ? (item.baseSourceKey ?? null)
        : (item.sourceKey ?? null));
    item._baseSnapshot = {
      url: item.url,
      previewUrl: item.previewUrl,
      sourceKey: ownBaseSourceKey,
      mediaExternalId: item.mediaExternalId ?? item.media_external_id,
      mimeType: item.mimeType,
      width: item.width,
      height: item.height,
      bitrateBps: item.bitrateBps,
      sizeBytes: item.sizeBytes,
      estimatedSizeBytes: item.estimatedSizeBytes,
      sourceKind: item.sourceKind,
      kind: item.kind
    };
  }
  const base = item._baseSnapshot;
  item.selected_quality_id = chosen.id;
  item.selectedQualityId = chosen.id;
  item.url = chosen.url;
  let urlIsHls = false;
  try {
    urlIsHls = new URL(chosen.url).pathname.toLowerCase().endsWith(".m3u8");
  } catch { /* ignore */ }
  const fmtLower = typeof chosen.format === "string" ? chosen.format.toLowerCase() : "";
  const isHls = urlIsHls
    || fmtLower === "application/vnd.apple.mpegurl"
    || fmtLower === "application/x-mpegurl"
    || (!fmtLower && base.sourceKind === "hls_manifest" && !/\.(mp4|m4v|webm|mov|mkv|mp3|m4a|flac|jpg|jpeg|png|webp|avif)$/i.test(chosen.url));
  item.sourceKind = isHls
    ? "hls_manifest"
    : (base.sourceKind === "hls_manifest" ? "direct_file" : base.sourceKind);
  item.previewUrl = isHls ? undefined : (chosen.url || base.previewUrl);
  item.sourceKey = chosen.source_key ?? base.sourceKey;
  const mediaId = chosen.media_external_id ?? chosen.mediaExternalId ?? base.mediaExternalId;
  item.mediaExternalId = item.media_external_id = mediaId;
  item.width = chosen.width ?? base.width;
  item.height = chosen.height ?? base.height;
  item.bitrateBps = chosen.bitrate_bps ?? base.bitrateBps;
  item.sizeBytes = chosen.size_bytes ?? base.sizeBytes;
  if (!item.sizeBytes && Number.isFinite(item.durationMs) && item.durationMs > 0
      && Number.isFinite(item.bitrateBps) && item.bitrateBps > 0) {
    item.estimatedSizeBytes = Math.round((item.durationMs / 1000) * item.bitrateBps / 8);
  } else if (base.estimatedSizeBytes !== undefined) {
    item.estimatedSizeBytes = base.estimatedSizeBytes;
  }
  if (typeof chosen.format === "string" && chosen.format.includes("/")) {
    item.mimeType = chosen.format;
  } else {
    item.mimeType = base.mimeType;
  }
  if (chosen.kind) item.kind = chosen.kind;
  return item;
}

const SOURCE_KIND_LABELS = Object.freeze({
  api_spec: "API 规格",
  direct_file: "实际文件",
  hls_manifest: "HLS 清单",
  active_playback: "当前播放",
  dom: "DOM 资源"
});

const SUB_BLOCK_LABELS = Object.freeze({
  no_remote_node: "仅本机可用：订阅需要已配对且具备调度能力的远端节点，本机仅支持一次性采集。",
  unknown_node: "所选远端节点已不在配对列表中，请重新选择目标节点。",
  local_only: "本机暂不支持自动订阅，请切换至配对远端节点。",
  offline: "所选远端节点当前离线，请恢复在线或改选其他远端节点。",
  missing_scheduler: "所选远端节点未启用订阅调度器。",
  provider_cannot_schedule: "所选远端节点的站点插件当前不可调度。",
  missing_plugin: "所选远端节点未安装该站点订阅插件。",
  missing_route: "所选远端节点缺少可用网络线路。",
  no_ready_account: "所选远端节点没有该站点的就绪账号凭据。",
  ambiguous_account: "存在多个就绪账号，请在下方选择要绑定的账号。"
});

// The native bridge splits namespace:target at the first colon. The entire
// adapter ID, including any internal colons, belongs to the provider's target.
function subscriptionCreatorId(author) {
  const target = author.canonical_creator_id || (!author.needs_refresh_for_id && author.handle);
  return target ? `${author.provider}:${target}` : null;
}

export function formatBytes(bytes) {
  if (!Number.isFinite(bytes) || bytes <= 0) return "";
  if (bytes < 1024) return `${bytes} B`;
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KB`;
  if (bytes < 1024 * 1024 * 1024) return `${(bytes / (1024 * 1024)).toFixed(1)} MB`;
  return `${(bytes / (1024 * 1024 * 1024)).toFixed(2)} GB`;
}

export function formatDuration(ms) {
  if (!Number.isFinite(ms) || ms <= 0) return "";
  const totalSec = Math.round(ms / 1000);
  const h = Math.floor(totalSec / 3600);
  const m = Math.floor((totalSec % 3600) / 60);
  const s = totalSec % 60;
  return h > 0
    ? `${h}:${String(m).padStart(2, "0")}:${String(s).padStart(2, "0")}`
    : `${m}:${String(s).padStart(2, "0")}`;
}

export function formatBitrate(bps) {
  if (!Number.isFinite(bps) || bps <= 0) return "";
  if (bps >= 1_000_000) return `${(bps / 1_000_000).toFixed(1)} Mbps`;
  return `${Math.round(bps / 1000)} kbps`;
}

/**
 * Evaluate subscription eligibility against the current bridge node list on the
 * client side (mirroring Rust's exact rules for instant UI feedback).
 */
export function evaluateClientSubscriptionEligibility(nodes, preferredNodeId, provider, explicitAccountId = null) {
  const remotes = nodes.filter((n) => n.kind === "remote");
  const inspectNode = (node) => {
    const blocked = (reason, candidates = []) => ({
      eligible: false,
      target_node_id: node.node_id,
      target_node_label: node.label,
      block_reason: reason,
      resolved_account_id: null,
      candidate_accounts: candidates
    });
    if (node.kind === "local") return blocked("local_only");
    if (!node.online) return blocked("offline");
    if (!node.has_scheduler) return blocked("missing_scheduler");
    const plugin = (node.plugins ?? []).find((p) => p.plugin_id === provider && p.supports_subscription);
    if (!plugin) {
      return blocked("missing_plugin");
    }
    if (!(node.route_modes ?? []).length || plugin.route_ready === false) return blocked("missing_route");
    const ready = (node.ready_accounts ?? []).filter(
      (a) => a.provider === provider && a.ready && a.enabled !== false
    );
    if (!ready.length) return blocked("no_ready_account");
    if (plugin.can_schedule === false) return blocked("provider_cannot_schedule", ready);
    if (explicitAccountId) {
      if (ready.some((a) => a.account_id === explicitAccountId)) {
        return {
          eligible: true,
          target_node_id: node.node_id,
          target_node_label: node.label,
          block_reason: null,
          resolved_account_id: explicitAccountId,
          candidate_accounts: ready
        };
      }
      return blocked("no_ready_account", ready);
    }
    if (ready.length === 1) {
      return {
        eligible: true,
        target_node_id: node.node_id,
        target_node_label: node.label,
        block_reason: null,
        resolved_account_id: ready[0].account_id,
        candidate_accounts: ready
      };
    }
    return blocked("ambiguous_account", ready);
  };

  if (preferredNodeId) {
    const found = nodes.find((n) => n.node_id === preferredNodeId);
    if (found) return inspectNode(found);
    return {
      eligible: false,
      target_node_id: preferredNodeId,
      target_node_label: null,
      block_reason: "unknown_node",
      resolved_account_id: null,
      candidate_accounts: []
    };
  }
  if (!remotes.length) {
    return {
      eligible: false,
      target_node_id: null,
      target_node_label: null,
      block_reason: "no_remote_node",
      resolved_account_id: null,
      candidate_accounts: []
    };
  }
  for (const remote of remotes) {
    const res = inspectNode(remote);
    if (res.eligible) return res;
  }
  return inspectNode(remotes[0]);
}

export function initUnifiedUi({
  doc = globalThis.document,
  api = globalThis.chrome,
  win = globalThis.window,
  clipboard = globalThis.navigator?.clipboard,
  userAgent = () => globalThis.navigator?.userAgent ?? "TroveBrowserHelper/0.6"
} = {}) {
  registerInstalledAdapters();
  const el = (id) => doc.getElementById(id);

  let activeTabName = "capture";
  let currentTab = null;
  let currentWindowId = null;
  let scannedContext = null;
  let scanGeneration = 0;
  let scanInFlight = false;
  let rescanAfterObservation = false;
  let obsRescansForRoute = 0;
  let lastObsRescanRoute = null;
  let bridgeConnected = false;
  let nodeQueryFailed = false;
  let bridgeState = { host_connected: false, nodes: [], preferences: {}, jobs: [] };
  let unconfirmedOps = [];
  let captureBatches = [];
  let relayImports = [];
  const importTasks = createImportTasks({ doc, api, formatBytes, refreshBridgeState });
  let uiPrefs = { minImageDimension: DEFAULT_MIN_IMAGE_DIMENSION, autoCollapseOnSubmit: false, viewModeBySite: {} };

  let currentDescriptor = null;
  let currentItems = [];
  let currentViewMode = "list";
  let lastAnchorIndex = null;
  let gridDetailItemId = null;
  let lastCheckboxClickModifiers = null;
  let selectedIds = new Set();
  let manuallyToggledIds = new Set();
  let autoDeselectedIds = new Set();
  let expandedIds = new Set();
  let dedupGeneration = 0;
  let dedupExistingMediaIds = new Set();
  let dedupMediaByWork = null;
  let dedupExistingWorkIds = new Set();
  let dedupRegisteredMediaIds = new Set();
  let dedupRegisteredWorkIds = new Set();
  let hlsProbeStates = new Map();
  let relayRequestStates = new Map();
  let relayBusy = false;
  let deepSearching = false;

  let authorDescriptor = null;
  let authorSubscription = null;
  let authorEligibility = null;
  let authorTags = [];
  let authorTagMode = "all";
  let authorBarExpanded = true;
  let submitting = false;

  function isItemInCatalog(item) {
    if (!item) return false;
    const mediaExt = item.mediaExternalId || item.media_external_id;
    const media = dedupMediaByWork ? dedupMediaByWork.get(item.workExternalId) : dedupExistingMediaIds;
    if (!media) return false;
    if (mediaExt && media.has(mediaExt)) return true;
    if (item.sourceKey && media.has(item.sourceKey)) return true;
    if (!mediaExt && !item.sourceKey && item.id && media.has(item.id)) return true;
    return false;
  }

  // Only confirmed files affect the automatic selection. Respect manual edits.
  function reconcileSelection(item) {
    if (manuallyToggledIds.has(item.id)) return;
    if (isItemInCatalog(item)) {
      if (selectedIds.delete(item.id)) {
        autoDeselectedIds.add(item.id);
      }
    } else if (autoDeselectedIds.has(item.id)) {
      autoDeselectedIds.delete(item.id);
      selectedIds.add(item.id);
    }
  }

  function isItemRegisteredOnly(item) {
    if (!item || isItemInCatalog(item)) return false;
    const mediaExt = item.mediaExternalId || item.media_external_id;
    if (mediaExt && dedupRegisteredMediaIds.has(mediaExt)) return true;
    if (item.sourceKey && dedupRegisteredMediaIds.has(item.sourceKey)) return true;
    if (item.id && dedupRegisteredMediaIds.has(item.id)) return true;
    return false;
  }

  function isHlsItem(item) {
    if (!item) return false;
    if (item.sourceKind === "hls_manifest") return true;
    if (typeof item.url === "string") {
      try {
        return new URL(item.url).pathname.toLowerCase().endsWith(".m3u8");
      } catch {
        return item.url.toLowerCase().includes(".m3u8");
      }
    }
    return false;
  }

  function formatExpiry(expiresAtMs) {
    if (!Number.isFinite(expiresAtMs) || expiresAtMs <= 0) return "";
    const diffMs = expiresAtMs - Date.now();
    if (diffMs <= 0) return "已过期";
    const mins = Math.ceil(diffMs / 60_000);
    if (mins < 60) return `剩余约 ${mins} 分钟`;
    const hours = Math.round(mins / 60);
    return `剩余约 ${hours} 小时`;
  }

  const isSidePanelContext = () => {
    try {
      return new URLSearchParams(win?.location?.search ?? "").get("view") === "sidepanel";
    } catch { return false; }
  };

  const inSidePanel = isSidePanelContext();
  doc?.body?.classList?.toggle?.("is-sidepanel", inSidePanel);
  const pinBtn = el("ui-pin-sidepanel");
  if (pinBtn && inSidePanel) pinBtn.hidden = true;
  const libraryTabBtn = el("tab-btn-library");
  if (libraryTabBtn) libraryTabBtn.hidden = !inSidePanel;

  function setActiveTab(name) {
    activeTabName = name;
    for (const key of ["capture", "tasks", "library", "nodes"]) {
      const btn = el(`tab-btn-${key}`);
      const panel = el(`panel-${key}`);
      const active = key === name;
      if (btn) {
        btn.setAttribute?.("aria-selected", active ? "true" : "false");
        btn.classList?.toggle?.("is-active", active);
      }
      if (panel) panel.hidden = !active;
    }
  }

  function effectiveCaptureNodeId() {
    if (!bridgeConnected || nodeQueryFailed || bridgeState.host_connected === false) return "";
    const nodes = bridgeState.nodes ?? [];
    const pref = bridgeState.preferences?.capture_target_node_id;
    if (pref && nodes.some((n) => n.node_id === pref)) return pref;
    const online = nodes.find((n) => n.online);
    return online?.node_id ?? nodes[0]?.node_id ?? "";
  }

  function effectiveSubscriptionNodeId() {
    if (!bridgeConnected || nodeQueryFailed || bridgeState.host_connected === false) return "";
    const nodes = bridgeState.nodes ?? [];
    const pref = bridgeState.preferences?.subscription_target_node_id;
    if (pref && nodes.some((n) => n.node_id === pref && n.kind === "remote")) return pref;
    const remote = nodes.find((n) => n.kind === "remote" && n.online && n.has_scheduler)
      ?? nodes.find((n) => n.kind === "remote");
    return remote?.node_id ?? "";
  }

  function currentSiteKey() {
    if (!currentTab?.url) return null;
    const adapter = matchSiteAdapter(currentTab.url);
    if (adapter?.id) return adapter.id;
    try {
      return new URL(currentTab.url).hostname.toLowerCase() || null;
    } catch {
      return null;
    }
  }

  function resolveDefaultViewMode() {
    const siteKey = currentSiteKey();
    const saved = siteKey ? uiPrefs?.viewModeBySite?.[siteKey] : null;
    if (saved === "grid" || saved === "list") return saved;
    const adapter = currentTab?.url ? matchSiteAdapter(currentTab.url) : null;
    const preferred = currentDescriptor?.preferredViewMode ?? adapter?.preferredViewMode ?? null;
    if (preferred === "grid" || preferred === "list") return preferred;
    const imageCount = currentItems.filter((item) => item.kind === "image").length;
    return imageCount >= 4 && imageCount * 2 >= currentItems.length ? "grid" : "list";
  }

  function syncViewToggleButtons() {
    const listBtn = el("ui-view-list");
    const gridBtn = el("ui-view-grid");
    if (listBtn) {
      const active = currentViewMode === "list";
      listBtn.classList?.toggle?.("is-active", active);
      listBtn.setAttribute?.("aria-pressed", active ? "true" : "false");
    }
    if (gridBtn) {
      const active = currentViewMode === "grid";
      gridBtn.classList?.toggle?.("is-active", active);
      gridBtn.setAttribute?.("aria-pressed", active ? "true" : "false");
    }
  }

  async function setViewMode(mode, { persist = true } = {}) {
    if (mode !== "grid" && mode !== "list") return;
    currentViewMode = mode;
    if (mode === "list") gridDetailItemId = null;
    syncViewToggleButtons();
    renderCaptureList();
    if (persist) {
      const siteKey = currentSiteKey();
      if (siteKey) {
        const nextMap = { ...(uiPrefs.viewModeBySite ?? {}), [siteKey]: mode };
        uiPrefs = { ...uiPrefs, viewModeBySite: nextMap };
        const updated = await api.runtime.sendMessage({
          type: "ui_prefs_set",
          prefs: { viewModeBySite: { [siteKey]: mode } }
        }).catch(() => null);
        if (updated && typeof updated === "object") {
          uiPrefs = { ...uiPrefs, ...updated, viewModeBySite: updated.viewModeBySite ?? nextMap };
        }
      }
    }
  }

  function renderNodeSelectors() {
    const nodes = bridgeState.nodes ?? [];
    const captureSelect = el("ui-capture-node");
    if (captureSelect) {
      const selected = effectiveCaptureNodeId();
      captureSelect.replaceChildren();
      if (!bridgeConnected) {
        const opt = doc.createElement("option");
        opt.value = "";
        opt.textContent = "桥接未连接";
        captureSelect.append(opt);
      } else if (nodeQueryFailed || !nodes.length || bridgeState.host_connected === false) {
        const opt = doc.createElement("option");
        opt.value = "";
        opt.textContent = nodeQueryFailed ? "节点连接失败，请检查助手版本" :
          bridgeState.host_connected === false ? "本机服务未连接" : "未检测到节点";
        captureSelect.append(opt);
      } else {
        for (const node of nodes) {
          const opt = doc.createElement("option");
          opt.value = node.node_id;
          const kindLabel = node.kind === "local" ? "本机" : "远端";
          const statusDot = node.online ? "●" : "○";
          opt.textContent = `${statusDot} ${node.label} (${kindLabel})`;
          if (node.node_id === selected) opt.selected = true;
          captureSelect.append(opt);
        }
        captureSelect.value = selected;
      }
    }

    const remotes = nodes.filter((n) => n.kind === "remote");
    const subPref = effectiveSubscriptionNodeId();
    for (const selectId of ["ui-sub-node-pref", "author-sub-node"]) {
      const sel = el(selectId);
      if (!sel) continue;
      sel.replaceChildren();
      if (!remotes.length) {
        const opt = doc.createElement("option");
        opt.value = "";
        opt.textContent = "无可用远端节点 (仅本机)";
        sel.append(opt);
        sel.disabled = true;
      } else {
        sel.disabled = false;
        for (const node of remotes) {
          const opt = doc.createElement("option");
          opt.value = node.node_id;
          opt.textContent = `${node.online ? "●" : "○"} ${node.label}`;
          if (node.node_id === subPref) opt.selected = true;
          sel.append(opt);
        }
        sel.value = subPref;
      }
    }
  }

  function renderNodesPanel() {
    const list = el("nodes-list");
    if (!list) return;
    list.replaceChildren();
    const nodes = bridgeConnected && !nodeQueryFailed && bridgeState.host_connected !== false
      ? bridgeState.nodes ?? [] : [];
    if (!nodes.length) {
      const empty = doc.createElement("p");
      empty.className = "detail";
      empty.textContent = !bridgeConnected ? "本机 Trove Bridge 未连接。"
        : nodeQueryFailed || bridgeState.host_connected === false
          ? "无法读取节点。请确认本机 Trove 正在运行、原生助手与应用版本匹配，再刷新节点。"
          : "未检测到已配对节点。";
      list.append(empty);
    } else {
      for (const node of nodes) {
        const card = doc.createElement("article");
        card.className = "node-card";
        const head = doc.createElement("div");
        head.className = "node-head";
        const title = doc.createElement("strong");
        title.textContent = `${node.label} (${node.kind === "local" ? "本机" : "配对远端"})`;
        const badge = doc.createElement("span");
        badge.className = "status-badge";
        badge.dataset.tone = node.online ? "positive" : "attention";
        badge.textContent = node.online ? "在线" : "离线";
        head.append(title, badge);
        const detail = doc.createElement("p");
        detail.className = "detail";
        const caps = [
          node.has_scheduler ? "支持订阅调度" : "仅一次性采集",
          `插件 ${node.plugins?.length ?? 0}`,
          `线路 ${node.route_modes?.length ?? 0}`,
          `就绪账号 ${(node.ready_accounts ?? []).filter((a) => a.ready).length}`
        ];
        detail.textContent = caps.join(" · ");
        card.append(head, detail);
        list.append(card);
      }
    }
    const hasNodeIssue = !nodes.length || nodes.some((n) => !n.online);
    const dot = el("nodes-error-dot");
    if (dot) dot.hidden = !hasNodeIssue;
  }

  function renderAuthorBar() {
    const bar = el("author-sub-bar");
    if (!bar) return;
    if (!authorDescriptor) {
      bar.hidden = true;
      return;
    }
    bar.hidden = false;
    bar.classList?.toggle?.("is-compact", !authorBarExpanded);

    const bodyEl = el("author-sub-body");
    if (bodyEl) bodyEl.hidden = !authorBarExpanded;

    el("author-sub-name").textContent = authorDescriptor.display_name;
    el("author-sub-handle").textContent = authorDescriptor.handle
      ? `@${authorDescriptor.handle} · ${authorDescriptor.provider}`
      : authorDescriptor.provider;

    const remotes = (bridgeState.nodes ?? []).filter((n) => n.kind === "remote");
    const nodeField = el("author-sub-node-field");
    const controlsRow = el("author-sub-controls");
    const nodeHint = el("author-sub-node-hint");
    const hideNodePicker = remotes.length <= 1;
    if (nodeField) nodeField.hidden = hideNodePicker;
    if (controlsRow) controlsRow.classList?.toggle?.("is-single-control", hideNodePicker);
    if (nodeHint) {
      if (remotes.length === 1) {
        nodeHint.hidden = false;
        nodeHint.textContent = `订阅远端节点：${remotes[0].online ? "●" : "○"} ${remotes[0].label}`;
      } else {
        nodeHint.hidden = true;
        nodeHint.textContent = "";
      }
    }

    const chosenRemote = el("author-sub-node")?.value || effectiveSubscriptionNodeId();
    const chosenAccount = el("author-sub-account")?.value || null;
    const elig = authorEligibility ?? evaluateClientSubscriptionEligibility(
      bridgeState.nodes ?? [],
      chosenRemote || null,
      authorDescriptor.provider,
      chosenAccount
    );

    const creatorId = subscriptionCreatorId(authorDescriptor);
    const statusBadge = el("author-sub-status");
    const subState = authorSubscription?.status ?? "not_subscribed";
    if (subState === "active") {
      statusBadge.textContent = "已启用";
      statusBadge.dataset.tone = "positive";
    } else if (subState === "paused") {
      statusBadge.textContent = "已暂停";
      statusBadge.dataset.tone = "pending";
    } else {
      statusBadge.textContent = creatorId ? "未订阅" : "待识别";
      statusBadge.dataset.tone = "neutral";
    }

    const toggleBtn = el("author-sub-toggle");
    if (toggleBtn) {
      toggleBtn.textContent = authorBarExpanded
        ? "收起 ▴"
        : (subState === "not_subscribed" ? "+ 订阅 ▾" : "管理订阅 ▾");
      toggleBtn.setAttribute?.("aria-expanded", authorBarExpanded ? "true" : "false");
    }

    const blockEl = el("author-sub-block");
    if (!elig.eligible && elig.block_reason) {
      blockEl.hidden = false;
      blockEl.textContent = SUB_BLOCK_LABELS[elig.block_reason] ?? `暂不可订阅 (${elig.block_reason})`;
    } else if (!creatorId) {
      blockEl.hidden = false;
      blockEl.textContent = "尚未确认作者的数字 ID。请刷新作者主页，加载完成后再打开 Trove。";
    } else {
      blockEl.hidden = true;
      blockEl.textContent = "";
    }

    // Account picker when multiple ready accounts exist.
    const accountRow = el("author-sub-account-row");
    const accountSel = el("author-sub-account");
    if (accountRow && accountSel) {
      const candidates = elig.candidate_accounts ?? [];
      if (candidates.length > 1) {
        accountRow.hidden = false;
        const prev = accountSel.value;
        accountSel.replaceChildren();
        const prompt = doc.createElement("option");
        prompt.value = "";
        prompt.textContent = "请选择账号…";
        accountSel.append(prompt);
        for (const acc of candidates) {
          const opt = doc.createElement("option");
          opt.value = acc.account_id;
          opt.textContent = `${acc.label} (${acc.remote_id})`;
          if (acc.account_id === prev) opt.selected = true;
          accountSel.append(opt);
        }
        accountSel.value = prev;
      } else {
        accountRow.hidden = true;
        accountSel.replaceChildren();
      }
    }

    // Tag chips & clickable candidate_tags chips when adapter supports tags.
    const tagsSection = el("author-sub-tags-section");
    if (tagsSection) {
      tagsSection.hidden = !authorDescriptor.supports_tags;
      if (authorDescriptor.supports_tags) {
        const container = el("author-sub-tags");
        container.replaceChildren();
        for (const tag of authorTags) {
          const chip = doc.createElement("span");
          chip.className = "tag-chip";
          const label = doc.createElement("span");
          label.textContent = tag;
          label.title = tag;
          const removeBtn = doc.createElement("button");
          removeBtn.type = "button";
          removeBtn.textContent = "×";
          removeBtn.setAttribute?.("aria-label", `移除标签 ${tag}`);
          removeBtn.addEventListener("click", () => {
            authorTags = authorTags.filter((item) => item !== tag);
            renderAuthorBar();
          });
          chip.append(label, removeBtn);
          container.append(chip);
        }

        const candidateContainer = el("author-sub-candidate-tags");
        if (candidateContainer) {
          candidateContainer.replaceChildren();
          const candidates = Array.isArray(authorDescriptor.candidate_tags)
            ? authorDescriptor.candidate_tags : [];
          if (candidates.length > 0) {
            candidateContainer.hidden = false;
            const heading = doc.createElement("span");
            heading.className = "candidate-tags-label";
            heading.textContent = "作品标签：";
            candidateContainer.append(heading);
            for (const tag of candidates) {
              const btn = doc.createElement("button");
              btn.type = "button";
              const isSelected = authorTags.includes(tag);
              btn.className = isSelected ? "candidate-tag-btn is-selected" : "candidate-tag-btn";
              btn.dataset.candidateTag = tag;
              btn.title = tag;
              btn.setAttribute?.("aria-pressed", isSelected ? "true" : "false");
              btn.textContent = isSelected ? `✓ ${tag}` : `+ ${tag}`;
              btn.addEventListener("click", () => {
                if (authorTags.includes(tag)) {
                  authorTags = authorTags.filter((t) => t !== tag);
                } else if (authorTags.length < 64) {
                  authorTags = [...authorTags, tag];
                }
                renderAuthorBar();
              });
              candidateContainer.append(btn);
            }
          } else {
            candidateContainer.hidden = true;
          }
        }

        const modeSelect = el("author-sub-tag-mode");
        if (modeSelect) modeSelect.value = authorTagMode;
      }
    }

    const submitBtn = el("author-sub-submit");
    if (submitBtn) {
      submitBtn.textContent = subState === "not_subscribed" ? "添加订阅" : "更新订阅";
      submitBtn.disabled = !elig.eligible || !creatorId || submitting;
    }
  }

  async function probeHlsItem(item) {
    if (!item || !isHlsItem(item)) return;
    const prev = hlsProbeStates.get(item.id);
    if (prev?.status === "loading") return;
    const reqGen = scanGeneration;
    hlsProbeStates.set(item.id, { status: "loading", playlist: null, readOnly: false, error: null });
    renderCaptureList();
    try {
      const resp = await api.runtime.sendMessage({
        type: "probe_hls_playlist",
        url: item.url,
        bandwidthBps: item.bitrateBps ?? null
      });
      if (scanGeneration !== reqGen) return;
      if (resp?.ok && resp.playlist) {
        const playlist = resp.playlist;
        // Preserve adapter rendition identities: for adapter-backed items (non-generic view,
        // existing adapter qualities, or explicit source/media key), keep HLS probe strictly read-only
        // without overwriting item.qualities, item.url, item.sourceKey, or item.selected_quality_id.
        const isAdapterBacked = Boolean(
          (currentDescriptor?.viewKind && currentDescriptor.viewKind !== "generic")
          || item.sourceKey
          || item.base_source_key
          || item.baseSourceKey
          || item.mediaExternalId
          || item.media_external_id
          || (Array.isArray(item.qualities) && item.qualities.length > 0 && !item._hlsInjectedQualities)
        );
        hlsProbeStates.set(item.id, {
          status: "ready",
          playlist,
          readOnly: isAdapterBacked,
          error: null
        });
        if (!isAdapterBacked && Array.isArray(playlist.variants) && playlist.variants.length > 0) {
          const masterUrl = item._baseSnapshot?.url ?? item.url;
          const bestVariant = selectDefaultQuality(playlist.variants);
          const masterOption = {
            id: "hls-master",
            label: "自动 (主清单)",
            url: masterUrl,
            kind: "video",
            format: "application/vnd.apple.mpegurl",
            is_original: true
          };
          if (bestVariant?.width) masterOption.width = bestVariant.width;
          if (bestVariant?.height) masterOption.height = bestVariant.height;
          if (bestVariant?.bitrate_bps) masterOption.bitrate_bps = bestVariant.bitrate_bps;
          item.qualities = [masterOption, ...playlist.variants];
          item._hlsInjectedQualities = true;
          const requestedQualityId = item.selected_quality_id ?? item.selectedQualityId ?? "hls-master";
          applyQualitySelection(item, requestedQualityId);
        }
        if (playlist.durationMs) item.durationMs = playlist.durationMs;
        if (playlist.segmentCount) item.segmentCount = playlist.segmentCount;
        if (playlist.bandwidthBps && !item.bitrateBps) item.bitrateBps = playlist.bandwidthBps;
        if (playlist.estimatedSizeBytes && !item.sizeBytes) {
          item.estimatedSizeBytes = playlist.estimatedSizeBytes;
        } else if (playlist.totalDurationSec && item.bitrateBps && !item.sizeBytes) {
          item.estimatedSizeBytes = Math.round((playlist.totalDurationSec * item.bitrateBps) / 8);
        }
      } else {
        hlsProbeStates.set(item.id, {
          status: "error",
          playlist: null,
          readOnly: false,
          error: resp?.error ?? "probe_failed"
        });
      }
    } catch {
      if (scanGeneration !== reqGen) return;
      hlsProbeStates.set(item.id, { status: "error", playlist: null, readOnly: false, error: "probe_failed" });
    }
    if (scanGeneration === reqGen) renderCaptureList();
  }

  function isUncertainExternalResult(result) {
    return result?.type === "unconfirmed" || result?.type === "external_operation_uncertain";
  }

  function recordUncertainExternalOpInUi(requestId, result, fallback) {
    const entry = {
      request_id: result.request_id || requestId || uuidv7(),
      action_kind: "external_operation",
      external_op: result.external_op ?? fallback.external_op ?? null,
      provider: result.provider ?? fallback.provider ?? null,
      operation_id: result.operation_id ?? fallback.operation_id ?? null,
      command_id: result.command_id ?? fallback.command_id ?? null,
      target_node_id: result.target_node_id ?? fallback.target_node_id ?? null,
      capture_id: null,
      subscription_id: null,
      timed_out_at_ms: Date.now()
    };
    unconfirmedOps = [
      ...unconfirmedOps.filter((op) => op.request_id !== entry.request_id),
      entry
    ];
    return entry;
  }

  function emptyRelayState() {
    return {
      phase: "idle",
      operationId: null,
      revision: null,
      confirmationId: null,
      quote: null,
      quoteChangedOnReconcile: false,
      readyDigest: null,
      publishedFileId: null,
      jobCommandId: null,
      errorMessage: null
    };
  }

  function relayProgress(state) {
    if (state.phase === "published") return `已发布文件（Item ID ${state.publishedFileId}）。`;
    if (state.errorMessage) return state.errorMessage;
    if (currentDescriptor?.relay?.import_on_click) {
      if (state.phase === "publishing") return "已交给目标节点下载入库，可关闭弹窗。";
      if (state.phase === "accepted") return "上游已受理，可继续原任务。";
      return "已同步原任务状态。";
    }
    if (state.phase === "publishing") return "已提交入库，请核对原任务的发布结果。";
    if (state.phase === "accepted") {
      return state.readyDigest ? "文件已就绪，请点击「入库 (Publish)」。" : "上游处理中，请稍后再次刷新。";
    }
    if (state.phase === "confirmed") return "该报价已确认，可直接点击「继续派发 (Dispatch)」。";
    if (state.quoteChangedOnReconcile) return "报价条款已更新，请重新核对最新费用后再确认。";
    return "已同步操作状态。";
  }

  function applyExternalReceiptToRelayState(prevState, receipt, { isReconcile = false } = {}) {
    const prev = prevState ?? emptyRelayState();
    const nextQuote = receipt.quote ?? null;
    const prevQuoteDigest = prev.quote?.quote_digest ?? null;
    const nextQuoteDigest = nextQuote?.quote_digest ?? null;
    const prevQuoteKey = JSON.stringify(prev.quote ?? null);
    const nextQuoteKey = JSON.stringify(nextQuote);
    const quoteChanged = isReconcile && Boolean(prev.quote) && (
      prevQuoteDigest !== nextQuoteDigest || prevQuoteKey !== nextQuoteKey
    );

    const next = {
      phase: "error",
      targetNodeId: receipt.target_node_id ?? prev.targetNodeId,
      operationId: receipt.operation_id || prev.operationId || null,
      revision: receipt.revision ?? prev.revision ?? null,
      confirmationId: receipt.confirmation_id ?? null,
      quote: nextQuote,
      quoteChangedOnReconcile: false,
      readyDigest: receipt.ready_digest ?? null,
      publishedFileId: receipt.published_file_id ?? null,
      jobCommandId: receipt.job_command_id ?? null,
      failedPublication: canRetryPublication(receipt) ? receipt : null,
      errorMessage: receipt.error_message ?? null
    };

    if (next.publishedFileId) {
      next.phase = "published";
      next.errorMessage = null;
    } else if (next.jobCommandId) {
      next.phase = next.errorMessage ? "failed" : "publishing";
      if (next.errorMessage === "publication_failed") next.errorMessage = "入库任务失败，请核对原任务。";
      if (next.errorMessage === "publication_cancelled") next.errorMessage = "入库任务已取消。";
    } else if (receipt.state === "accepted") {
      if (next.errorMessage === "inspection_rejected") {
        next.phase = "failed";
        next.errorMessage = "上游任务失败或已过期，无法入库。";
      } else {
        next.phase = "accepted";
        if (next.errorMessage === "inspection_unknown") next.errorMessage = "上游状态未知，请再次检查。";
      }
    } else if (receipt.state === "quoted") {
      if (next.confirmationId) {
        // Already confirmed durably: resume directly at Dispatch using existing confirmation_id.
        next.phase = "confirmed";
      } else {
        next.phase = "quoted";
        next.quoteChangedOnReconcile = quoteChanged;
      }
    } else if (receipt.state === "need_confirm" || receipt.state === "not_sent") {
      // Keep original operation_id and updated revision so Re-Quote invokes `quote`, never a new `select`.
      next.phase = "needs_requote";
      if (!next.errorMessage) {
        next.errorMessage = receipt.state === "need_confirm"
          ? currentDescriptor?.relay?.import_on_click
            ? "上游要求重新报价，可继续原任务。"
            : "上游条款或价格已变化，请对原操作重新报价确认。"
          : "上游请求未发出 (not_sent)，可对原操作重新报价。";
      }
    } else if (receipt.state === "dispatch_fenced" || receipt.state === "unknown") {
      next.phase = "unconfirmed";
      if (!next.errorMessage) next.errorMessage = `派发结果待核对 (${receipt.state})，请刷新操作状态。`;
    } else if (receipt.state === "withdrawn") {
      next.phase = "cancelled";
    } else if (receipt.state === "selected") {
      next.phase = "needs_requote";
    } else {
      next.phase = "error";
      if (!next.errorMessage) next.errorMessage = `操作状态：${receipt.state}`;
    }
    return next;
  }

  async function importReusableRelayLink(link) {
    if (relayBusy || !link) return;
    const click = { at: Date.now(), start: performance.now(), selection: 0 };
    const feedback = el("relay-feedback");
    // Enforce the same unconfirmed submit_capture guard as `#ui-import-selected`.
    const pendingUnconfirmed = unconfirmedOps.find((op) => op.action_kind === "submit_capture");
    if (pendingUnconfirmed) {
      relayBusy = true;
      renderRelayCard();
      try {
        const rec = await api.runtime.sendMessage({
          type: "bridge_reconcile_unconfirmed",
          requestId: pendingUnconfirmed.request_id
        });
        if (rec?.ok) {
          applyBridgePush(true, rec.state, rec.unconfirmed);
          if (feedback) feedback.textContent = "已同步节点任务状态，请在任务页核对后决定是否重新导入。";
          setActiveTab("tasks");
        } else if (feedback) {
          feedback.textContent = "仍无法连接桥接节点，原提交状态仍未确认 (unconfirmed)。";
        }
      } finally {
        relayBusy = false;
        renderRelayCard();
        renderFooter();
      }
      return;
    }

    if (link.expires_at_ms && link.expires_at_ms <= Date.now()) {
      if (feedback) feedback.textContent = "该直链已过期，请重新获取报价。";
      renderRelayCard();
      return;
    }
    const targetNodeId = effectiveCaptureNodeId();
    if (!targetNodeId) {
      if (feedback) feedback.textContent = "请先选择在线目标节点。";
      return;
    }
    relayBusy = true;
    renderRelayCard();
    try {
      const node = (bridgeState.nodes ?? []).find((n) => n.node_id === targetNodeId);
      let capture = null;
      if (link.capture !== undefined && link.capture !== null) {
        // Strictly bind adapter prebuilt capture to ONLY the single approved link.url.
        const checked = validateReusableLinkCapture(link.capture, link.url, {
          expectedProvider: currentDescriptor?.relay?.provider ?? null,
          now: Date.now(),
          checkExpiry: true
        });
        if (!checked.ok) {
          if (feedback) feedback.textContent = `直链捕获载荷校验失败 (${checked.reason})，已拒绝提交。`;
          return;
        }
        capture = checked.capture;
      } else {
        const pageUrlStr = currentTab?.url || currentDescriptor?.pageMetadata?.canonical_url || link.url;
        const ua = userAgent();
        const snapshot = {
          url: pageUrlStr,
          title: currentDescriptor?.pageMetadata?.title || link.label || currentTab?.title || "Relay capture",
          user_agent: ua,
          source_key: link.work_external_id ?? currentDescriptor?.workExternalId ?? null,
          page_metadata: currentDescriptor?.pageMetadata
        };
        const mediaItem = {
          url: link.url,
          display_name: link.label,
          source_key: link.media_external_id ?? null
        };
        capture = prepareCapture(
          snapshot,
          [mediaItem],
          [[{ name: "user-agent", value: ua }]],
          uuidv7(),
          Date.now(),
          [{ name: "user-agent", value: ua }],
          {
            provider: "browser",
            page_metadata: currentDescriptor?.pageMetadata
          }
        );
      }
      const resp = await api.runtime.sendMessage({
        type: "bridge_rpc",
        batch: captureBatch([{ capture, chosen: [link] }], [link], click),
        index: 0,
        action: {
          kind: "submit_capture",
          target_node_id: targetNodeId,
          route_mode: link.route_mode ?? node?.default_route_mode ?? null,
          capture
        }
      });
      if (resp?.result?.type === "capture_submitted") {
        if (feedback) feedback.textContent = `已复用直链并提交到 ${node?.label ?? targetNodeId}。`;
        await refreshBridgeState();
      } else if (resp?.result?.type === "unconfirmed") {
        unconfirmedOps = [
          ...unconfirmedOps.filter((op) => op.request_id !== resp.result.request_id),
          {
            request_id: resp.result.request_id,
            action_kind: "submit_capture",
            capture_key: resp.result.capture_key,
            target_node_id: targetNodeId
          }
        ];
        if (feedback) feedback.textContent = "直链导入超时，状态未确认 (unconfirmed)，请在任务页核对。";
      } else if (feedback) {
        feedback.textContent = `直链导入失败 (${resp?.result?.code ?? "host_unavailable"})`;
      }
    } catch (error) {
      if (feedback) feedback.textContent = error?.message || "直链导入失败。";
    } finally {
      relayBusy = false;
      renderRelayCard();
      renderFooter();
    }
  }

  async function runQuoteOnOperation(relay, req, operationId, expectedRevision, targetNodeId, node) {
    const state = relayRequestStates.get(req.id);
    const feedback = el("relay-feedback");
    const quoteOp = {
      op: "quote",
      command_id: uuidv7(),
      operation_id: operationId,
      expected_revision: expectedRevision
    };
    if (req.route_mode || node?.default_route_mode) {
      quoteOp.route_mode = req.route_mode || node.default_route_mode;
    }
    const quoteResp = await api.runtime.sendMessage({
      type: "bridge_rpc",
      action: {
        kind: "external_operation",
        target_node_id: targetNodeId,
        provider: relay.provider,
        operation: quoteOp
      }
    }).catch(() => null);
    const result = quoteResp?.result;
    const code = result?.code ?? "host_unavailable";
    // A committed quote advances the revision even if its reply never arrives.
    // Recover the original receipt before offering another action.
    if (result?.type !== "external_operation" && (isUncertainExternalResult(result)
        || ["host_unavailable", "node_offline", "unconfirmed", "conflict"].includes(code))) {
      if (!state || state !== relayRequestStates.get(req.id)) return;
      state.operationId = operationId;
      state.revision = expectedRevision;
      await runRelayStep(relay, state, targetNodeId, { op: "get", operation_id: operationId });
      return;
    }
    const quoted = result?.result;
    if (result?.type !== "external_operation" || quoted?.operation_id !== operationId
        || quoted.provider !== relay.provider || quoted.target_node_id !== targetNodeId) {
      relayRequestStates.set(req.id, {
        ...emptyRelayState(),
        phase: "needs_requote",
        operationId,
        revision: expectedRevision,
        errorMessage: `报价失败 (${code})`
      });
      if (feedback) feedback.textContent = `获取报价失败 (${code})`;
      return;
    }
    const nextState = applyExternalReceiptToRelayState(relayRequestStates.get(req.id), quoted);
    relayRequestStates.set(req.id, nextState);
    if (feedback) {
      feedback.textContent = hasPaidPreview(nextState.quote)
        ? "已获取报价，请核对详情后点击「确认并派发」。"
        : "已获取报价，但报价确认详情不完整，暂不可启用付费确认。";
    }
  }

  function relaySelection(req, node) {
    const selectOp = {
      op: "select",
      command_id: uuidv7(),
      operation_id: uuidv7(),
      target: req.target,
      action_kind: req.action_kind
    };
    if (req.account_id) selectOp.account_id = req.account_id;
    if (req.route_mode || node?.default_route_mode) selectOp.route_mode = req.route_mode || node.default_route_mode;
    if (req.selection_json !== undefined) selectOp.selection_json = req.selection_json;
    else if (req.input_json !== undefined) selectOp.input_json = req.input_json;
    if (req.origin_provider) selectOp.origin_provider = req.origin_provider;
    if (req.origin_account_id) selectOp.origin_account_id = req.origin_account_id;
    if (req.origin_source_target) selectOp.origin_source_target = req.origin_source_target;
    if (req.source_label || req.label) selectOp.source_label = req.source_label || req.label;
    if (req.work_external_id || currentDescriptor?.workExternalId) {
      selectOp.work_external_id = req.work_external_id || currentDescriptor.workExternalId;
    }
    if (req.source_format_name) selectOp.source_format_name = req.source_format_name;
    if (req.source_format_version) selectOp.source_format_version = req.source_format_version;
    if (req.selection_format_name) selectOp.selection_format_name = req.selection_format_name;
    if (req.selection_format_version) selectOp.selection_format_version = req.selection_format_version;
    if (req.selected_ref_format_name) selectOp.selected_ref_format_name = req.selected_ref_format_name;
    if (req.selected_ref_format_version) selectOp.selected_ref_format_version = req.selected_ref_format_version;
    if (req.selected_key) selectOp.selected_key = req.selected_key;
    return selectOp;
  }

  const importableRelayPhases = new Set(["idle", "error", "cancelled", "quoted", "confirmed", "needs_requote", "accepted"]);

  function retryablePublication(relay, req, state) {
    const failed = state?.failedPublication;
    return relay.import_on_click === true && state?.phase === "failed" && failed
      && failed.provider === relay.provider && failed.target === req.selected_key
      && !unconfirmedOps.some((op) => op.action_kind === "external_operation"
        && op.operation_id === failed.operation_id);
  }

  async function importRelayRequest(relay, req, failed = null) {
    const targetNodeId = effectiveCaptureNodeId();
    const node = bridgeState.nodes?.find((n) => n.node_id === targetNodeId);
    const previous = relayRequestStates.get(req.id);
    if (relayBusy || !node?.online || !bridgeConnected || relay.import_on_click !== true
        || currentDescriptor?.relay !== relay || currentDescriptor.workExternalId !== req.work_external_id
        || (previous?.targetNodeId && previous.targetNodeId !== targetNodeId)) return;
    if (failed) {
      if (previous?.failedPublication !== failed || !retryablePublication(relay, req, previous)) return;
    } else if (previous && !importableRelayPhases.has(previous.phase)) {
      return;
    }

    // Keep only transient display state here. Closing the popup must not cancel the import.
    const pending = { ...(previous ?? emptyRelayState()), targetNodeId, phase: "importing", errorMessage: null };
    relayRequestStates.set(req.id, pending);
    const feedback = el("relay-feedback");
    if (feedback) feedback.textContent = failed ? "正在核对原任务并重试入库。" : "正在中转并导入，可关闭弹窗。";
    renderRelayCard();
    const action = {
      kind: "external_operation", provider: relay.provider, target_node_id: targetNodeId,
      operation: failed ? {
        op: "retry_publication", failed, target: req.target, selected_key: req.selected_key,
        origin_provider: req.origin_provider, origin_source_target: req.origin_source_target,
        work_external_id: req.work_external_id, account_id: req.account_id,
        route_mode: req.route_mode || node.default_route_mode
      } : relaySelection(req, node)
    };
    const message = { type: "relay_import", action };
    if (previous?.operationId) {
      message.resume = { target_node_id: targetNodeId, operation_id: previous.operationId };
    }
    const response = await api.runtime.sendMessage(message).catch(() => null);
    if (relayRequestStates.get(req.id) !== pending) return;
    const result = response?.result;
    const receipt = result?.type === "external_operation" ? result.result : null;
    let next;
    if (receipt?.operation_id && Number.isSafeInteger(receipt.revision) && receipt.revision > 0
        && receipt.target_node_id === targetNodeId
        && receipt.provider === relay.provider && receipt.target === req.selected_key
        && (!message.resume || message.resume.operation_id === receipt.operation_id)
        && (!failed || (receipt.revision > failed.revision && (receipt.published_file_id
          || (receipt.job_command_id && receipt.job_command_id !== failed.job_command_id))))) {
      next = applyExternalReceiptToRelayState(previous, receipt);
    } else if (failed) {
      // The node may have accepted a new job. Reconcile by operation id only.
      next = { ...pending, phase: "unconfirmed", jobCommandId: null, failedPublication: null,
        errorMessage: "入库结果未确认，请刷新进度核对原任务。" };
    } else if (isUncertainExternalResult(result) || !result || receipt) {
      const opId = isUncertainExternalResult(result) ? result.operation_id : previous?.operationId;
      next = { ...pending, phase: "unconfirmed", operationId: opId ?? null,
        errorMessage: "暂未收到匹配的导入回执，请查询原任务状态。" };
    } else {
      next = { ...pending, phase: "error", operationId: previous?.operationId ?? null,
        errorMessage: `中转导入失败 (${result.code ?? "host_unavailable"})` };
    }
    relayRequestStates.set(req.id, next);
    if (effectiveCaptureNodeId() !== targetNodeId) return;
    if (feedback) feedback.textContent = relayProgress(next);
    renderRelayCard();
    if (next.phase === "published") await queryCatalogDedup();
  }

  async function quoteRelayRequest(relay, req) {
    if (relayBusy || !relay || !req) return;
    const feedback = el("relay-feedback");
    const targetNodeId = effectiveCaptureNodeId();
    if (!targetNodeId) {
      if (feedback) feedback.textContent = "请先选择在线目标节点。";
      return;
    }
    const node = (bridgeState.nodes ?? []).find((n) => n.node_id === targetNodeId);
    relayBusy = true;
    relayRequestStates.set(req.id, { ...emptyRelayState(), phase: "quoting" });
    renderRelayCard();
    try {
      const selectOp = relaySelection(req, node);
      const selectResp = await api.runtime.sendMessage({
        type: "bridge_rpc",
        action: {
          kind: "external_operation",
          target_node_id: targetNodeId,
          provider: relay.provider,
          operation: selectOp
        }
      });
      if (selectResp?.result?.type !== "external_operation") {
        const code = selectResp?.result?.code ?? "host_unavailable";
        relayRequestStates.set(req.id, {
          ...emptyRelayState(),
          phase: "error",
          errorMessage: `选择操作失败 (${code})`
        });
        if (feedback) feedback.textContent = `获取报价失败 (${code})`;
        return;
      }
      const selected = selectResp.result.result;
      await runQuoteOnOperation(relay, req, selected.operation_id, selected.revision, targetNodeId, node);
    } catch (error) {
      relayRequestStates.set(req.id, {
        ...emptyRelayState(),
        phase: "error",
        errorMessage: error?.message || "报价请求异常"
      });
    } finally {
      relayBusy = false;
      renderRelayCard();
    }
  }

  async function requoteRelayRequest(relay, req) {
    if (relayBusy || !relay || !req) return;
    const state = relayRequestStates.get(req.id);
    if (!state?.operationId || !state?.revision) {
      await quoteRelayRequest(relay, req);
      return;
    }
    const feedback = el("relay-feedback");
    const targetNodeId = effectiveCaptureNodeId();
    if (!targetNodeId) {
      if (feedback) feedback.textContent = "请先选择在线目标节点。";
      return;
    }
    const node = (bridgeState.nodes ?? []).find((n) => n.node_id === targetNodeId);
    relayBusy = true;
    state.phase = "quoting";
    state.quoteChangedOnReconcile = false;
    renderRelayCard();
    try {
      await runQuoteOnOperation(relay, req, state.operationId, state.revision, targetNodeId, node);
    } catch (error) {
      state.phase = "needs_requote";
      state.errorMessage = error?.message || "重新报价异常";
    } finally {
      relayBusy = false;
      renderRelayCard();
    }
  }

  // A lost response may follow a committed write. Only Get may reconcile it.
  async function runRelayStep(relay, state, targetNodeId, operation) {
    const feedback = el("relay-feedback");
    const action = { kind: "external_operation", target_node_id: targetNodeId, provider: relay.provider, operation };
    const response = await api.runtime.sendMessage({ type: "bridge_rpc", action }).catch(() => null);
    const result = response?.result;
    const receipt = result?.type === "external_operation" ? result.result : null;
    const matched = receipt && receipt.operation_id === state.operationId
      && receipt.provider === relay.provider && receipt.target_node_id === targetNodeId
      && (!state.jobCommandId || receipt.job_command_id === state.jobCommandId)
      && Number.isSafeInteger(receipt.revision) && receipt.revision >= (state.revision ?? 0);
    if (!matched) {
      if (isUncertainExternalResult(result)) {
        recordUncertainExternalOpInUi(response.request_id, result, {
          external_op: operation.op, operation_id: state.operationId, command_id: operation.command_id,
          provider: relay.provider, target_node_id: targetNodeId
        });
      }
      state.phase = "unconfirmed";
      state.errorMessage = operation.op === "publish"
        ? "入库结果未确认，节点可能仍在执行，请核对原操作，切勿重复提交。"
        : `操作结果未确认 (${result?.code ?? "unconfirmed"})，请核对原操作，切勿重复提交。`;
    } else if (operation.op === "confirm" && (
      receipt.state !== "quoted" || receipt.confirmation_id !== operation.command_id
      || receipt.quote?.quote_digest !== state.quote.quote_digest
      || receipt.quote?.confirmation_digest !== state.quote.confirmation_digest
      || !hasPaidPreview(receipt.quote)
    )) {
      state.phase = "unconfirmed";
      state.errorMessage = "确认回执与报价不符，已停止派发，请核对原操作。";
    } else {
      Object.assign(state, applyExternalReceiptToRelayState(state, receipt, { isReconcile: operation.op === "get" }));
      if (operation.op === "publish" && !state.jobCommandId && !state.publishedFileId) {
        state.phase = "unconfirmed";
        state.errorMessage ||= "尚未收到入库回执，请核对原操作。";
      }
    }
    if (feedback) feedback.textContent = relayProgress(state);
    return Boolean(matched);
  }

  async function runPublishForAcceptedState(relay, req, state, targetNodeId, node) {
    if (state.phase !== "accepted" || !state.readyDigest || state.jobCommandId || state.errorMessage
        || !state.quote?.display_name) return;
    const publish = {
      op: "publish", command_id: uuidv7(), operation_id: state.operationId,
      expected_revision: state.revision, ready_digest: state.readyDigest,
      name: relayPublicationName(state.quote.display_name)
    };
    if (req.route_mode || node?.default_route_mode) publish.route_mode = req.route_mode || node.default_route_mode;
    state.phase = "publishing";
    renderRelayCard();
    await runRelayStep(relay, state, targetNodeId, publish);
    await refreshBridgeState();
  }

  async function runInspectForAcceptedState(relay, req, state, targetNodeId, node) {
    if (state.phase !== "accepted" || state.jobCommandId) return;
    const inspect = {
      op: "inspect", command_id: uuidv7(), operation_id: state.operationId, expected_revision: state.revision
    };
    if (req.route_mode || node?.default_route_mode) inspect.route_mode = req.route_mode || node.default_route_mode;
    renderRelayCard();
    await runRelayStep(relay, state, targetNodeId, inspect);
  }

  async function runDispatchForConfirmedState(relay, req, state, targetNodeId, node) {
    const dispatch = {
      op: "dispatch", command_id: uuidv7(), operation_id: state.operationId,
      expected_revision: state.revision, confirmation_id: state.confirmationId
    };
    if (req.route_mode || node?.default_route_mode) dispatch.route_mode = req.route_mode || node.default_route_mode;
    state.phase = "dispatching";
    renderRelayCard();
    await runRelayStep(relay, state, targetNodeId, dispatch);
    if (state.phase === "accepted" && !state.readyDigest && !state.errorMessage) {
      await runInspectForAcceptedState(relay, req, state, targetNodeId, node);
    }
    if (state.phase === "accepted" && state.readyDigest && !state.errorMessage) {
      await runPublishForAcceptedState(relay, req, state, targetNodeId, node);
    }
  }

  async function confirmAndDispatchRelayRequest(relay, req) {
    if (relayBusy || !relay || !req) return;
    const state = relayRequestStates.get(req.id);
    if (!state || state.phase !== "quoted" || !state.operationId || !state.revision) return;
    const feedback = el("relay-feedback");
    // Require a verified complete price preview bound to this quote revision before enabling paid consent.
    if (!hasPaidPreview(state.quote)) {
      state.errorMessage = "报价确认详情不完整，无法启用付费确认。";
      if (feedback) feedback.textContent = state.errorMessage;
      renderRelayCard();
      return;
    }
    if (state.quote?.expires_at_ms && state.quote.expires_at_ms <= Date.now()) {
      state.phase = "needs_requote";
      state.errorMessage = "报价已过期，请对原操作重新报价。";
      if (feedback) feedback.textContent = state.errorMessage;
      renderRelayCard();
      return;
    }
    const targetNodeId = effectiveCaptureNodeId();
    if (!targetNodeId) {
      if (feedback) feedback.textContent = "请先选择在线目标节点。";
      return;
    }
    const node = (bridgeState.nodes ?? []).find((n) => n.node_id === targetNodeId);
    relayBusy = true;
    state.phase = "confirming";
    state.quoteChangedOnReconcile = false;
    renderRelayCard();
    try {
      await runRelayStep(relay, state, targetNodeId, {
        op: "confirm", command_id: uuidv7(), operation_id: state.operationId,
        expected_revision: state.revision, accept_exact_request: true
      });
      if (state.phase === "confirmed") {
        await runDispatchForConfirmedState(relay, req, state, targetNodeId, node);
      }
    } finally {
      relayBusy = false;
      renderRelayCard();
    }
  }

  async function dispatchConfirmedRelayRequest(relay, req) {
    if (relayBusy || !relay || !req) return;
    const state = relayRequestStates.get(req.id);
    if (!state || state.phase !== "confirmed" || !state.operationId || !state.revision || !state.confirmationId || !hasPaidPreview(state.quote)) return;
    const feedback = el("relay-feedback");
    const targetNodeId = effectiveCaptureNodeId();
    if (!targetNodeId) {
      if (feedback) feedback.textContent = "请先选择在线目标节点。";
      return;
    }
    const node = (bridgeState.nodes ?? []).find((n) => n.node_id === targetNodeId);
    relayBusy = true;
    try {
      // Resume directly at Dispatch using the existing durable confirmation_id (never re-confirming).
      await runDispatchForConfirmedState(relay, req, state, targetNodeId, node);
    } finally {
      relayBusy = false;
      renderRelayCard();
    }
  }

  async function inspectRelayRequest(relay, req) {
    if (relayBusy || !relay || !req) return;
    const state = relayRequestStates.get(req.id);
    if (!state?.operationId || !state?.revision) return;
    const targetNodeId = effectiveCaptureNodeId();
    if (!targetNodeId) return;
    const node = (bridgeState.nodes ?? []).find((n) => n.node_id === targetNodeId);
    relayBusy = true;
    renderRelayCard();
    try {
      await runInspectForAcceptedState(relay, req, state, targetNodeId, node);
    } finally {
      relayBusy = false;
      renderRelayCard();
    }
  }

  async function publishRelayRequest(relay, req) {
    if (relayBusy || !relay || !req) return;
    const state = relayRequestStates.get(req.id);
    if (!state?.operationId || !state?.revision || !state?.readyDigest) return;
    const targetNodeId = effectiveCaptureNodeId();
    if (!targetNodeId) return;
    const node = (bridgeState.nodes ?? []).find((n) => n.node_id === targetNodeId);
    relayBusy = true;
    renderRelayCard();
    try {
      await runPublishForAcceptedState(relay, req, state, targetNodeId, node);
    } finally {
      relayBusy = false;
      renderRelayCard();
    }
  }

  async function cancelRelayRequest(relay, req) {
    if (relayBusy || !relay || !req) return;
    const state = relayRequestStates.get(req.id);
    if (!state?.operationId || !state?.revision) return;
    const targetNodeId = effectiveCaptureNodeId();
    if (!targetNodeId) return;
    relayBusy = true;
    renderRelayCard();
    try {
      await api.runtime.sendMessage({
        type: "bridge_rpc",
        action: {
          kind: "external_operation",
          target_node_id: targetNodeId,
          provider: relay.provider,
          operation: {
            op: "cancel",
            command_id: uuidv7(),
            operation_id: state.operationId,
            expected_revision: state.revision
          }
        }
      });
      state.phase = "cancelled";
      state.errorMessage = null;
      const feedback = el("relay-feedback");
      if (feedback) feedback.textContent = "已取消本次报价。";
    } finally {
      relayBusy = false;
      renderRelayCard();
    }
  }

  async function reconcileRelayRequest(relay, req) {
    if (relayBusy || !relay || !req) return;
    const state = relayRequestStates.get(req.id);
    if (!state?.operationId) return;
    const targetNodeId = effectiveCaptureNodeId();
    if (!targetNodeId) return;
    relayBusy = true;
    renderRelayCard();
    try {
      const matched = await runRelayStep(relay, state, targetNodeId, { op: "get", operation_id: state.operationId });
      if (matched) {
        unconfirmedOps = unconfirmedOps.filter(
          (op) => !(op.action_kind === "external_operation" && op.operation_id === state.operationId)
        );
        await refreshBridgeState();
      }
    } finally {
      relayBusy = false;
      renderRelayCard();
    }
  }

  async function rehydrateRelayOperations() {
    const relay = currentDescriptor?.relay ?? null;
    const requests = Array.isArray(relay?.requests) ? relay.requests : [];
    const targetNodeId = effectiveCaptureNodeId();
    if (!bridgeConnected || !targetNodeId || !relay || !requests.length) return;
    const reqGen = scanGeneration;
    const reqNode = targetNodeId;

    // A pending operation belongs to this work only if its scoped list includes the ID.
    const pendingExternalIds = new Set();
    for (const op of unconfirmedOps) {
      if (op.action_kind !== "external_operation") continue;
      if (op.provider && op.provider !== relay.provider) continue;
      if (op.target_node_id && op.target_node_id !== targetNodeId) continue;
      if (op.operation_id) pendingExternalIds.add(op.operation_id);
    }

    for (const req of requests) {
      if (scanGeneration !== reqGen || effectiveCaptureNodeId() !== reqNode) return;
      try {
        const resp = await api.runtime.sendMessage({
          type: "bridge_rpc",
          action: {
            kind: "external_operation",
            target_node_id: targetNodeId,
            provider: relay.provider,
            operation: {
              op: "list",
              target: req.target,
              ...(req.origin_provider && req.origin_source_target ? {
                origin_provider: req.origin_provider,
                origin_source_target: req.origin_source_target
              } : {}),
              limit: 16
            }
          }
        });
        if (scanGeneration !== reqGen || effectiveCaptureNodeId() !== reqNode) return;
        if (relayRequestStates.get(req.id)?.phase === "importing") continue;
        const ops = resp?.result?.type === "external_operations" && Array.isArray(resp.result.operations)
          ? resp.result.operations : [];
        if (!ops.length) continue;
        // Prefer latest active/unconfirmed operation (non-withdrawn), ordered by operation_id (UUIDv7) then revision.
        const sorted = [...ops].sort((a, b) => {
          const aWithdrawn = a.state === "withdrawn" ? 1 : 0;
          const bWithdrawn = b.state === "withdrawn" ? 1 : 0;
          if (aWithdrawn !== bWithdrawn) return aWithdrawn - bWithdrawn;
          if (a.operation_id !== b.operation_id) return String(b.operation_id).localeCompare(String(a.operation_id));
          return (b.revision ?? 0) - (a.revision ?? 0);
        });
        const latest = sorted[0];
        if (!latest || latest.state === "withdrawn") continue;
        const hydrated = applyExternalReceiptToRelayState(relayRequestStates.get(req.id), latest);
        if (pendingExternalIds.has(latest.operation_id)) {
          hydrated.phase = "unconfirmed";
          hydrated.errorMessage = "上次变更操作结果未确认 (unconfirmed)，请先核对状态。";
        }
        if (relay.import_on_click) hydrated.articleTask = articlePublication(reqNode, relay.provider, req, latest);
        relayRequestStates.set(req.id, hydrated);
      } catch { /* Best-effort rehydration. */ }
    }
    renderTasks();
  }

  function renderRelayCard() {
    const card = el("relay-card");
    if (!card) return;
    const relay = currentDescriptor?.relay ?? null;
    if (!relay) {
      card.hidden = true;
      return;
    }
    card.hidden = false;
    if (el("relay-card-title")) el("relay-card-title").textContent = relay.label;
    if (el("relay-card-provider")) el("relay-card-provider").textContent = relay.provider;

    const pendingSubmitUnconfirmed = unconfirmedOps.find((op) => op.action_kind === "submit_capture");

    const reusableSection = el("relay-reusable-section");
    if (reusableSection) {
      reusableSection.replaceChildren();
      const links = Array.isArray(relay.reusable_links) ? relay.reusable_links : [];
      if (!links.length) {
        reusableSection.hidden = true;
      } else {
        reusableSection.hidden = false;
        const now = Date.now();
        const unexpired = links.filter((l) => !l.expires_at_ms || l.expires_at_ms > now);
        const expired = links.filter((l) => l.expires_at_ms && l.expires_at_ms <= now);
        for (const link of [...unexpired, ...expired]) {
          const isValid = !link.expires_at_ms || link.expires_at_ms > now;
          const box = doc.createElement("div");
          box.className = "relay-item";
          const head = doc.createElement("div");
          head.className = "relay-item-head";
          const title = doc.createElement("strong");
          title.textContent = link.label;
          const badge = doc.createElement("span");
          badge.className = "status-badge";
          badge.dataset.tone = isValid ? "positive" : "neutral";
          badge.textContent = isValid
            ? (link.expires_at_ms ? formatExpiry(link.expires_at_ms) : "直链可用")
            : "已过期";
          head.append(title, badge);

          const meta = doc.createElement("span");
          meta.className = "detail";
          const metaParts = [];
          if (link.size_bytes) metaParts.push(formatBytes(link.size_bytes));
          metaParts.push(desensitizeUrl(link.url));
          meta.textContent = metaParts.filter(Boolean).join(" · ");

          const actions = doc.createElement("div");
          actions.className = "relay-actions";
          const btn = doc.createElement("button");
          btn.type = "button";
          btn.className = isValid ? "primary-btn small-btn" : "small-btn";
          btn.dataset.relayLinkId = link.id;
          if (!isValid) {
            btn.textContent = "直链已过期";
            btn.disabled = true;
          } else if (pendingSubmitUnconfirmed) {
            btn.textContent = "核对未确认提交";
            btn.disabled = relayBusy;
            btn.addEventListener("click", async () => { await importReusableRelayLink(link); });
          } else {
            btn.textContent = "复用未过期直链导入";
            btn.disabled = relayBusy || !effectiveCaptureNodeId();
            btn.addEventListener("click", async () => { await importReusableRelayLink(link); });
          }
          actions.append(btn);
          if (dedupExistingMediaIds.has(link.source_key)) actions.append(importedMark());
          box.append(head, meta, actions);
          reusableSection.append(box);
        }
      }
    }

    const reqSection = el("relay-requests-section");
    if (reqSection) {
      reqSection.replaceChildren();
      const requests = Array.isArray(relay.requests) ? relay.requests : [];
      if (!requests.length) {
        reqSection.hidden = true;
      } else {
        reqSection.hidden = false;
        const PHASE_BADGES = {
          idle: ["未报价", "neutral"],
          importing: ["导入中…", "pending"],
          quoting: ["报价中…", "pending"],
          quoted: ["待确认", "pending"],
          confirmed: ["已确认待派发", "pending"],
          needs_requote: ["需重新报价", "attention"],
          confirming: ["确认中…", "pending"],
          dispatching: ["派发中…", "pending"],
          accepted: ["已受理", "pending"],
          publishing: [relay.import_on_click ? "正在入库" : "入库待核对", "pending"],
          failed: ["失败", "attention"],
          published: ["已入库", "positive"],
          unconfirmed: ["状态未确认", "attention"],
          cancelled: ["已取消", "neutral"],
          error: ["失败", "attention"]
        };
        for (const req of requests) {
          const st = relayRequestStates.get(req.id) ?? emptyRelayState();
          const box = doc.createElement("div");
          box.className = "relay-item";
          const head = doc.createElement("div");
          head.className = "relay-item-head";
          const title = doc.createElement("strong");
          title.textContent = req.label;
          const oneClick = relay.import_on_click === true;
          const [badgeLabel, badgeTone] = oneClick && ["idle", "quoted", "confirmed", "needs_requote"].includes(st.phase)
            ? [st.phase === "idle" ? "可导入" : "可继续导入", "neutral"]
            : PHASE_BADGES[st.phase] ?? [st.phase, "neutral"];
          const badge = doc.createElement("span");
          badge.className = "status-badge";
          badge.dataset.tone = badgeTone;
          badge.textContent = badgeLabel;
          head.append(title, badge);
          box.append(head);

          if (st.quote && ["quoted", "confirming", "confirmed", "dispatching", "accepted", "publishing", "published", "unconfirmed", "failed"].includes(st.phase)) {
            const qBox = doc.createElement("div");
            qBox.className = "relay-quote-box";
            const qParts = [];
            if (st.quote.display_name) qParts.push(`文件: ${st.quote.display_name}`);
            if (st.quote.size_label) qParts.push(`大小: ${st.quote.size_label}`);
            else if (st.quote.size_bytes != null) qParts.push(`大小: ${formatBytes(st.quote.size_bytes)}`);
            if (st.quote.cost) qParts.push(`消耗: ${st.quote.cost}${st.quote.unit ? ` ${st.quote.unit}` : ""}`);
            if (st.quote.rate) qParts.push(`倍率: ${st.quote.rate}`);
            if (!st.publishedFileId && st.quote.expires_at_ms) qParts.push(`有效期: ${formatExpiry(st.quote.expires_at_ms)}`);
            if (!st.publishedFileId && Array.isArray(st.quote.fields)) {
              for (const field of st.quote.fields) {
                if (field?.label === "additional_confirmation" && field.value === "true") {
                  qParts.unshift(oneClick ? "上游已要求重新报价" : "上游要求追加确认，请重新核对费用");
                } else if (field?.label && field?.value) qParts.push(`${field.label}: ${field.value}`);
              }
            }
            qBox.style.whiteSpace = "pre-wrap";
            qBox.style.overflowWrap = "anywhere";
            qBox.textContent = qParts.join("\n") || "报价详情不可用";
            box.append(qBox);
          }

          if (!oneClick && ["quoted", "confirmed"].includes(st.phase) && !hasPaidPreview(st.quote)) {
            const incompleteWarn = doc.createElement("p");
            incompleteWarn.className = "detail warn-text";
            incompleteWarn.textContent = "报价确认详情不完整，无法启用付费确认。";
            box.append(incompleteWarn);
          }
          if (!oneClick && st.phase === "quoted" && st.quoteChangedOnReconcile) {
            const changedNote = doc.createElement("p");
            changedNote.className = "detail warn-text";
            changedNote.textContent = "报价条款已在核对后更新，请重新核对最新费用再确认。";
            box.append(changedNote);
          }

          if (st.errorMessage) {
            const err = doc.createElement("p");
            err.className = "detail warn-text";
            err.textContent = st.errorMessage;
            box.append(err);
          }

          if (!oneClick && st.jobCommandId && !st.publishedFileId) {
            const jobNote = doc.createElement("p");
            jobNote.className = "detail";
            jobNote.textContent = `入库任务 ID: ${st.jobCommandId}`;
            box.append(jobNote);
          }
          if (!oneClick && st.publishedFileId) {
            const pubNote = doc.createElement("p");
            pubNote.className = "detail";
            pubNote.textContent = `已发布文件 Item ID: ${st.publishedFileId}`;
            box.append(pubNote);
          }

          const actions = doc.createElement("div");
          actions.className = "relay-actions";
          if (oneClick && st.targetNodeId && st.targetNodeId !== effectiveCaptureNodeId()) {
            const warning = doc.createElement("span");
            warning.className = "detail warn-text";
            warning.textContent = "目标节点已切换，请返回原节点查看任务。";
            actions.append(warning);
          } else if (oneClick && importableRelayPhases.has(st.phase)) {
            const importBtn = doc.createElement("button");
            importBtn.type = "button";
            importBtn.className = "primary-btn small-btn";
            importBtn.dataset.relayImportReqId = req.id;
            importBtn.textContent = st.phase === "accepted" ? "继续入库" : "中转导入（使用流量）";
            const node = bridgeState.nodes?.find((n) => n.node_id === effectiveCaptureNodeId());
            importBtn.disabled = relayBusy || !bridgeConnected || !node?.online
              || currentDescriptor.workExternalId !== req.work_external_id;
            importBtn.addEventListener("click", async () => { await importRelayRequest(relay, req); });
            actions.append(importBtn);
          } else if (st.phase === "idle" || st.phase === "error" || st.phase === "cancelled") {
            const quoteBtn = doc.createElement("button");
            quoteBtn.type = "button";
            quoteBtn.className = "small-btn";
            quoteBtn.dataset.relayQuoteReqId = req.id;
            quoteBtn.textContent = "获取报价 (Quote)";
            quoteBtn.disabled = relayBusy || !effectiveCaptureNodeId();
            quoteBtn.addEventListener("click", async () => { await quoteRelayRequest(relay, req); });
            actions.append(quoteBtn);
          } else if (st.phase === "needs_requote") {
            const requoteBtn = doc.createElement("button");
            requoteBtn.type = "button";
            requoteBtn.className = "primary-btn small-btn";
            requoteBtn.dataset.relayRequoteReqId = req.id;
            requoteBtn.dataset.operationId = st.operationId ?? "";
            requoteBtn.textContent = "重新报价 (Re-Quote)";
            requoteBtn.disabled = relayBusy || !effectiveCaptureNodeId();
            requoteBtn.addEventListener("click", async () => { await requoteRelayRequest(relay, req); });
            const cancelBtn = doc.createElement("button");
            cancelBtn.type = "button";
            cancelBtn.className = "small-btn";
            cancelBtn.textContent = "取消操作";
            cancelBtn.disabled = relayBusy;
            cancelBtn.addEventListener("click", async () => { await cancelRelayRequest(relay, req); });
            actions.append(requoteBtn, cancelBtn);
          } else if (st.phase === "quoted") {
            const confirmBtn = doc.createElement("button");
            confirmBtn.type = "button";
            confirmBtn.className = "primary-btn small-btn";
            confirmBtn.dataset.relayConfirmReqId = req.id;
            confirmBtn.dataset.operationId = st.operationId ?? "";
            confirmBtn.textContent = "确认并派发 (Confirm & Dispatch)";
            confirmBtn.disabled = relayBusy || !effectiveCaptureNodeId() || !hasPaidPreview(st.quote);
            confirmBtn.addEventListener("click", async () => { await confirmAndDispatchRelayRequest(relay, req); });
            const cancelBtn = doc.createElement("button");
            cancelBtn.type = "button";
            cancelBtn.className = "small-btn";
            cancelBtn.textContent = "取消报价";
            cancelBtn.disabled = relayBusy;
            cancelBtn.addEventListener("click", async () => { await cancelRelayRequest(relay, req); });
            actions.append(confirmBtn, cancelBtn);
          } else if (st.phase === "confirmed") {
            const dispatchBtn = doc.createElement("button");
            dispatchBtn.type = "button";
            dispatchBtn.className = "primary-btn small-btn";
            dispatchBtn.dataset.relayDispatchReqId = req.id;
            dispatchBtn.dataset.operationId = st.operationId ?? "";
            dispatchBtn.dataset.confirmationId = st.confirmationId ?? "";
            dispatchBtn.textContent = "继续派发 (Dispatch)";
            dispatchBtn.disabled = relayBusy || !effectiveCaptureNodeId() || !hasPaidPreview(st.quote);
            dispatchBtn.addEventListener("click", async () => { await dispatchConfirmedRelayRequest(relay, req); });
            const cancelBtn = doc.createElement("button");
            cancelBtn.type = "button";
            cancelBtn.className = "small-btn";
            cancelBtn.textContent = "取消报价";
            cancelBtn.disabled = relayBusy;
            cancelBtn.addEventListener("click", async () => { await cancelRelayRequest(relay, req); });
            actions.append(dispatchBtn, cancelBtn);
          } else if (["unconfirmed", "publishing", "failed"].includes(st.phase)) {
            const recBtn = doc.createElement("button");
            recBtn.type = "button";
            recBtn.className = "primary-btn small-btn";
            recBtn.dataset.relayReconcileReqId = req.id;
            recBtn.dataset.operationId = st.operationId ?? "";
            recBtn.textContent = oneClick ? "刷新进度" : st.jobCommandId ? "核对入库结果" : "核对操作状态";
            recBtn.disabled = relayBusy;
            recBtn.addEventListener("click", async () => {
              if (st.operationId) await reconcileRelayRequest(relay, req);
              else {
                await rehydrateRelayOperations();
                renderRelayCard();
              }
            });
            if (retryablePublication(relay, req, st)) {
              const failed = st.failedPublication;
              const retryBtn = doc.createElement("button");
              retryBtn.type = "button";
              retryBtn.className = "primary-btn small-btn";
              retryBtn.dataset.relayRetryReqId = req.id;
              retryBtn.textContent = "重试入库";
              const node = bridgeState.nodes?.find((n) => n.node_id === effectiveCaptureNodeId());
              retryBtn.disabled = relayBusy || !bridgeConnected || !node?.online
                || currentDescriptor.workExternalId !== req.work_external_id;
              retryBtn.addEventListener("click", async () => { await importRelayRequest(relay, req, failed); });
              recBtn.className = "small-btn";
              actions.append(retryBtn);
            }
            actions.append(recBtn);
          } else if (st.phase === "accepted") {
            const inspectBtn = doc.createElement("button");
            inspectBtn.type = "button";
            inspectBtn.className = "small-btn";
            inspectBtn.dataset.relayInspectReqId = req.id;
            inspectBtn.dataset.operationId = st.operationId ?? "";
            inspectBtn.textContent = "刷新状态 (Inspect)";
            inspectBtn.disabled = relayBusy || !effectiveCaptureNodeId();
            inspectBtn.addEventListener("click", async () => { await inspectRelayRequest(relay, req); });
            actions.append(inspectBtn);

            if (st.readyDigest && st.quote?.display_name && !st.errorMessage && !st.jobCommandId) {
              const publishBtn = doc.createElement("button");
              publishBtn.type = "button";
              publishBtn.className = "primary-btn small-btn";
              publishBtn.dataset.relayPublishReqId = req.id;
              publishBtn.dataset.operationId = st.operationId ?? "";
              publishBtn.textContent = "入库 (Publish)";
              publishBtn.disabled = relayBusy || !effectiveCaptureNodeId();
              publishBtn.addEventListener("click", async () => { await publishRelayRequest(relay, req); });
              actions.append(publishBtn);
            }

            const tasksBtn = doc.createElement("button");
            tasksBtn.type = "button";
            tasksBtn.className = "small-btn";
            tasksBtn.textContent = "查看任务";
            tasksBtn.addEventListener("click", () => { setActiveTab("tasks"); });
            actions.append(tasksBtn);
          } else if (st.phase === "published") {
            const tasksBtn = doc.createElement("button");
            tasksBtn.type = "button";
            tasksBtn.className = "small-btn";
            tasksBtn.textContent = "查看任务";
            tasksBtn.addEventListener("click", () => { setActiveTab("tasks"); });
            actions.append(tasksBtn);
          }
          if (dedupExistingMediaIds.has(req.selected_key)
              || (st.publishedFileId && st.targetNodeId === effectiveCaptureNodeId())) actions.append(importedMark());
          if (actions.children.length) box.append(actions);
          reqSection.append(box);
        }
      }
    }
  }

  function formatVideoOverlayText(item) {
    if (item.durationMs) return `▶ ${formatDuration(item.durationMs)}`;
    if (isHlsItem(item)) return "▶ HLS";
    return "▶";
  }

  // Crop in source pixels. The same bounded bitmap scales with the card,
  // independent of its current width, without exposing adjacent sprite cells.
  function createImage(item, src, sprite, className) {
    const image = doc.createElement("img");
    const output = sprite ? doc.createElement("canvas") : image;
    output.className = className;
    const unavailable = () => {
      const label = doc.createElement("span");
      label.textContent = "无预览";
      output.replaceWith(label);
    };
    image.addEventListener("error", unavailable);
    if (sprite) {
      output.setAttribute?.("role", "img");
      output.setAttribute?.("aria-label", item.displayName);
      image.addEventListener("load", () => {
        if (!output.isConnected) return;
        const { x, y, width, height } = sprite;
        if (x >= image.naturalWidth || y >= image.naturalHeight) return unavailable();
        const scale = Math.min(1, 512 / Math.max(width, height));
        output.width = Math.max(1, Math.round(width * scale));
        output.height = Math.max(1, Math.round(height * scale));
        const context = output.getContext("2d");
        if (!context) return unavailable();
        context.drawImage(image, x, y, width, height, 0, 0, output.width, output.height);
      });
    } else {
      image.alt = item.displayName;
      image.loading = "lazy";
    }
    image.src = sprite?.url ?? src;
    return output;
  }

  function importedMark() {
    const mark = doc.createElement("span");
    mark.className = "imported-check";
    mark.setAttribute("role", "img");
    mark.setAttribute("aria-label", "已导入");
    mark.title = "已导入";
    return mark;
  }

  function renderMediaThumbnail(container, item) {
    container.replaceChildren();
    const sprite = sanitizeThumbnailSprite(item.thumbnailSprite);
    const imgSrc = item.kind === "image"
      ? (item.thumbnailUrl || item.previewUrl || item.posterUrl || null)
      : (item.posterUrl || item.thumbnailUrl || null);

    if (sprite || imgSrc) {
      container.append(createImage(item, imgSrc, sprite, sprite ? "media-sprite-frame" : ""));
    } else {
      const label = doc.createElement("span");
      label.textContent = isHlsItem(item)
        ? "HLS"
        : item.kind === "video" ? "VID"
          : item.kind === "audio" ? "AUD"
            : item.kind === "image" ? "IMG" : "FILE";
      container.append(label);
    }

    if (item.kind === "video" && (sprite || imgSrc)) {
      const overlay = doc.createElement("span");
      overlay.className = "video-overlay-badge";
      overlay.textContent = formatVideoOverlayText(item);
      container.append(overlay);
    }
    if (isItemInCatalog(item)) container.append(importedMark());
  }

  function populateListBadges(badgesEl, item) {
    badgesEl.replaceChildren();
    const pushBadge = (txt, cls = "mini-tag") => {
      if (!txt) return;
      const span = doc.createElement("span");
      span.className = cls;
      span.textContent = txt;
      badgesEl.append(span);
    };
    if (item.width && item.height) pushBadge(`${item.width}×${item.height}`);
    if (item.durationMs) pushBadge(formatDuration(item.durationMs));
    if (item.bitrateBps) pushBadge(formatBitrate(item.bitrateBps));
    if (item.mimeType) pushBadge(item.mimeType.split("/")[1] ?? item.mimeType);
    const estBytes = computeEstimatedSizeBytes(item);
    if (item.sizeBytes) pushBadge(formatBytes(item.sizeBytes));
    else if (estBytes) pushBadge(`~${formatBytes(estBytes)}`);
    pushBadge(SOURCE_KIND_LABELS[item.sourceKind] ?? item.sourceKind);
    if (item.deepSearch) pushBadge("深度搜索");
    if (isItemInCatalog(item)) {
      pushBadge("✓ 已在库", "mini-tag mini-tag-dedup");
    } else if (isItemRegisteredOnly(item)) {
      pushBadge("已登记", "mini-tag");
    }
  }

  function populateGridBadges(badgesEl, item) {
    badgesEl.replaceChildren();
    const pushBadge = (txt, cls = "mini-tag") => {
      if (!txt) return;
      const span = doc.createElement("span");
      span.className = cls;
      span.textContent = txt;
      badgesEl.append(span);
    };
    if (item.width && item.height) pushBadge(`${item.width}×${item.height}`);
    else if (item.durationMs) pushBadge(formatDuration(item.durationMs));
    const estBytes = computeEstimatedSizeBytes(item);
    if (item.sizeBytes) pushBadge(formatBytes(item.sizeBytes));
    else if (estBytes) pushBadge(`~${formatBytes(estBytes)}`);
    if (isItemInCatalog(item)) {
      pushBadge("✓ 已在库", "mini-tag mini-tag-dedup");
    } else if (isItemRegisteredOnly(item)) {
      pushBadge("已登记", "mini-tag");
    }
  }

  function populateDetailFacts(dl, item) {
    dl.replaceChildren();
    const addFact = (k, v) => {
      if (!v) return;
      const dt = doc.createElement("dt");
      dt.textContent = k;
      const dd = doc.createElement("dd");
      dd.textContent = v;
      dl.append(dt, dd);
    };
    const estBytes = computeEstimatedSizeBytes(item);
    addFact("MIME", item.mimeType || "未知");
    addFact("分辨率", item.width && item.height ? `${item.width} × ${item.height}` : null);
    addFact("时长", formatDuration(item.durationMs));
    addFact("码率", formatBitrate(item.bitrateBps));
    addFact("大小", item.sizeBytes ? formatBytes(item.sizeBytes) : (estBytes ? `约 ${formatBytes(estBytes)}` : null));
    addFact("分片数", item.segmentCount ? `${item.segmentCount} 片` : null);
    addFact("来源", SOURCE_KIND_LABELS[item.sourceKind] ?? item.sourceKind);
  }

  function createQualityPillsRow(item) {
    if (!Array.isArray(item.qualities) || !item.qualities.length) return null;
    const pillsRow = doc.createElement("div");
    pillsRow.className = "quality-pills";
    const activeQualityId = item.selected_quality_id ?? item.selectedQualityId
      ?? selectDefaultQuality(item.qualities)?.id ?? null;
    for (const variant of item.qualities) {
      const pill = doc.createElement("button");
      pill.type = "button";
      const isSelected = variant.id === activeQualityId;
      pill.className = isSelected ? "quality-pill is-active" : "quality-pill";
      pill.textContent = variant.label;
      pill.dataset.qualityId = variant.id;
      pill.dataset.itemId = item.id;
      pill.setAttribute?.("aria-pressed", isSelected ? "true" : "false");
      pill.addEventListener("click", (event) => {
        event?.stopPropagation?.();
        applyQualitySelection(item, variant.id);
        item.manualQualityId = variant.id;
        reconcileSelection(item);
        const probe = hlsProbeStates.get(item.id)?.playlist;
        if (probe?.totalDurationSec && variant.bitrate_bps && !variant.size_bytes) {
          item.estimatedSizeBytes = Math.round((probe.totalDurationSec * variant.bitrate_bps) / 8);
        }
        renderCaptureList();
      });
      pillsRow.append(pill);
    }
    return pillsRow;
  }

  function renderMediaDetailContent(detail, item, { includeQualityPills = false, onMetadataUpdated = null } = {}) {
    if (includeQualityPills) {
      const pillsRow = createQualityPillsRow(item);
      if (pillsRow) detail.append(pillsRow);
    }

    const dl = doc.createElement("dl");
    dl.className = "detail-grid";
    populateDetailFacts(dl, item);
    detail.append(dl);

    if (isHlsItem(item)) {
      const probeState = hlsProbeStates.get(item.id);
      const hlsBox = doc.createElement("div");
      hlsBox.className = "hls-probe-box";
      const hlsHead = doc.createElement("div");
      hlsHead.className = "hls-probe-head";
      const hlsTitle = doc.createElement("strong");
      hlsTitle.textContent = "HLS 探针";
      const probeBtn = doc.createElement("button");
      probeBtn.type = "button";
      probeBtn.className = "small-btn";
      probeBtn.dataset.hlsProbeItemId = item.id;
      probeBtn.textContent = probeState?.status === "loading" ? "探测中…" : "探测 HLS";
      probeBtn.disabled = probeState?.status === "loading";
      probeBtn.addEventListener("click", () => { void probeHlsItem(item); });
      hlsHead.append(hlsTitle, probeBtn);
      hlsBox.append(hlsHead);

      const hlsStatus = doc.createElement("span");
      hlsStatus.className = "detail";
      if (probeState?.status === "loading") {
        hlsStatus.textContent = "正在探测 HLS 清单…";
      } else if (probeState?.status === "error") {
        hlsStatus.textContent = probeState.error === "permission_required"
          ? "需要授予该站点访问权限后方可探测 HLS 清单。"
          : `HLS 探测失败 (${probeState.error})`;
      } else if (probeState?.status === "ready" && probeState.playlist) {
        const p = probeState.playlist;
        const infoParts = [];
        if (p.variants?.length) {
          const labels = p.variants.slice(0, 4).map((v) => v.label).filter(Boolean);
          infoParts.push(
            probeState.readOnly && labels.length
              ? `只读探测 ${p.variants.length} 个变体 (${labels.join("/")})`
              : `${p.variants.length} 个清晰度变体`
          );
        }
        if (item.width && item.height) infoParts.push(`${item.width}×${item.height}`);
        if (p.bandwidthBps || item.bitrateBps) infoParts.push(formatBitrate(item.bitrateBps || p.bandwidthBps));
        if (p.durationMs || item.durationMs) infoParts.push(`时长 ${formatDuration(item.durationMs || p.durationMs)}`);
        if (p.segmentCount || item.segmentCount) infoParts.push(`${item.segmentCount || p.segmentCount} 分片`);
        const estBytes = computeEstimatedSizeBytes(item) ?? p.estimatedSizeBytes;
        if (estBytes) infoParts.push(`预估 ${formatBytes(estBytes)}`);
        hlsStatus.textContent = infoParts.join(" · ") || "HLS 清单已解析";
      } else {
        hlsStatus.textContent = "点击探测解析清晰度变体、时长与预估大小。";
      }
      hlsBox.append(hlsStatus);
      detail.append(hlsBox);
    }

    const safeUrl = desensitizeUrl(item.url);
    const urlRow = doc.createElement("div");
    urlRow.className = "url-row";
    const code = doc.createElement("span");
    code.className = "url-code";
    code.textContent = safeUrl;
    const copyBtn = doc.createElement("button");
    copyBtn.type = "button";
    copyBtn.className = "small-btn";
    copyBtn.textContent = "复制脱敏 URL";
    copyBtn.addEventListener("click", async () => {
      try {
        await clipboard?.writeText?.(safeUrl);
        copyBtn.textContent = "已复制";
      } catch {
        copyBtn.textContent = "复制失败";
      }
    });
    urlRow.append(code, copyBtn);
    detail.append(urlRow);

    const sprite = sanitizeThumbnailSprite(item.thumbnailSprite);
    const posterSrc = [item.posterUrl, item.thumbnailUrl].find((url) => url && url !== sprite?.url);
    const imagePreviewSrc = item.previewUrl || item.thumbnailUrl || item.posterUrl || null;
    if (item.kind === "image" && (imagePreviewSrc || sprite)) {
      const useSprite = sprite && (!item.previewUrl || item.previewUrl === sprite.url);
      detail.append(createImage(item, imagePreviewSrc, useSprite ? sprite : null, "inline-preview"));
    } else if (item.kind === "video" && item.previewUrl && !isHlsItem(item)) {
      const video = doc.createElement("video");
      video.className = "inline-preview";
      video.src = item.previewUrl;
      if (posterSrc) video.poster = posterSrc;
      video.controls = true;
      video.muted = true;
      video.preload = "metadata";
      video.addEventListener("loadedmetadata", () => {
        let changed = false;
        if (!item.width && Number.isFinite(video.videoWidth) && video.videoWidth > 0) {
          item.width = Math.round(video.videoWidth);
          changed = true;
        }
        if (!item.height && Number.isFinite(video.videoHeight) && video.videoHeight > 0) {
          item.height = Math.round(video.videoHeight);
          changed = true;
        }
        if (!item.durationMs && Number.isFinite(video.duration) && video.duration > 0) {
          item.durationMs = Math.round(video.duration * 1000);
          changed = true;
        }
        if (changed) {
          populateDetailFacts(dl, item);
          onMetadataUpdated?.();
        }
      });
      detail.append(video);
    } else if (item.kind === "video" && isHlsItem(item)) {
      if (sprite || posterSrc) {
        detail.append(createImage(item, posterSrc, sprite, "inline-preview"));
      }
    } else if (item.kind === "audio" && item.previewUrl) {
      const audio = doc.createElement("audio");
      audio.className = "inline-preview";
      audio.src = item.previewUrl;
      audio.controls = true;
      audio.preload = "metadata";
      detail.append(audio);
    }
  }

  function applySelectionClick(itemIndex, event = {}, { explicitChecked = null, rerender = true } = {}) {
    const item = currentItems[itemIndex];
    if (!item) return;
    const selectableSet = new Set(selectableItems().map((entry) => entry.id));
    if (!selectableSet.has(item.id)) return;
    const targetSelected = typeof explicitChecked === "boolean"
      ? explicitChecked
      : !selectedIds.has(item.id);
    const useRange = Boolean(
      event?.shiftKey
      && Number.isInteger(lastAnchorIndex)
      && lastAnchorIndex >= 0
      && lastAnchorIndex < currentItems.length
    );
    if (useRange) {
      const start = Math.min(lastAnchorIndex, itemIndex);
      const end = Math.max(lastAnchorIndex, itemIndex);
      for (let i = start; i <= end; i++) {
        const cur = currentItems[i];
        if (!cur || !selectableSet.has(cur.id)) continue;
        manuallyToggledIds.add(cur.id);
        autoDeselectedIds.delete(cur.id);
        if (targetSelected) selectedIds.add(cur.id);
        else selectedIds.delete(cur.id);
      }
    } else {
      manuallyToggledIds.add(item.id);
      autoDeselectedIds.delete(item.id);
      if (targetSelected) selectedIds.add(item.id);
      else selectedIds.delete(item.id);
      lastAnchorIndex = itemIndex;
    }
    if (rerender) renderCaptureList();
    else renderFooter();
  }

  function autoProbeVisibleHlsItems(limit = 6) {
    const candidates = currentItems
      .filter((item) => isHlsItem(item) && !hlsProbeStates.has(item.id))
      .slice(0, limit);
    for (const item of candidates) {
      void probeHlsItem(item);
    }
  }

  function renderCaptureList() {
    const list = el("capture-items-list");
    const empty = el("capture-empty");
    if (!list) return;
    list.replaceChildren();

    syncViewToggleButtons();

    const routeBadge = el("ui-route-badge");
    if (routeBadge) {
      const label = currentDescriptor?.routeModeLabel ?? "通用嗅探";
      routeBadge.textContent = label;
      routeBadge.className = currentDescriptor?.viewKind && currentDescriptor.viewKind !== "generic"
        ? "pill pill-site" : "pill pill-neutral";
    }

    const hintEl = el("capture-refresh-hint");
    if (hintEl) {
      if (currentDescriptor?.refreshHint) {
        hintEl.hidden = false;
        hintEl.textContent = currentDescriptor.refreshHint;
      } else {
        hintEl.hidden = true;
        hintEl.textContent = "";
      }
    }

    const meta = currentDescriptor?.pageMetadata ?? {};
    const workId = currentDescriptor?.workExternalId || currentDescriptor?.work_external_id || null;
    const workInCatalog = dedupExistingWorkIds.has(workId);
    const workRegisteredOnly = Boolean(workId && !workInCatalog && dedupRegisteredWorkIds.has(workId));
    if (el("capture-meta-title")) {
      el("capture-meta-title").textContent = meta.title || currentTab?.title || "当前页面";
      el("capture-meta-title").title = el("capture-meta-title").textContent;
    }
    const workBadge = el("capture-work-dedup-badge");
    if (workBadge) {
      workBadge.hidden = !workInCatalog && !workRegisteredOnly;
      workBadge.textContent = workInCatalog ? "✓ 已在库" : (workRegisteredOnly ? "已登记" : "");
    }
    if (el("capture-meta-sub")) {
      const parts = [];
      if (meta.author) parts.push(meta.author);
      if (meta.published_at) parts.push(meta.published_at.slice(0, 10));
      if (meta.tags?.length) parts.push(`${meta.tags.length} 标签`);
      if (workInCatalog) parts.push("✓ 已在库");
      else if (workRegisteredOnly) parts.push("已登记");
      el("capture-meta-sub").textContent = parts.join(" · ") || (currentTab?.url ? desensitizeUrl(currentTab.url) : "");
      el("capture-meta-sub").title = el("capture-meta-sub").textContent;
    }

    const deepBtn = el("ui-deep-search");
    if (deepBtn) {
      deepBtn.disabled = deepSearching || !currentTab?.id || !/^https?:/.test(currentTab?.url ?? "");
      deepBtn.textContent = deepSearching ? "搜索中…" : "深度搜索";
    }

    renderRelayCard();

    list.className = currentViewMode === "grid" ? "media-list is-grid" : "media-list";

    if (!currentItems.length) {
      if (empty) empty.hidden = false;
    } else if (currentViewMode === "grid") {
      if (empty) empty.hidden = true;
      currentItems.forEach((item, index) => {
        const isInspected = gridDetailItemId === item.id;

        const tile = doc.createElement("li");
        tile.dataset.itemId = item.id;
        tile.dataset.itemIndex = String(index);

        const thumb = doc.createElement("div");
        thumb.className = "grid-thumb";
        renderMediaThumbnail(thumb, item);

        const checkBadge = doc.createElement("button");
        checkBadge.type = "button";
        checkBadge.className = "grid-check-badge";
        checkBadge.setAttribute?.("aria-label", `选择 ${item.displayName}`);
        const updateSelection = () => {
          const selected = selectedIds.has(item.id);
          tile.className = `media-tile${selected ? " is-selected" : ""}${isInspected ? " is-inspected" : ""}`;
          checkBadge.setAttribute?.("aria-pressed", String(selected));
          checkBadge.textContent = selected ? "✓" : "";
        };
        updateSelection();
        thumb.append(checkBadge);

        const infoBtn = doc.createElement("button");
        infoBtn.type = "button";
        infoBtn.className = "grid-info-btn";
        infoBtn.dataset.itemId = item.id;
        infoBtn.textContent = isInspected ? "收起" : "详情";
        infoBtn.setAttribute?.("aria-label", `${infoBtn.textContent} ${item.displayName}`);
        infoBtn.setAttribute?.("aria-expanded", isInspected ? "true" : "false");
        const focusTile = (control) => list.querySelector?.(`[data-item-index="${index}"] .${control}`)?.focus();
        infoBtn.addEventListener("click", (event) => {
          event?.stopPropagation?.();
          const willInspect = gridDetailItemId !== item.id;
          gridDetailItemId = willInspect ? item.id : null;
          renderCaptureList();
          if (willInspect) {
            const detail = el("capture-grid-detail");
            detail?.querySelector?.("button")?.focus();
            detail?.scrollIntoView?.({ block: "nearest" });
          } else focusTile("grid-info-btn");
          if (willInspect && isHlsItem(item) && !hlsProbeStates.has(item.id)) {
            void probeHlsItem(item);
          }
        });
        thumb.append(infoBtn);

        const metaBox = doc.createElement("div");
        metaBox.className = "grid-tile-meta";
        const name = doc.createElement("span");
        name.className = "grid-tile-name";
        name.textContent = item.displayName;
        name.title = item.displayName;
        const badges = doc.createElement("div");
        badges.className = "grid-tile-badges";
        populateGridBadges(badges, item);
        metaBox.append(name, badges);

        tile.addEventListener("click", (event) => {
          // Preserve loaded thumbnails and the focused control for a single toggle.
          applySelectionClick(index, event, { rerender: Boolean(event.shiftKey) });
          if (!event.shiftKey) updateSelection();
          else if (event.target === checkBadge) focusTile("grid-check-badge");
        });

        tile.append(thumb, metaBox);
        list.append(tile);

        if (!isInspected) return;
        const gridDetail = doc.createElement("li");
        gridDetail.id = "capture-grid-detail";
        gridDetail.className = "grid-detail-panel";
        gridDetail.setAttribute?.("aria-label", "媒体详情预览");
        const head = doc.createElement("div");
        head.className = "grid-detail-head";
        const title = doc.createElement("strong");
        title.className = "grid-detail-title";
        title.textContent = item.displayName;
        title.title = item.displayName;
        const closeBtn = doc.createElement("button");
        closeBtn.type = "button";
        closeBtn.className = "small-btn";
        closeBtn.textContent = "关闭";
        closeBtn.addEventListener("click", () => {
          gridDetailItemId = null;
          renderCaptureList();
          focusTile("grid-info-btn");
        });
        head.append(title, closeBtn);
        gridDetail.append(head);
        renderMediaDetailContent(gridDetail, item, {
          includeQualityPills: true,
          onMetadataUpdated: () => populateGridBadges(badges, item)
        });
        list.append(gridDetail);
      });
    } else {
      if (empty) empty.hidden = true;
      currentItems.forEach((item, index) => {
        const isSelected = selectedIds.has(item.id);
        const li = doc.createElement("li");
        li.className = isSelected ? "media-card is-selected" : "media-card";
        li.dataset.itemId = item.id;
        li.dataset.itemIndex = String(index);
        const row = doc.createElement("div");
        row.className = "media-card-row";

        const checkbox = doc.createElement("input");
        checkbox.type = "checkbox";
        checkbox.setAttribute?.("aria-label", `选择 ${item.displayName}`);
        checkbox.checked = isSelected;
        checkbox.dataset.itemId = item.id;
        checkbox.dataset.itemIndex = String(index);
        checkbox.addEventListener("click", (event) => {
          lastCheckboxClickModifiers = {
            itemId: item.id,
            shiftKey: Boolean(event?.shiftKey),
            metaKey: Boolean(event?.metaKey),
            ctrlKey: Boolean(event?.ctrlKey)
          };
        });
        checkbox.addEventListener("change", (event) => {
          const mods = lastCheckboxClickModifiers?.itemId === item.id ? lastCheckboxClickModifiers : null;
          lastCheckboxClickModifiers = null;
          const shiftKey = Boolean(event?.shiftKey || mods?.shiftKey);
          if (shiftKey && Number.isInteger(lastAnchorIndex)) {
            applySelectionClick(index, { shiftKey: true }, { explicitChecked: Boolean(checkbox.checked), rerender: true });
          } else {
            applySelectionClick(index, { shiftKey: false }, { explicitChecked: Boolean(checkbox.checked), rerender: false });
            li.className = selectedIds.has(item.id) ? "media-card is-selected" : "media-card";
          }
        });

        const thumb = doc.createElement("div");
        thumb.className = "media-thumb";
        renderMediaThumbnail(thumb, item);

        const info = doc.createElement("div");
        info.className = "media-info";
        const name = doc.createElement("span");
        name.className = "media-name";
        name.textContent = item.displayName;
        name.title = item.displayName;
        const badges = doc.createElement("div");
        badges.className = "media-badges";
        populateListBadges(badges, item);
        info.append(name, badges);

        const pillsRow = createQualityPillsRow(item);
        if (pillsRow) info.append(pillsRow);

        const isExpanded = expandedIds.has(item.id);
        const expandBtn = doc.createElement("button");
        expandBtn.type = "button";
        expandBtn.className = "expand-btn";
        expandBtn.textContent = isExpanded ? "▾" : "▸";
        expandBtn.setAttribute?.("aria-label", `${isExpanded ? "收起" : "展开"} ${item.displayName}`);
        expandBtn.setAttribute?.("aria-expanded", isExpanded ? "true" : "false");
        const toggleExpand = () => {
          const willExpand = !expandedIds.has(item.id);
          if (willExpand) expandedIds.add(item.id);
          else expandedIds.delete(item.id);
          renderCaptureList();
          const card = list.children[index];
          card.querySelector?.(".expand-btn")?.focus();
          if (willExpand) card.scrollIntoView?.({ block: "nearest" });
          if (willExpand && isHlsItem(item) && !hlsProbeStates.has(item.id)) {
            void probeHlsItem(item);
          }
        };
        info.addEventListener("click", (event) => {
          if (event?.shiftKey || event?.metaKey || event?.ctrlKey) {
            event.preventDefault?.();
            applySelectionClick(index, event, { rerender: true });
            return;
          }
          toggleExpand();
        });
        expandBtn.addEventListener("click", toggleExpand);

        row.append(checkbox, thumb, info, expandBtn);
        li.append(row);

        // Inline expandable details & lightweight preview
        const detail = doc.createElement("div");
        detail.className = "media-detail";
        detail.hidden = !isExpanded;
        if (isExpanded) {
          renderMediaDetailContent(detail, item, {
            includeQualityPills: false,
            onMetadataUpdated: () => {
              populateListBadges(badges, item);
              if (item.kind === "video") renderMediaThumbnail(thumb, item);
            }
          });
        }
        li.append(detail);
        list.append(li);
      });
    }
    renderFooter();
  }

  function selectableItems() {
    return [...currentItems];
  }

  function wholeGalleryLabel(chosen) {
    const id = currentDescriptor?.fullGalleryItemId;
    if (!id || !chosen.some((item) => item.id === id)) return null;
    const pages = currentDescriptor.totalPageCount;
    return pages ? `整本（${pages} 页）` : "整本";
  }

  function renderFooter() {
    const selectable = selectableItems();
    const chosen = selectable.filter((item) => selectedIds.has(item.id));
    const chosenCount = chosen.length;
    const whole = wholeGalleryLabel(chosen);
    const totalCount = currentItems.length;
    const inCatalogCount = currentItems.filter((item) => isItemInCatalog(item)).length;
    const directKind = currentDescriptor?.relay && totalCount
      ? (currentItems.every((item) => item.kind === "image") ? "图片" : "媒体") : "";
    const directHeading = el("capture-direct-heading");
    if (directHeading) {
      directHeading.hidden = !directKind;
      directHeading.textContent = directKind ? `直接导入${directKind} · 中转项目请在上方单独操作` : "";
    }
    const summaryEl = el("capture-selection-summary");
    if (summaryEl) {
      const inCatalog = inCatalogCount ? ` · ${inCatalogCount} 项已在库` : "";
      if (totalCount === 0) {
        summaryEl.textContent = "";
      } else if (whole) {
        const listed = selectable.filter((item) => !item.deepSearch && item.id !== currentDescriptor.fullGalleryItemId).length;
        summaryEl.textContent = `已选${whole}${listed ? ` · 列出 ${listed} 页` : ""}${inCatalog}`;
      } else if (currentDescriptor?.fullGalleryItemId && !chosen.some((item) => item.deepSearch)) {
        const pages = currentDescriptor.totalPageCount;
        summaryEl.textContent = `已选 ${chosenCount} 页${pages ? ` · 全书 ${pages} 页` : ""}${inCatalog}`;
      } else {
        summaryEl.textContent = `已选 ${chosenCount} / 总计 ${totalCount}${inCatalog}`;
      }
    }
    const toggleBtn = el("ui-toggle-all");
    if (toggleBtn) {
      toggleBtn.textContent = chosenCount > 0 && chosenCount === selectable.length ? "清空" : "全选";
      toggleBtn.disabled = !selectable.length;
    }
    const invertBtn = el("ui-invert-selection");
    if (invertBtn) {
      invertBtn.disabled = !selectable.length;
    }
    const unarchivedBtn = el("ui-select-unarchived");
    if (unarchivedBtn) {
      unarchivedBtn.hidden = inCatalogCount === 0;
      unarchivedBtn.disabled = !selectable.length;
    }
    const importBtn = el("ui-import-selected");
    if (importBtn) {
      const hasUnconfirmedCapture = unconfirmedOps.some((op) => op.action_kind === "submit_capture");
      importBtn.textContent = hasUnconfirmedCapture
        ? "核对未确认提交"
        : whole ? `导入${whole}` : `导入选中${directKind} (${chosenCount})`;
      importBtn.disabled = submitting
        || (!hasUnconfirmedCapture && (chosenCount === 0 || !effectiveCaptureNodeId()));
    }
  }

  function renderTasks() {
    const relays = [...relayImports];
    for (const { articleTask: task } of relayRequestStates.values()) {
      if (!task || task.target_node_id !== effectiveCaptureNodeId()) continue;
      if (!relays.some((r) => r.target_node_id === task.target_node_id && r.provider === task.provider
          && r.operation_id === task.operation_id)) relays.push(task);
    }
    importTasks.update({ connected: bridgeConnected, state: bridgeState, captures: captureBatches, relays });
  }

  function applyBridgePush(connected, nextState, nextUnconfirmed) {
    const previousTarget = effectiveCaptureNodeId();
    bridgeConnected = Boolean(connected);
    if (nextState?.host_connected || !bridgeConnected) nodeQueryFailed = false;
    if (nextState) bridgeState = nextState;
    if (Array.isArray(nextUnconfirmed)) unconfirmedOps = nextUnconfirmed;
    renderNodeSelectors();
    renderNodesPanel();
    renderTasks();
    renderAuthorBar();
    renderRelayCard();
    renderFooter();
    if (previousTarget !== effectiveCaptureNodeId() && currentDescriptor) {
      void Promise.all([queryCatalogDedup(), rehydrateRelayOperations()]).then(renderCaptureList);
      renderCaptureList();
    }
  }

  async function refreshBridgeState() {
    try {
      const snap = await api.runtime.sendMessage({ type: "bridge_snapshot" });
      bridgeConnected = Boolean(snap?.connected);
      let bridgeConnecting = Boolean(snap?.connecting);
      if (snap?.state) bridgeState = snap.state;
      if (Array.isArray(snap?.unconfirmed)) unconfirmedOps = snap.unconfirmed;
      if (Array.isArray(snap?.capture_batches)) captureBatches = snap.capture_batches;
      if (Array.isArray(snap?.relay_imports)) relayImports = snap.relay_imports;
      if (snap?.prefs) {
        uiPrefs = {
          minImageDimension: DEFAULT_MIN_IMAGE_DIMENSION,
          autoCollapseOnSubmit: false,
          viewModeBySite: {},
          ...snap.prefs
        };
        if (el("pref-min-image")) el("pref-min-image").value = String(uiPrefs.minImageDimension);
        if (el("pref-auto-collapse")) el("pref-auto-collapse").checked = Boolean(uiPrefs.autoCollapseOnSubmit);
      }
      if (!bridgeConnected && !bridgeConnecting) {
        const rec = await api.runtime.sendMessage({ type: "bridge_reconnect" }).catch(() => null);
        if (rec?.connected) bridgeConnected = true;
        if (rec?.connecting) bridgeConnecting = true;
      }
      if (bridgeConnected || bridgeConnecting) {
        const rpc = await api.runtime.sendMessage({
          type: "bridge_rpc",
          action: { kind: "get_bridge_state" }
        }).catch(() => null);
        if (rpc?.result?.type === "bridge_state" && rpc.result.state) {
          bridgeState = rpc.result.state;
          bridgeConnected = true;
          nodeQueryFailed = false;
        } else if (rpc?.result?.type === "error" || !rpc) {
          // Native credential sync can be live while the host state RPC fails.
          nodeQueryFailed = true;
        }
      }
    } catch {
      bridgeConnected = false;
    }
    renderNodeSelectors();
    renderNodesPanel();
    renderTasks();
    renderAuthorBar();
    renderFooter();
  }

  async function queryAuthorSubscription() {
    if (!authorDescriptor) return;
    const targetNodeId = effectiveSubscriptionNodeId() || null;
    authorEligibility = evaluateClientSubscriptionEligibility(
      bridgeState.nodes ?? [],
      targetNodeId,
      authorDescriptor.provider,
      null
    );
    authorSubscription = null;
    const creatorId = subscriptionCreatorId(authorDescriptor);
    if (bridgeConnected && creatorId) {
      try {
        const resp = await api.runtime.sendMessage({
          type: "bridge_rpc",
          action: {
            kind: "query_subscription",
            target_node_id: targetNodeId,
            provider: authorDescriptor.provider,
            canonical_creator_id: creatorId
          }
        });
        if (!authorDescriptor || subscriptionCreatorId(authorDescriptor) !== creatorId
            || (effectiveSubscriptionNodeId() || null) !== targetNodeId) return;
        if (resp?.result?.type === "subscription_status") {
          authorEligibility = resp.result.eligibility ?? authorEligibility;
          authorSubscription = resp.result.subscription ?? null;
          if (authorSubscription?.include_tags?.length) {
            const merged = new Set([...authorSubscription.include_tags, ...(authorDescriptor.prefill_tags ?? [])]);
            authorTags = [...merged];
            authorTagMode = authorSubscription.include_tag_mode ?? authorTagMode;
          }
        }
      } catch { /* Keep local eligibility evaluation. */ }
    }
    renderAuthorBar();
  }

  async function queryCatalogDedup() {
    const run = ++dedupGeneration;
    dedupExistingMediaIds = new Set();
    dedupMediaByWork = null;
    dedupExistingWorkIds = new Set();
    dedupRegisteredMediaIds = new Set();
    dedupRegisteredWorkIds = new Set();
    const targetNodeId = effectiveCaptureNodeId();
    if (!bridgeConnected || !targetNodeId || !currentDescriptor) return;
    const reqGen = scanGeneration;
    const reqNode = targetNodeId;
    const provider = currentDescriptor.provider === "browser"
      ? "trove.browser"
      : currentDescriptor.provider.startsWith("trove.") ? currentDescriptor.provider : `trove.${currentDescriptor.provider}`;
    const workId = currentDescriptor.workExternalId || currentDescriptor.work_external_id || null;
    const workIds = workId ? [workId] : [];
    const mediaIdSet = new Set();
    for (const item of currentItems) {
      const candidate = item.mediaExternalId || item.media_external_id || item.sourceKey;
      if (candidate) mediaIdSet.add(candidate);
      if (mediaIdSet.size >= 128) break;
    }
    const mediaIds = [...mediaIdSet];
    const hasCatalog = currentTab?.url && matchSiteAdapter(currentTab.url)?.importStatus;
    if (!hasCatalog && !workIds.length && !mediaIds.length) return;
    try {
      const rpc = (action) => api.runtime.sendMessage({ type: "bridge_rpc", action });
      const evidence = hasCatalog
        ? await lookupDescriptor(rpc, targetNodeId, currentDescriptor, currentItems, currentTab.url)
        : null;
      const registration = hasCatalog ? null : (await rpc({
        kind: "check_catalog_dedup", target_node_id: targetNodeId, provider,
        work_external_ids: workIds, media_external_ids: mediaIds
      }))?.result;
      if (run !== dedupGeneration || scanGeneration !== reqGen || effectiveCaptureNodeId() !== reqNode) return;
      if (evidence || (registration?.type === "catalog_dedup" && registration.dedup)) {
        dedupExistingWorkIds = new Set(evidence ? (evidence.imported ? [workId] : []) : registration.dedup.existing_work_ids);
        dedupExistingMediaIds = evidence?.media ?? new Set(registration.dedup.existing_media_ids);
        dedupRegisteredWorkIds = new Set(registration?.dedup?.registered_work_ids);
        dedupRegisteredMediaIds = new Set(registration?.dedup?.registered_media_ids);
        dedupMediaByWork = evidence?.byWork ?? null;
        for (const item of currentItems) reconcileSelection(item);
      }
    } catch { /* Dedup is advisory display. */ }
  }

  function invalidateScanState() {
    scanGeneration += 1;
    scanInFlight = false;
    rescanAfterObservation = false;
    obsRescansForRoute = 0;
    lastObsRescanRoute = null;
    deepSearching = false;
    scannedContext = null;
    currentDescriptor = null;
    currentItems = [];
    currentViewMode = "list";
    lastAnchorIndex = null;
    gridDetailItemId = null;
    lastCheckboxClickModifiers = null;
    selectedIds = new Set();
    manuallyToggledIds = new Set();
    autoDeselectedIds = new Set();
    expandedIds = new Set();
    dedupExistingMediaIds = new Set();
    dedupMediaByWork = null;
    dedupExistingWorkIds = new Set();
    dedupRegisteredMediaIds = new Set();
    dedupRegisteredWorkIds = new Set();
    hlsProbeStates = new Map();
    relayRequestStates = new Map();
    authorDescriptor = null;
    authorSubscription = null;
    authorEligibility = null;
    authorBarExpanded = true;
    renderAuthorBar();
    renderCaptureList();
  }

  async function runDeepSearch() {
    if (deepSearching || !currentTab?.id || !/^https?:/.test(currentTab?.url ?? "")) return;
    const feedback = el("capture-feedback");
    const reqGen = scanGeneration;
    const reqTabId = currentTab.id;
    const reqUrl = currentTab.url;
    const reqDocId = scannedContext?.documentId ?? null;
    deepSearching = true;
    renderCaptureList();
    try {
      const [result] = await api.scripting.executeScript({
        target: { tabId: reqTabId, frameIds: [0] },
        func: collectDeepSearchSources
      });
      // Discard results if active scan, tab, URL, or document changed while executeScript was in flight.
      if (scanGeneration !== reqGen || currentTab?.id !== reqTabId || currentTab?.url !== reqUrl) {
        return;
      }
      if (reqDocId && typeof result?.documentId === "string" && result.documentId !== reqDocId) {
        return;
      }
      const collected = result?.result;
      if (!collected || !Array.isArray(collected.sources)) {
        if (feedback) feedback.textContent = "深度搜索未能读取页面源码（可能缺少站点权限）。";
        return;
      }
      if (typeof collected.pageUrl === "string" && collected.pageUrl && collected.pageUrl !== reqUrl) {
        return;
      }
      const existingUrls = currentItems.flatMap((item) => [
        item.url,
        ...(Array.isArray(item.qualities) ? item.qualities.map((q) => q.url) : [])
      ]);
      const found = extractDeepSearchCandidates(
        collected.sources,
        collected.pageUrl || reqUrl,
        existingUrls
      );
      if (!found.length) {
        if (feedback) feedback.textContent = "深度搜索未发现更多媒体。";
        return;
      }
      if (!currentDescriptor) {
        currentDescriptor = {
          provider: "browser",
          viewKind: "generic",
          routeModeLabel: "通用嗅探",
          refreshHint: null,
          pageMetadata: {},
          observedSnapshot: null,
          workExternalId: null,
          items: []
        };
      }
      const existingIds = new Set(currentItems.map((item) => item.id));
      currentItems = deduplicateMediaItems(
        [...currentItems, ...found],
        { minImageDimension: uiPrefs.minImageDimension }
      );
      currentDescriptor.items = currentItems;
      for (const item of selectableItems()) {
        if (!existingIds.has(item.id)) selectedIds.add(item.id);
      }
      await queryCatalogDedup();
      if (scanGeneration !== reqGen) return;
      if (feedback) feedback.textContent = `深度搜索新增 ${found.length} 项候选媒体。`;
    } catch {
      if (scanGeneration === reqGen && feedback) {
        feedback.textContent = "深度搜索失败（可能缺少页面访问权限）。";
      }
    } finally {
      deepSearching = false;
      if (scanGeneration === reqGen) {
        renderCaptureList();
        autoProbeVisibleHlsItems(6);
      }
    }
  }

  function enrichGenericMediaWithActiveVideos(items, activeVideos) {
    if (!Array.isArray(activeVideos) || !activeVideos.length) return items;
    const videoItems = items.filter((item) => item.kind === "video");
    if (!videoItems.length) return items;
    const isExactSinglePair = videoItems.length === 1 && activeVideos.length === 1;

    return items.map((item) => {
      if (item.kind !== "video") return item;
      let matched = null;
      if (item.posterUrl) {
        const posterMatches = activeVideos.filter((v) => v?.posterUrl && v.posterUrl === item.posterUrl);
        if (posterMatches.length === 1) matched = posterMatches[0];
      }
      if (!matched && item.url) {
        const urlMatches = activeVideos.filter((v) => v?.srcUrl && v.srcUrl === item.url);
        if (urlMatches.length === 1) matched = urlMatches[0];
      }
      if (!matched && isExactSinglePair) {
        matched = activeVideos[0];
      }
      if (!matched) return item;

      const copy = { ...item };
      if (!copy.posterUrl && !copy.thumbnailUrl && !copy.thumbnailSprite && matched.posterUrl) {
        copy.posterUrl = matched.posterUrl;
      }
      if (!copy.width && !copy.height && matched.width && matched.height) {
        copy.width = matched.width;
        copy.height = matched.height;
      }
      // Never pre-populate HLS durationMs from an arbitrary playing <video>;
      // HLS playlist probing provides the stream's authoritative duration.
      if (!isHlsItem(copy) && !copy.durationMs && matched.durationMs) {
        copy.durationMs = matched.durationMs;
      }
      return copy;
    });
  }

  function needsObservationUpgrade() {
    if (!currentTab?.url || !/^https?:/.test(currentTab.url)) return false;
    if (authorDescriptor?.needs_refresh_for_id && !authorDescriptor.canonical_creator_id) return true;
    return Boolean(currentDescriptor?.refreshHint) || currentItems.length === 0;
  }

  function triggerObservationRescan() {
    if (!currentTab?.id || submitting || deepSearching || !needsObservationUpgrade()) return;
    const routeKey = `${currentTab.id}|${currentTab.url ?? ""}`;
    if (lastObsRescanRoute !== routeKey) {
      lastObsRescanRoute = routeKey;
      obsRescansForRoute = 0;
    }
    if (obsRescansForRoute >= 3) return;
    obsRescansForRoute += 1;
    void scanCurrentPage({ upgrade: true });
  }

  async function scanCurrentPage({ verifyCreatorId = null, upgrade = false } = {}) {
    const generation = ++scanGeneration;
    scanInFlight = true;
    rescanAfterObservation = false;
    try {
      const [tab] = await api.tabs.query({ active: true, currentWindow: true });
      if (generation !== scanGeneration) return;
      currentTab = tab ?? null;
      if (Number.isSafeInteger(tab?.windowId)) currentWindowId = tab.windowId;
      if (!tab?.id || !tab.url || !/^https?:/.test(tab.url)) {
        scannedContext = null;
        currentDescriptor = null;
        currentItems = [];
        currentViewMode = "list";
        lastAnchorIndex = null;
        gridDetailItemId = null;
        selectedIds = new Set();
        authorDescriptor = null;
        authorBarExpanded = true;
        renderAuthorBar();
        renderCaptureList();
        return;
      }

      let domSnapshot = null;
      let documentId = null;
      try {
        const [result] = await api.scripting.executeScript({
          target: { tabId: tab.id, frameIds: [0] },
          func: extractGenericPageSnapshot
        });
        domSnapshot = result?.result ?? null;
        documentId = typeof result?.documentId === "string" ? result.documentId : null;
      } catch { /* Tab may lack host permission yet; fall back to webRequest + observations. */ }
      if (generation !== scanGeneration) return;

      const adapter = matchSiteAdapter(tab.url);
      const directQueriedSnapshots = [];
      if (adapter?.passiveObserver) {
        const queryResp = await api.runtime.sendMessage({
          type: "query_tab_observations",
          tabId: tab.id,
          url: tab.url,
          documentId
        }).catch(() => null);
        if (generation !== scanGeneration) return;
        // Fallback for unit-test harnesses where `tabs.sendMessage` is mocked directly without background handler.
        if (!queryResp?.ok && typeof api?.tabs?.sendMessage === "function") {
          const directReply = await api.tabs.sendMessage(
            tab.id,
            { type: "query_passive_observation", url: tab.url },
            { frameId: 0 }
          ).catch(() => null);
          if (generation !== scanGeneration) return;
          if (directReply?.ok === true
              && directReply.messageType === adapter.passiveObserver.messageType
              && Array.isArray(directReply.observations)) {
            for (const rawPayload of directReply.observations.slice(0, 32)) {
              const normalized = typeof adapter.passiveObserver.normalizeObservation === "function"
                ? adapter.passiveObserver.normalizeObservation(rawPayload, tab.url)
                : rawPayload;
              const sanitized = normalized ? sanitizePassiveObservation(normalized) : null;
              if (sanitized?.snapshot) directQueriedSnapshots.push(sanitized.snapshot);
            }
          }
        }
      }

      const sniffState = await api.runtime.sendMessage({
        type: "tab_sniff_state",
        tabId: tab.id,
        url: tab.url,
        documentId,
        minImageDimension: uiPrefs.minImageDimension
      }).catch(() => ({ media: [], observations: [] }));
      if (generation !== scanGeneration) return;

      const observedSnapshots = [
        ...(sniffState?.observations ?? []).map((entry) => entry.snapshot),
        ...directQueriedSnapshots
      ];

      let descriptor = null;
      if (adapter?.extractCapture) {
        descriptor = await adapter.extractCapture({
          tabId: tab.id,
          url: pageUrl(tab.url),
          domSnapshot,
          observedSnapshots,
          sniffedMedia: sniffState?.media ?? []
        });
      }
      if (generation !== scanGeneration) return;
      if (!descriptor) {
        const merged = enrichGenericMediaWithActiveVideos(
          deduplicateMediaItems(
            [...(domSnapshot?.items ?? []), ...(sniffState?.media ?? [])],
            { minImageDimension: uiPrefs.minImageDimension }
          ),
          domSnapshot?.activeVideos
        );
        descriptor = {
          provider: "browser",
          viewKind: "generic",
          routeModeLabel: "通用嗅探",
          refreshHint: null,
          pageMetadata: domSnapshot?.page_metadata ?? {},
          observedSnapshot: null,
          workExternalId: null,
          items: merged
        };
      }

      // Site-specific observations are authoritative. Fill missing fields only
      // from this document, without replacing provider identity or media keys.
      if (adapter && !(adapter.refreshWorkOnSubmit && descriptor.viewKind === "work_detail")
          && domSnapshot?.page_metadata && (!domSnapshot.url || domSnapshot.url === tab.url)) {
        const pageMetadata = { ...domSnapshot.page_metadata };
        for (const [key, value] of Object.entries(descriptor.pageMetadata ?? {})) {
          if (value && (!Array.isArray(value) || value.length)) pageMetadata[key] = value;
        }
        descriptor = { ...descriptor, pageMetadata, page_metadata: pageMetadata };
      }

      const observedAuthor = descriptor?.observedSnapshot?.author
        ?? observedSnapshots.find((snap) => snap?.author
          && (!descriptor?.workExternalId || snap.work_id === descriptor.workExternalId))?.author
        ?? null;
      const resolvedAuthor = resolveAuthorForUrl(tab.url, { observedAuthor, domSnapshot, descriptor });
      const scannedAuthor = isSubscribableAuthor(resolvedAuthor)
        ? resolvedAuthor
        : (isSubscribableAuthor(descriptor?.author) ? descriptor.author : null);
      // Rechecking a stable profile must not reset the user's selection or tag draft.
      // A changed page or author instead replaces the UI and stops the old action.
      if (verifyCreatorId && scannedAuthor && subscriptionCreatorId(scannedAuthor) === verifyCreatorId
          && scannedContext?.tabId === tab.id && scannedContext.url === tab.url
          && scannedContext.documentId === documentId) {
        return !rescanAfterObservation;
      }
      const sameWork = upgrade && scannedContext?.tabId === tab.id && scannedContext.url === tab.url
        && scannedContext.documentId === documentId && currentDescriptor?.provider === descriptor.provider
        && currentDescriptor.workExternalId === descriptor.workExternalId;
      const previous = new Map(sameWork ? currentItems.map((item) => [item.id, item]) : []);
      const edits = sameWork && manuallyToggledIds.size > 0;
      const checked = selectedIds;
      authorDescriptor = scannedAuthor;
      authorTags = [...(authorDescriptor?.prefill_tags ?? [])];
      authorTagMode = authorDescriptor?.default_tag_mode ?? "all";
      const shouldCollapseAuthor = Boolean(
        authorDescriptor?.compactByDefault === true
        || (authorDescriptor?.compactByDefault !== false && descriptor?.viewKind === "work_detail")
      );
      authorBarExpanded = !shouldCollapseAuthor;

      scannedContext = {
        tabId: tab.id,
        windowId: tab.windowId ?? currentWindowId,
        url: tab.url,
        documentId
      };
      currentDescriptor = descriptor;
      currentItems = (descriptor.items ?? []).map((item) => {
        const copy = { ...item };
        if (Array.isArray(copy.qualities) && copy.qualities.length) {
          const quality = previous.get(item.id)?.manualQualityId;
          if (quality && copy.qualities.some((q) => q.id === quality)) copy.manualQualityId = quality;
          applyQualitySelection(copy, copy.manualQualityId ?? copy.selected_quality_id ?? copy.selectedQualityId ?? null);
        }
        return copy;
      });
      currentViewMode = resolveDefaultViewMode();
      // Default all selectable items checked; initial dedup resolution below will
      // automatically deselect items confirmed published in catalog unless manually toggled.
      if (sameWork) {
        for (const item of previous.values()) {
          if (item.deepSearch && !currentItems.some((candidate) => candidate.id === item.id)) currentItems.push(item);
        }
      }
      const ids = selectableItems().map((item) => item.id);
      // Never expand a hand-picked subset as late observations add attachments.
      manuallyToggledIds = new Set(edits ? ids.filter((id) => manuallyToggledIds.has(id) || !previous.has(id)) : []);
      autoDeselectedIds = new Set(edits ? ids.filter((id) => autoDeselectedIds.has(id)) : []);
      selectedIds = new Set(edits ? ids.filter((id) => checked.has(id)) : ids);
      expandedIds = new Set();
      lastAnchorIndex = null;
      gridDetailItemId = null;
      lastCheckboxClickModifiers = null;
      hlsProbeStates = new Map();
      relayRequestStates = new Map();

      void api.runtime.sendMessage({
        type: "tab_badge_update",
        tabId: tab.id,
        count: currentItems.length,
        tone: descriptor.viewKind !== "generic" ? "site" : "media"
      }).catch(() => {});

      await Promise.all([
        queryAuthorSubscription(),
        queryCatalogDedup(),
        rehydrateRelayOperations()
      ]);
      if (generation !== scanGeneration) return;
      renderCaptureList();
      autoProbeVisibleHlsItems(6);
      return sameWork;
    } catch {
      if (generation === scanGeneration) renderCaptureList();
    } finally {
      if (generation === scanGeneration) {
        scanInFlight = false;
        if (rescanAfterObservation) {
          rescanAfterObservation = false;
          triggerObservationRescan();
        }
      }
    }
  }

  // Event bindings
  for (const key of ["capture", "tasks", "library", "nodes"]) {
    el(`tab-btn-${key}`)?.addEventListener("click", () => { setActiveTab(key); });
  }

  // Synchronous Chrome SidePanel pin inside click gesture (no preceding await!).
  el("ui-pin-sidepanel")?.addEventListener("click", () => {
    if (typeof api?.sidePanel?.open !== "function" || !Number.isSafeInteger(currentWindowId)) return;
    const openingPanel = api.sidePanel.open({ windowId: currentWindowId });
    void Promise.resolve(openingPanel).then(() => {
      if (!isSidePanelContext() && typeof win?.close === "function") {
        win.close();
      }
    }).catch(() => {});
  });

  el("ui-capture-node")?.addEventListener("change", async () => {
    const nodeId = el("ui-capture-node").value;
    if (!nodeId) return;
    bridgeState = {
      ...bridgeState,
      preferences: { ...(bridgeState.preferences ?? {}), capture_target_node_id: nodeId }
    };
    relayRequestStates = new Map();
    await api.runtime.sendMessage({
      type: "bridge_rpc",
      action: { kind: "set_target_preferences", capture_target_node_id: nodeId }
    }).catch(() => {});
    await Promise.all([queryCatalogDedup(), rehydrateRelayOperations()]);
    renderCaptureList();
  });

  const handleSubNodeChange = async (nodeId) => {
    if (!nodeId) return;
    bridgeState = {
      ...bridgeState,
      preferences: { ...(bridgeState.preferences ?? {}), subscription_target_node_id: nodeId }
    };
    await api.runtime.sendMessage({
      type: "bridge_rpc",
      action: { kind: "set_target_preferences", subscription_target_node_id: nodeId }
    }).catch(() => {});
    renderNodeSelectors();
    await queryAuthorSubscription();
  };
  el("ui-sub-node-pref")?.addEventListener("change", () => { void handleSubNodeChange(el("ui-sub-node-pref").value); });
  el("author-sub-node")?.addEventListener("change", () => { void handleSubNodeChange(el("author-sub-node").value); });
  el("author-sub-account")?.addEventListener("change", () => {
    authorEligibility = null;
    renderAuthorBar();
  });

  const addAuthorTag = () => {
    const input = el("author-sub-tag-input");
    const raw = (input?.value ?? "").trim();
    if (!raw || authorTags.includes(raw) || authorTags.length >= 64) return;
    authorTags = [...authorTags, raw];
    input.value = "";
    renderAuthorBar();
  };
  el("author-sub-tag-add")?.addEventListener("click", addAuthorTag);
  el("author-sub-tag-input")?.addEventListener("keydown", (event) => {
    if (event.key === "Enter") { event.preventDefault(); addAuthorTag(); }
  });
  el("author-sub-tag-mode")?.addEventListener("change", () => {
    authorTagMode = el("author-sub-tag-mode").value === "any" ? "any" : "all";
  });

  el("author-sub-submit")?.addEventListener("click", async () => {
    if (!authorDescriptor || submitting) return;
    const creatorId = subscriptionCreatorId(authorDescriptor);
    if (!creatorId) return;
    const targetNodeId = el("author-sub-node")?.value || effectiveSubscriptionNodeId();
    const accountId = el("author-sub-account")?.value || authorEligibility?.resolved_account_id || null;
    const initialWindow = el("author-sub-window")?.value || "current_month";
    const feedback = el("author-sub-feedback");
    submitting = true;
    renderAuthorBar();
    try {
      // A complete gallery stops automatic media rescans. Later observations may
      // still contradict its author, even after the automatic scan budget is spent.
      if (currentDescriptor?.viewKind === "gallery" && matchSiteAdapter(currentTab.url)?.passiveObserver) {
        const verified = await scanCurrentPage({ verifyCreatorId: creatorId });
        if (!verified || !authorDescriptor || subscriptionCreatorId(authorDescriptor) !== creatorId) {
          if (feedback) feedback.textContent = "作者信息有变化，请核对当前主页后再提交。";
          return;
        }
      }
      const isUpdate = authorSubscription && authorSubscription.status !== "not_subscribed" && authorSubscription.subscription_id;
      const action = isUpdate
        ? {
          kind: "update_subscription",
          target_node_id: targetNodeId,
          provider: authorDescriptor.provider,
          subscription_id: authorSubscription.subscription_id,
          expected_revision: authorSubscription.revision ?? "1",
          include_tags: authorTags,
          include_tag_mode: authorTagMode
        }
        : {
          kind: "create_subscription",
          target_node_id: targetNodeId,
          provider: authorDescriptor.provider,
          canonical_creator_id: creatorId,
          display_name: authorDescriptor.display_name,
          account_id: accountId,
          initial_window: initialWindow,
          include_tags: authorTags,
          include_tag_mode: authorTagMode
        };
      const resp = await api.runtime.sendMessage({ type: "bridge_rpc", action });
      if (resp?.result?.type === "subscription_updated") {
        authorSubscription = resp.result.subscription;
        if (feedback) feedback.textContent = isUpdate ? "订阅已更新。" : "已添加到远端订阅。";
      } else if (resp?.result?.type === "unconfirmed") {
        unconfirmedOps = [...unconfirmedOps, resp.result];
        if (feedback) feedback.textContent = "订阅提交超时，状态未确认 (unconfirmed)，请先刷新核对后再操作。";
      } else {
        const reason = resp?.result?.block_reason;
        if (feedback) {
          feedback.textContent = (reason && SUB_BLOCK_LABELS[reason])
            || (resp?.result?.code === "failed"
              ? "未能确认远端订阅。请点击“刷新扫描”核对订阅状态，再决定是否重试。"
              : `操作失败 (${resp?.result?.code ?? "unavailable"})`);
        }
      }
    } finally {
      submitting = false;
      renderAuthorBar();
    }
  });

  el("author-sub-toggle")?.addEventListener("click", () => {
    authorBarExpanded = !authorBarExpanded;
    renderAuthorBar();
  });

  el("ui-view-list")?.addEventListener("click", async () => { await setViewMode("list"); });
  el("ui-view-grid")?.addEventListener("click", async () => { await setViewMode("grid"); });

  el("ui-deep-search")?.addEventListener("click", async () => { await runDeepSearch(); });

  el("ui-rescan-page")?.addEventListener("click", () => {
    obsRescansForRoute = 0;
    lastObsRescanRoute = null;
    void scanCurrentPage();
  });

  el("ui-toggle-all")?.addEventListener("click", () => {
    const selectable = selectableItems();
    const allChecked = selectable.every((item) => selectedIds.has(item.id));
    for (const item of selectable) {
      manuallyToggledIds.add(item.id);
      autoDeselectedIds.delete(item.id);
    }
    selectedIds = allChecked ? new Set() : new Set(selectable.map((item) => item.id));
    lastAnchorIndex = null;
    renderCaptureList();
  });

  el("ui-invert-selection")?.addEventListener("click", () => {
    const selectable = selectableItems();
    const next = new Set();
    for (const item of selectable) {
      manuallyToggledIds.add(item.id);
      autoDeselectedIds.delete(item.id);
      if (!selectedIds.has(item.id)) next.add(item.id);
    }
    selectedIds = next;
    lastAnchorIndex = null;
    renderCaptureList();
  });

  el("ui-select-unarchived")?.addEventListener("click", () => {
    const selectable = selectableItems();
    const next = new Set();
    for (const item of selectable) {
      manuallyToggledIds.add(item.id);
      autoDeselectedIds.delete(item.id);
      if (!isItemInCatalog(item)) next.add(item.id);
    }
    selectedIds = next;
    lastAnchorIndex = null;
    renderCaptureList();
  });

  el("ui-import-selected")?.addEventListener("click", async () => {
    if (submitting) return;
    const click = { at: Date.now(), start: performance.now() };
    const feedback = el("capture-feedback");
    // If a prior capture write timed out unconfirmed, reconcile state first instead
    // of silently minting a brand-new capture_id!
    const pendingUnconfirmed = unconfirmedOps.find((op) => op.action_kind === "submit_capture");
    if (pendingUnconfirmed) {
      submitting = true;
      renderFooter();
      try {
        const rec = await api.runtime.sendMessage({
          type: "bridge_reconcile_unconfirmed",
          requestId: pendingUnconfirmed.request_id
        });
        if (rec?.ok) {
          applyBridgePush(true, rec.state, rec.unconfirmed);
          if (feedback) feedback.textContent = "已同步节点任务状态，请在任务页核对后决定是否重新导入。";
          setActiveTab("tasks");
        } else if (feedback) {
          feedback.textContent = "仍无法连接桥接节点，原提交状态仍未确认 (unconfirmed)。";
        }
      } finally {
        submitting = false;
        renderFooter();
      }
      return;
    }

    if (!currentDescriptor || !currentTab?.url || !scannedContext) return;
    const adapter = matchSiteAdapter(currentTab.url);
    const refreshWork = adapter?.refreshWorkOnSubmit && currentDescriptor.viewKind === "work_detail";
    if (refreshWork || (currentDescriptor.refreshHint && adapter?.passiveObserver
        && !currentItems.some((item) => item.deepSearch))) {
      const requested = currentItems.filter((item) => selectedIds.has(item.id));
      const hadSnapshot = Boolean(currentDescriptor.observedSnapshot);
      const node = effectiveCaptureNodeId();
      submitting = true;
      renderFooter();
      const stable = await scanCurrentPage({ upgrade: true });
      submitting = false;
      renderFooter();
      const lostChoice = requested.some((old) =>
        (hadSnapshot || old.deepSearch) && !currentItems.some((item) =>
          item.id === old.id && (!old.manualQualityId || item.manualQualityId === old.manualQualityId)));
      if (!stable || !selectedIds.size || lostChoice || node !== effectiveCaptureNodeId()) {
        if (feedback) feedback.textContent = "页面或附件已变化，请核对后重新选择。";
        return;
      }
    }
    const allSelectable = selectableItems();
    const chosen = allSelectable.filter((item) => selectedIds.has(item.id));
    click.selection = Math.round(performance.now() - click.start);
    const targetNodeId = effectiveCaptureNodeId();
    if (!chosen.length || !targetNodeId) return;
    const whole = wholeGalleryLabel(chosen);
    submitting = true;
    renderFooter();
    try {
      // Re-verify live active tab & document identity immediately before submission
      // so a SidePanel never submits stale items after switching tabs or navigating.
      const [liveTab] = await api.tabs.query({ active: true, currentWindow: true });
      if (!liveTab || liveTab.id !== scannedContext.tabId || liveTab.url !== scannedContext.url) {
        if (feedback) feedback.textContent = "页面已切换或导航，已中止旧提交并重新扫描…";
        submitting = false;
        invalidateScanState();
        await scanCurrentPage();
        return;
      }
      if (scannedContext.documentId && typeof api?.scripting?.executeScript === "function") {
        const [docCheck] = await api.scripting.executeScript({
          target: { tabId: liveTab.id, frameIds: [0] },
          func: () => location.href
        }).catch(() => [null]);
        if (!docCheck || docCheck.documentId !== scannedContext.documentId || docCheck.result !== scannedContext.url) {
          if (feedback) feedback.textContent = "页面文档已刷新，已中止旧提交并重新扫描…";
          submitting = false;
          invalidateScanState();
          await scanCurrentPage();
          return;
        }
      }

      const snapshot = {
        url: liveTab.url,
        title: currentDescriptor.pageMetadata?.title || liveTab.title || "Captured page",
        user_agent: userAgent(),
        source_key: currentDescriptor.workExternalId ?? null,
        page_metadata: currentDescriptor.pageMetadata
      };
      const buildHeadersFor = async (snap, items) => {
        const mediaPayload = items.map((item) => ({
          url: item.url,
          display_name: item.displayName,
          source_key: item.sourceKey ?? null
        }));
        let headers = {
          page: [{ name: "user-agent", value: snap.user_agent }],
          media: items.map(() => [{ name: "user-agent", value: snap.user_agent }])
        };
        try {
          if (api?.permissions?.contains && api?.cookies?.getAllCookieStores) {
            headers = await captureHeaders(api, snap, mediaPayload, liveTab.id, false);
          }
        } catch { /* Fallback to UA-only headers. */ }
        return { mediaPayload, headers };
      };

      // Some adapters build their own envelope from an earlier snapshot.
      // Retain their explicit values and include verified document fields.
      const withPageMetadata = (capture) => {
        if (!snapshot.page_metadata || !Object.keys(snapshot.page_metadata).length) return capture;
        return { ...capture, page_metadata: { ...snapshot.page_metadata, ...capture.page_metadata } };
      };
      const submissions = [];
      if (currentDescriptor.observedSnapshot) {
        // Keep generic Deep Search items strictly out of structured `observed_snapshot`
        // (`work_snapshot_v1`) captures and `selected_asset_ids`.
        const snapshotChosen = chosen.filter((item) => !item.deepSearch);
        const deepChosen = chosen.filter((item) => Boolean(item.deepSearch));
        if (snapshotChosen.length) {
          const { mediaPayload, headers } = await buildHeadersFor(snapshot, snapshotChosen);
          const selectedAssetIds = snapshotChosen.map((item) => item.sourceKey || item.id);
          const capture = typeof currentDescriptor.buildCapture === "function"
            ? await currentDescriptor.buildCapture(snapshotChosen, {
              headers,
              selectedAssetIds,
              snapshot,
              mediaPayload,
              observedSnapshot: currentDescriptor.observedSnapshot
            })
            : prepareCapture(snapshot, mediaPayload, headers.media, uuidv7(), Date.now(), headers.page, {
              provider: currentDescriptor.provider,
              page_metadata: currentDescriptor.pageMetadata,
              selected_asset_ids: selectedAssetIds,
              observed_snapshot: currentDescriptor.observedSnapshot
            });
          submissions.push({ capture: withPageMetadata(capture), chosen: snapshotChosen });
        }
        if (deepChosen.length) {
          const allDeep = selectableItems().filter((item) => Boolean(item.deepSearch));
          const deepOrdinals = allDeep.length > 1
            ? deepChosen.map((item) => `#ordinal=${allDeep.indexOf(item) + 1}`)
            : [];
          const deepSnapshot = {
            url: liveTab.url,
            title: currentDescriptor.pageMetadata?.title || liveTab.title || "Captured page",
            user_agent: userAgent(),
            source_key: null,
            page_metadata: currentDescriptor.pageMetadata
          };
          const { mediaPayload, headers } = await buildHeadersFor(deepSnapshot, deepChosen);
          const deepCapture = prepareCapture(
            deepSnapshot,
            mediaPayload,
            headers.media,
            uuidv7(),
            Date.now(),
            headers.page,
            {
              provider: "browser",
              page_metadata: currentDescriptor.pageMetadata,
              selected_asset_ids: deepOrdinals
            }
          );
          submissions.push({ capture: deepCapture, chosen: deepChosen });
        }
      } else {
        const { mediaPayload, headers } = await buildHeadersFor(snapshot, chosen);
        const selectable = selectableItems();
        const isPartial = chosen.length < selectable.length;
        const allHaveSourceKey = chosen.every((item) => Boolean(item.sourceKey) && !item.deepSearch);
        const effectiveProvider = currentDescriptor.provider || "browser";
        const selectedAssetIds = effectiveProvider === "browser"
          ? (selectable.length > 1 ? chosen.map((item) => `#ordinal=${selectable.indexOf(item) + 1}`) : [])
          : (isPartial && allHaveSourceKey ? chosen.map((item) => item.sourceKey || item.id) : []);
        const capture = typeof currentDescriptor.buildCapture === "function"
          ? await currentDescriptor.buildCapture(chosen, {
            headers,
            selectedAssetIds,
            snapshot,
            mediaPayload,
            observedSnapshot: null
          })
          : prepareCapture(snapshot, mediaPayload, headers.media, uuidv7(), Date.now(), headers.page, {
            provider: currentDescriptor.provider,
            page_metadata: currentDescriptor.pageMetadata,
            selected_asset_ids: selectedAssetIds
          });
        submissions.push({ capture: withPageMetadata(capture), chosen });
      }

      const node = (bridgeState.nodes ?? []).find((n) => n.node_id === targetNodeId);
      const batch = captureBatch(submissions, allSelectable, click);
      let submittedCount = 0;
      let lastErrorCode = null;
      let hitUnconfirmed = false;
      for (const [index, entry] of submissions.entries()) {
        const resp = await api.runtime.sendMessage({
          type: "bridge_rpc", batch, index,
          action: {
            kind: "submit_capture",
            target_node_id: targetNodeId,
            route_mode: currentDescriptor.route_mode ?? node?.default_route_mode ?? null,
            capture: entry.capture
          }
        });
        if (resp?.result?.type === "capture_submitted") {
          submittedCount += entry.chosen.length;
        } else if (resp?.result?.type === "unconfirmed") {
          hitUnconfirmed = true;
          unconfirmedOps = [
            ...unconfirmedOps.filter((op) => op.request_id !== resp.result.request_id),
            {
              request_id: resp.result.request_id,
              action_kind: "submit_capture",
              capture_key: resp.result.capture_key,
              target_node_id: targetNodeId
            }
          ];
          if (feedback) {
            feedback.textContent = "状态未确认 (unconfirmed)，请点击核对任务状态。";
          }
          break;
        } else {
          lastErrorCode = resp?.result?.code ?? "unconfirmed";
          break;
        }
      }
      if (!hitUnconfirmed && submittedCount > 0 && !lastErrorCode) {
        const scope = whole ?? ` ${submittedCount} 项`;
        if (feedback) feedback.textContent = `已提交${scope}到 ${node?.label ?? targetNodeId}。`;
        await refreshBridgeState();
        if (uiPrefs.autoCollapseOnSubmit && !isSidePanelContext() && typeof win?.close === "function") {
          win.close();
        }
      } else if (!hitUnconfirmed && lastErrorCode && feedback) {
        feedback.textContent = `批次未全部准入 (${lastErrorCode})，请在任务页核对各项。`;
        await refreshBridgeState();
        setActiveTab("tasks");
      }
    } catch (error) {
      if (feedback) feedback.textContent = "未取得完整回执，请在任务页核对各项。";
    } finally {
      submitting = false;
      renderFooter();
    }
  });

  el("mini-job-bar")?.addEventListener("click", () => { setActiveTab("tasks"); });

  const metricControls = [
    [el("capture-metrics-enable"), { kind: "set_capture_metrics", enabled: true }],
    [el("capture-metrics-drain"), { kind: "drain_capture_metrics" }],
    [el("capture-metrics-disable"), { kind: "set_capture_metrics", enabled: false }]
  ];
  for (const [button, action] of metricControls) {
    button?.addEventListener("click", async () => {
      const status = el("capture-metrics-status");
      for (const [control] of metricControls) control.disabled = true;
      try {
        const { result } = await api.runtime.sendMessage({ type: "bridge_rpc", action });
        if (action.kind === "set_capture_metrics" && result.type === "capture_metrics_consent"
            && result.enabled === action.enabled) {
          status.textContent = result.enabled ? "已开启本次连接的记录。" : "已停用并清空记录。";
          return;
        }
        const labels = { prepared: "准备", confirmed: "已确认", incomplete: "未完成",
          unknown: "未确认", reconciled: "已核对", acknowledged: "已知悉" };
        if (action.kind !== "drain_capture_metrics" || result.type !== "capture_metrics"
            || !Array.isArray(result.events) || !result.events.every((event) => Object.hasOwn(labels, event))
            || !Number.isSafeInteger(result.dropped) || result.dropped < 0) throw new Error();
        const counts = Object.entries(labels).map(([event, label]) =>
          `${label} ${result.events.filter((value) => value === event).length}`);
        status.textContent = [...counts, `丢弃 ${result.dropped}`].join(" · ");
      } catch {
        status.textContent = "未能确认操作结果，请检查本地桥接连接。";
      } finally {
        for (const [control] of metricControls) control.disabled = false;
      }
    });
  }

  el("pref-min-image")?.addEventListener("change", async () => {
    const val = Number(el("pref-min-image").value);
    if (!Number.isSafeInteger(val) || val < 0 || val > 4096) return;
    uiPrefs = await api.runtime.sendMessage({
      type: "ui_prefs_set",
      prefs: { minImageDimension: val }
    }).catch(() => ({ ...uiPrefs, minImageDimension: val }));
    await scanCurrentPage();
  });

  el("pref-auto-collapse")?.addEventListener("change", async () => {
    const checked = Boolean(el("pref-auto-collapse").checked);
    uiPrefs = await api.runtime.sendMessage({
      type: "ui_prefs_set",
      prefs: { autoCollapseOnSubmit: checked }
    }).catch(() => ({ ...uiPrefs, autoCollapseOnSubmit: checked }));
  });

  // Live Service Worker bridge_state push & SidePanel tab/navigation binding.
  const onRuntimePush = (message) => {
    if (message?.type === "bridge_state_push") {
      if (Array.isArray(message.capture_batches)) captureBatches = message.capture_batches;
      if (Array.isArray(message.relay_imports)) relayImports = message.relay_imports;
      applyBridgePush(message.connected, message.state, message.unconfirmed);
      return;
    }
    if (message?.type === "tab_observations_updated"
        && message.tabId === currentTab?.id && !deepSearching) {
      if (scanInFlight) {
        rescanAfterObservation = true;
      } else {
        triggerObservationRescan();
      }
    }
  };
  const onTabActivated = (activeInfo) => {
    if (Number.isSafeInteger(currentWindowId) && activeInfo?.windowId !== currentWindowId) return;
    invalidateScanState();
    void scanCurrentPage();
  };
  const onTabUpdated = (tabId, changeInfo) => {
    if (tabId !== currentTab?.id) return;
    if (changeInfo?.status === "complete" && (!changeInfo.url || changeInfo.url === scannedContext?.url)) {
      if (!submitting) void scanCurrentPage({ upgrade: true });
      return;
    }
    if (changeInfo?.status === "loading" || typeof changeInfo?.url === "string") {
      invalidateScanState();
      void scanCurrentPage();
    }
  };
  api?.runtime?.onMessage?.addListener?.(onRuntimePush);
  api?.tabs?.onActivated?.addListener?.(onTabActivated);
  api?.tabs?.onUpdated?.addListener?.(onTabUpdated);
  win?.addEventListener?.("pagehide", () => {
    importTasks.close();
    api?.runtime?.onMessage?.removeListener?.(onRuntimePush);
    api?.tabs?.onActivated?.removeListener?.(onTabActivated);
    api?.tabs?.onUpdated?.removeListener?.(onTabUpdated);
  });

  const ready = (async () => {
    setActiveTab("capture");
    await refreshBridgeState();
    await scanCurrentPage();
  })();

  return {
    ready,
    setActiveTab,
    setViewMode,
    refreshBridgeState,
    scanCurrentPage,
    runDeepSearch,
    getState: () => ({
      activeTabName,
      currentWindowId,
      scannedContext,
      bridgeConnected,
      bridgeState,
      unconfirmedOps: [...unconfirmedOps],
      uiPrefs,
      currentDescriptor,
      currentItems,
      currentViewMode,
      lastAnchorIndex,
      gridDetailItemId,
      selectedIds: [...selectedIds],
      expandedIds: [...expandedIds],
      dedupExistingWorkIds: [...dedupExistingWorkIds],
      dedupExistingMediaIds: [...dedupExistingMediaIds],
      dedupRegisteredWorkIds: [...dedupRegisteredWorkIds],
      dedupRegisteredMediaIds: [...dedupRegisteredMediaIds],
      relayRequestStates: Object.fromEntries(relayRequestStates.entries()),
      hlsProbeStates: Object.fromEntries(hlsProbeStates.entries()),
      authorDescriptor,
      authorBarExpanded,
      authorTags: [...authorTags],
      authorTagMode
    })
  };
}

if (typeof document !== "undefined" && typeof chrome !== "undefined" && document.getElementById("tab-btn-capture")) {
  initUnifiedUi();
}
