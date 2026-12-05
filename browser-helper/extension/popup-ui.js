import { uuidv7 } from "./uuidv7.js";
import { networkUrl, prepareCapture } from "./protocol.js";
import { captureHeaders } from "./page-capture.js";
import { extractGenericPageSnapshot } from "./page-metadata.js";
import { DEFAULT_MIN_IMAGE_DIMENSION, deduplicateMediaItems, desensitizeUrl } from "./sniffer.js";
import { matchSiteAdapter, resolveAuthorForUrl } from "./adapters/registry.js";
import { registerInstalledAdapters } from "./adapters/installed.js";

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

const JOB_STATE_LABELS = Object.freeze({
  pending: ["排队中", "pending"],
  running: ["进行中", "pending"],
  completed: ["已完成", "positive"],
  failed: ["失败", "attention"],
  cancelled: ["已取消", "neutral"],
  paused: ["已暂停", "neutral"]
});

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
  let bridgeConnected = false;
  let bridgeState = { host_connected: false, nodes: [], preferences: {}, jobs: [] };
  let unconfirmedOps = [];
  let uiPrefs = { minImageDimension: DEFAULT_MIN_IMAGE_DIMENSION, autoCollapseOnSubmit: false };

  let currentDescriptor = null;
  let currentItems = [];
  let selectedIds = new Set();
  let expandedIds = new Set();
  let dedupExistingMediaIds = new Set();
  let dedupExistingWorkIds = new Set();

  let authorDescriptor = null;
  let authorSubscription = null;
  let authorEligibility = null;
  let authorTags = [];
  let authorTagMode = "all";
  let submitting = false;

  const isSidePanelContext = () => {
    try {
      return Boolean(win?.location?.search?.includes("sidepanel=1")
        || (win?.innerWidth && win.innerWidth > 440));
    } catch { return false; }
  };

  function setActiveTab(name) {
    activeTabName = name;
    for (const key of ["capture", "tasks", "nodes"]) {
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
    const nodes = bridgeState.nodes ?? [];
    const pref = bridgeState.preferences?.capture_target_node_id;
    if (pref && nodes.some((n) => n.node_id === pref)) return pref;
    const online = nodes.find((n) => n.online);
    return online?.node_id ?? nodes[0]?.node_id ?? "";
  }

  function effectiveSubscriptionNodeId() {
    const nodes = bridgeState.nodes ?? [];
    const pref = bridgeState.preferences?.subscription_target_node_id;
    if (pref && nodes.some((n) => n.node_id === pref && n.kind === "remote")) return pref;
    const remote = nodes.find((n) => n.kind === "remote" && n.online && n.has_scheduler)
      ?? nodes.find((n) => n.kind === "remote");
    return remote?.node_id ?? "";
  }

  function renderNodeSelectors() {
    const nodes = bridgeState.nodes ?? [];
    const captureSelect = el("ui-capture-node");
    if (captureSelect) {
      const selected = effectiveCaptureNodeId();
      captureSelect.replaceChildren();
      if (!nodes.length) {
        const opt = doc.createElement("option");
        opt.value = "";
        opt.textContent = bridgeConnected ? "等待节点同步…" : "桥接未连接";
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
    const nodes = bridgeState.nodes ?? [];
    if (!nodes.length) {
      const empty = doc.createElement("p");
      empty.className = "detail";
      empty.textContent = bridgeConnected ? "未检测到已配对节点。" : "本机 Trove Bridge 未连接。";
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
    const hasNodeIssue = !bridgeConnected || nodes.some((n) => !n.online);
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
    el("author-sub-name").textContent = authorDescriptor.display_name;
    el("author-sub-handle").textContent = authorDescriptor.handle
      ? `@${authorDescriptor.handle} · ${authorDescriptor.provider}`
      : authorDescriptor.provider;

    const chosenRemote = el("author-sub-node")?.value || effectiveSubscriptionNodeId();
    const chosenAccount = el("author-sub-account")?.value || null;
    const elig = authorEligibility ?? evaluateClientSubscriptionEligibility(
      bridgeState.nodes ?? [],
      chosenRemote || null,
      authorDescriptor.provider,
      chosenAccount
    );

    const statusBadge = el("author-sub-status");
    const subState = authorSubscription?.status ?? "not_subscribed";
    if (subState === "active") {
      statusBadge.textContent = "已启用";
      statusBadge.dataset.tone = "positive";
    } else if (subState === "paused") {
      statusBadge.textContent = "已暂停";
      statusBadge.dataset.tone = "pending";
    } else {
      statusBadge.textContent = "未订阅";
      statusBadge.dataset.tone = "neutral";
    }

    const blockEl = el("author-sub-block");
    if (!elig.eligible && elig.block_reason) {
      blockEl.hidden = false;
      blockEl.textContent = SUB_BLOCK_LABELS[elig.block_reason] ?? `暂不可订阅 (${elig.block_reason})`;
    } else if (authorDescriptor.needs_refresh_for_id && !authorDescriptor.canonical_creator_id) {
      blockEl.hidden = false;
      blockEl.textContent = "未观测到稳定数字身份，提交将由远端目标节点解析规范 ID 或刷新页面获取。";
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

    // Tag chips when adapter supports tags.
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
        const modeSelect = el("author-sub-tag-mode");
        if (modeSelect) modeSelect.value = authorTagMode;
      }
    }

    const submitBtn = el("author-sub-submit");
    if (submitBtn) {
      submitBtn.textContent = subState === "not_subscribed" ? "添加订阅" : "更新订阅";
      submitBtn.disabled = !elig.eligible || submitting;
    }
  }

  function renderCaptureList() {
    const list = el("capture-items-list");
    const empty = el("capture-empty");
    if (!list) return;
    list.replaceChildren();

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
    if (el("capture-meta-title")) {
      el("capture-meta-title").textContent = meta.title || currentTab?.title || "当前页面";
    }
    if (el("capture-meta-sub")) {
      const parts = [];
      if (meta.author) parts.push(meta.author);
      if (meta.published_at) parts.push(meta.published_at.slice(0, 10));
      if (meta.tags?.length) parts.push(`${meta.tags.length} 标签`);
      if (currentDescriptor?.workExternalId && dedupExistingWorkIds.has(currentDescriptor.workExternalId)) {
        parts.push("✓ 作品已在库");
      }
      el("capture-meta-sub").textContent = parts.join(" · ") || (currentTab?.url ? desensitizeUrl(currentTab.url) : "");
    }

    if (!currentItems.length) {
      if (empty) empty.hidden = false;
    } else {
      if (empty) empty.hidden = true;
      for (const item of currentItems) {
        const li = doc.createElement("li");
        li.className = "media-card";
        const row = doc.createElement("div");
        row.className = "media-card-row";

        const checkbox = doc.createElement("input");
        checkbox.type = "checkbox";
        checkbox.checked = selectedIds.has(item.id);
        checkbox.disabled = item.sourceKind === "hls_manifest" && currentDescriptor?.viewKind === "generic";
        checkbox.addEventListener("change", () => {
          if (checkbox.checked) selectedIds.add(item.id);
          else selectedIds.delete(item.id);
          renderFooter();
        });

        const thumb = doc.createElement("div");
        thumb.className = "media-thumb";
        if (item.kind === "image" && item.previewUrl) {
          const img = doc.createElement("img");
          img.src = item.previewUrl;
          img.alt = item.displayName;
          thumb.append(img);
        } else {
          thumb.textContent = item.kind === "video" ? "VID" : item.kind === "audio" ? "AUD" : "FILE";
        }

        const info = doc.createElement("div");
        info.className = "media-info";
        const name = doc.createElement("span");
        name.className = "media-name";
        name.textContent = item.displayName;
        const badges = doc.createElement("div");
        badges.className = "media-badges";
        const pushBadge = (txt, cls = "mini-tag") => {
          if (!txt) return;
          const span = doc.createElement("span");
          span.className = cls;
          span.textContent = txt;
          badges.append(span);
        };
        if (item.width && item.height) pushBadge(`${item.width}×${item.height}`);
        if (item.durationMs) pushBadge(formatDuration(item.durationMs));
        if (item.mimeType) pushBadge(item.mimeType.split("/")[1] ?? item.mimeType);
        if (item.sizeBytes) pushBadge(formatBytes(item.sizeBytes));
        pushBadge(SOURCE_KIND_LABELS[item.sourceKind] ?? item.sourceKind);
        if ((item.mediaExternalId && dedupExistingMediaIds.has(item.mediaExternalId))
            || dedupExistingMediaIds.has(item.id)) {
          pushBadge("✓ 已在库", "mini-tag mini-tag-dedup");
        }
        info.append(name, badges);

        const isExpanded = expandedIds.has(item.id);
        const expandBtn = doc.createElement("button");
        expandBtn.type = "button";
        expandBtn.className = "expand-btn";
        expandBtn.textContent = isExpanded ? "▾" : "▸";
        expandBtn.setAttribute?.("aria-expanded", isExpanded ? "true" : "false");
        const toggleExpand = () => {
          if (expandedIds.has(item.id)) expandedIds.delete(item.id);
          else expandedIds.add(item.id);
          renderCaptureList();
        };
        info.addEventListener("click", toggleExpand);
        expandBtn.addEventListener("click", toggleExpand);

        row.append(checkbox, thumb, info, expandBtn);
        li.append(row);

        // Inline expandable details & lightweight preview
        const detail = doc.createElement("div");
        detail.className = "media-detail";
        detail.hidden = !isExpanded;
        if (isExpanded) {
          const dl = doc.createElement("dl");
          dl.className = "detail-grid";
          const addFact = (k, v) => {
            if (!v) return;
            const dt = doc.createElement("dt");
            dt.textContent = k;
            const dd = doc.createElement("dd");
            dd.textContent = v;
            dl.append(dt, dd);
          };
          addFact("MIME", item.mimeType || "未知");
          addFact("分辨率", item.width && item.height ? `${item.width} × ${item.height}` : null);
          addFact("时长", formatDuration(item.durationMs));
          addFact("码率", formatBitrate(item.bitrateBps));
          addFact("大小", formatBytes(item.sizeBytes));
          addFact("来源", SOURCE_KIND_LABELS[item.sourceKind] ?? item.sourceKind);
          detail.append(dl);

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

          if (item.kind === "image" && item.previewUrl) {
            const previewImg = doc.createElement("img");
            previewImg.className = "inline-preview";
            previewImg.src = item.previewUrl;
            previewImg.alt = item.displayName;
            detail.append(previewImg);
          } else if (item.kind === "video" && item.previewUrl && item.sourceKind !== "hls_manifest") {
            const video = doc.createElement("video");
            video.className = "inline-preview";
            video.src = item.previewUrl;
            video.controls = true;
            video.muted = true;
            video.preload = "metadata";
            detail.append(video);
          } else if (item.kind === "audio" && item.previewUrl) {
            const audio = doc.createElement("audio");
            audio.className = "inline-preview";
            audio.src = item.previewUrl;
            audio.controls = true;
            audio.preload = "metadata";
            detail.append(audio);
          }
        }
        li.append(detail);
        list.append(li);
      }
    }
    renderFooter();
  }

  function selectableItems() {
    return currentItems.filter((item) => !(item.sourceKind === "hls_manifest" && currentDescriptor?.viewKind === "generic"));
  }

  function renderFooter() {
    const selectable = selectableItems();
    const chosenCount = selectable.filter((item) => selectedIds.has(item.id)).length;
    const toggleBtn = el("ui-toggle-all");
    if (toggleBtn) {
      toggleBtn.textContent = chosenCount > 0 && chosenCount === selectable.length ? "清空" : "全选";
      toggleBtn.disabled = !selectable.length;
    }
    const importBtn = el("ui-import-selected");
    if (importBtn) {
      const hasUnconfirmedCapture = unconfirmedOps.some((op) => op.action_kind === "submit_capture");
      importBtn.textContent = hasUnconfirmedCapture
        ? "核对未确认提交"
        : `导入选中 (${chosenCount})`;
      importBtn.disabled = submitting
        || (!hasUnconfirmedCapture && (chosenCount === 0 || !effectiveCaptureNodeId()));
    }
  }

  function renderTasks() {
    const jobs = bridgeState.jobs ?? [];
    const activeJobs = jobs.filter((j) => j.state === "pending" || j.state === "running");

    const badge = el("tasks-badge");
    if (badge) {
      badge.hidden = activeJobs.length === 0;
      badge.textContent = String(activeJobs.length);
    }

    const miniBar = el("mini-job-bar");
    if (miniBar) {
      const latest = activeJobs[0] ?? jobs[0];
      if (!latest) {
        miniBar.hidden = true;
      } else {
        miniBar.hidden = false;
        const pct = latest.percent ?? (latest.state === "completed" ? 100 : 0);
        const speed = latest.speed_bps ? ` · ${formatBytes(latest.speed_bps)}/s` : "";
        el("mini-job-text").textContent = `${latest.title} · ${latest.phase} (${pct}%)${speed}`;
        const fill = el("mini-job-fill");
        if (fill?.style) fill.style.width = `${Math.min(100, Math.max(0, pct))}%`;
      }
    }

    const empty = el("tasks-empty");
    const list = el("tasks-list");
    if (!list) return;
    list.replaceChildren();
    if (!jobs.length) {
      if (empty) empty.hidden = false;
      return;
    }
    if (empty) empty.hidden = true;
    for (const job of jobs) {
      const li = doc.createElement("li");
      li.className = "task-card";
      const head = doc.createElement("div");
      head.className = "task-head";
      const title = doc.createElement("strong");
      title.textContent = job.title;
      const [label, tone] = JOB_STATE_LABELS[job.state] ?? [job.state, "neutral"];
      const pill = doc.createElement("span");
      pill.className = "status-badge";
      pill.dataset.tone = tone;
      pill.textContent = label;
      head.append(title, pill);

      const meta = doc.createElement("p");
      meta.className = "detail";
      const pctText = job.percent != null ? `${job.percent}%` : "";
      const speedText = job.speed_bps ? `${formatBytes(job.speed_bps)}/s` : "";
      const itemsText = job.items_total > 1 ? `${job.items_done}/${job.items_total} 项` : "";
      meta.textContent = [job.node_id, job.provider, job.phase, pctText, speedText, itemsText]
        .filter(Boolean).join(" · ");

      const actions = doc.createElement("div");
      actions.className = "task-actions";
      if (job.can_cancel) {
        const cancelBtn = doc.createElement("button");
        cancelBtn.type = "button";
        cancelBtn.className = "small-btn";
        cancelBtn.textContent = "取消";
        cancelBtn.addEventListener("click", async () => {
          await api.runtime.sendMessage({
            type: "bridge_rpc",
            action: { kind: "job_action", node_id: job.node_id, command_id: job.command_id, job_action: "cancel" }
          });
          await refreshBridgeState();
        });
        actions.append(cancelBtn);
      }
      if (job.can_retry) {
        const retryBtn = doc.createElement("button");
        retryBtn.type = "button";
        retryBtn.className = "small-btn";
        retryBtn.textContent = "重试";
        retryBtn.addEventListener("click", async () => {
          await api.runtime.sendMessage({
            type: "bridge_rpc",
            action: { kind: "job_action", node_id: job.node_id, command_id: job.command_id, job_action: "retry" }
          });
          await refreshBridgeState();
        });
        actions.append(retryBtn);
      }
      if (job.state === "completed" && job.local_date_type_path) {
        const locateBtn = doc.createElement("button");
        locateBtn.type = "button";
        locateBtn.className = "small-btn";
        locateBtn.textContent = "在 Finder 中定位";
        locateBtn.addEventListener("click", async () => {
          await api.runtime.sendMessage({
            type: "bridge_rpc",
            action: { kind: "locate_local_item", path: job.local_date_type_path }
          });
        });
        actions.append(locateBtn);
      }
      li.append(head, meta);
      if (actions.children.length) li.append(actions);
      list.append(li);
    }
  }

  function applyBridgePush(connected, nextState, nextUnconfirmed) {
    bridgeConnected = Boolean(connected);
    if (nextState) bridgeState = nextState;
    if (Array.isArray(nextUnconfirmed)) unconfirmedOps = nextUnconfirmed;
    renderNodeSelectors();
    renderNodesPanel();
    renderTasks();
    renderAuthorBar();
    renderFooter();
  }

  async function refreshBridgeState() {
    try {
      const snap = await api.runtime.sendMessage({ type: "bridge_snapshot" });
      bridgeConnected = Boolean(snap?.connected);
      if (snap?.state) bridgeState = snap.state;
      if (Array.isArray(snap?.unconfirmed)) unconfirmedOps = snap.unconfirmed;
      if (snap?.prefs) {
        uiPrefs = snap.prefs;
        if (el("pref-min-image")) el("pref-min-image").value = String(uiPrefs.minImageDimension);
        if (el("pref-auto-collapse")) el("pref-auto-collapse").checked = Boolean(uiPrefs.autoCollapseOnSubmit);
      }
      if (bridgeConnected) {
        const rpc = await api.runtime.sendMessage({
          type: "bridge_rpc",
          action: { kind: "get_bridge_state" }
        });
        if (rpc?.result?.type === "bridge_state" && rpc.result.state) {
          bridgeState = rpc.result.state;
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
    if (bridgeConnected && authorDescriptor.canonical_creator_id) {
      try {
        const resp = await api.runtime.sendMessage({
          type: "bridge_rpc",
          action: {
            kind: "query_subscription",
            target_node_id: targetNodeId,
            provider: authorDescriptor.provider,
            canonical_creator_id: authorDescriptor.canonical_creator_id
          }
        });
        if (resp?.result?.type === "subscription_status") {
          authorEligibility = resp.result.eligibility ?? authorEligibility;
          authorSubscription = resp.result.subscription ?? null;
          if (authorSubscription?.include_tags?.length) {
            const merged = new Set([...authorSubscription.include_tags, ...authorDescriptor.prefill_tags]);
            authorTags = [...merged];
            authorTagMode = authorSubscription.include_tag_mode ?? authorTagMode;
          }
        }
      } catch { /* Keep local eligibility evaluation. */ }
    }
    renderAuthorBar();
  }

  async function queryCatalogDedup() {
    dedupExistingMediaIds = new Set();
    dedupExistingWorkIds = new Set();
    const targetNodeId = effectiveCaptureNodeId();
    if (!bridgeConnected || !targetNodeId || !currentDescriptor) return;
    const provider = currentDescriptor.provider === "browser"
      ? "trove.browser"
      : currentDescriptor.provider.startsWith("trove.") ? currentDescriptor.provider : `trove.${currentDescriptor.provider}`;
    const workIds = currentDescriptor.workExternalId ? [currentDescriptor.workExternalId] : [];
    const mediaIds = currentItems.map((item) => item.mediaExternalId || item.sourceKey).filter(Boolean).slice(0, 128);
    if (!workIds.length && !mediaIds.length) return;
    try {
      const resp = await api.runtime.sendMessage({
        type: "bridge_rpc",
        action: {
          kind: "check_catalog_dedup",
          target_node_id: targetNodeId,
          provider,
          work_external_ids: workIds,
          media_external_ids: mediaIds
        }
      });
      if (resp?.result?.type === "catalog_dedup" && resp.result.dedup) {
        dedupExistingWorkIds = new Set(resp.result.dedup.existing_work_ids ?? []);
        dedupExistingMediaIds = new Set(resp.result.dedup.existing_media_ids ?? []);
      }
    } catch { /* Dedup is advisory display. */ }
  }

  function invalidateScanState() {
    scanGeneration += 1;
    scannedContext = null;
    currentDescriptor = null;
    currentItems = [];
    selectedIds = new Set();
    expandedIds = new Set();
    authorDescriptor = null;
    authorSubscription = null;
    authorEligibility = null;
    renderAuthorBar();
    renderCaptureList();
  }

  async function scanCurrentPage() {
    const generation = ++scanGeneration;
    try {
      const [tab] = await api.tabs.query({ active: true, currentWindow: true });
      if (generation !== scanGeneration) return;
      currentTab = tab ?? null;
      if (Number.isSafeInteger(tab?.windowId)) currentWindowId = tab.windowId;
      if (!tab?.id || !tab.url || !/^https?:/.test(tab.url)) {
        scannedContext = null;
        currentDescriptor = null;
        currentItems = [];
        selectedIds = new Set();
        authorDescriptor = null;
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

      const sniffState = await api.runtime.sendMessage({
        type: "tab_sniff_state",
        tabId: tab.id,
        url: tab.url,
        documentId,
        minImageDimension: uiPrefs.minImageDimension
      }).catch(() => ({ media: [], observations: [] }));
      if (generation !== scanGeneration) return;

      const observedSnapshots = (sniffState?.observations ?? []).map((entry) => entry.snapshot);
      const observedAuthor = observedSnapshots.find((snap) => snap?.author)?.author;
      authorDescriptor = resolveAuthorForUrl(tab.url, { observedAuthor });
      authorTags = [...(authorDescriptor?.prefill_tags ?? [])];
      authorTagMode = authorDescriptor?.default_tag_mode ?? "all";

      const adapter = matchSiteAdapter(tab.url);
      let descriptor = null;
      if (adapter?.extractCapture) {
        descriptor = await adapter.extractCapture({
          tabId: tab.id,
          url: networkUrl(tab.url),
          domSnapshot,
          observedSnapshots,
          sniffedMedia: sniffState?.media ?? []
        });
      }
      if (generation !== scanGeneration) return;
      if (!descriptor) {
        const merged = deduplicateMediaItems(
          [...(domSnapshot?.items ?? []), ...(sniffState?.media ?? [])],
          { minImageDimension: uiPrefs.minImageDimension }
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

      scannedContext = {
        tabId: tab.id,
        windowId: tab.windowId ?? currentWindowId,
        url: tab.url,
        documentId
      };
      currentDescriptor = descriptor;
      currentItems = descriptor.items ?? [];
      // Default all selectable items checked for partial import!
      selectedIds = new Set(selectableItems().map((item) => item.id));
      expandedIds = new Set();

      void api.runtime.sendMessage({
        type: "tab_badge_update",
        tabId: tab.id,
        count: currentItems.length,
        tone: descriptor.viewKind !== "generic" ? "site" : "media"
      }).catch(() => {});

      await Promise.all([queryAuthorSubscription(), queryCatalogDedup()]);
      if (generation !== scanGeneration) return;
      renderCaptureList();
    } catch {
      renderCaptureList();
    }
  }

  // Event bindings
  for (const key of ["capture", "tasks", "nodes"]) {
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
    await api.runtime.sendMessage({
      type: "bridge_rpc",
      action: { kind: "set_target_preferences", capture_target_node_id: nodeId }
    }).catch(() => {});
    await queryCatalogDedup();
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
    const targetNodeId = el("author-sub-node")?.value || effectiveSubscriptionNodeId();
    const accountId = el("author-sub-account")?.value || authorEligibility?.resolved_account_id || null;
    const initialWindow = el("author-sub-window")?.value || "current_month";
    const feedback = el("author-sub-feedback");
    submitting = true;
    renderAuthorBar();
    try {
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
          canonical_creator_id: authorDescriptor.canonical_creator_id ?? authorDescriptor.handle ?? authorDescriptor.display_name,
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
          feedback.textContent = (reason && SUB_BLOCK_LABELS[reason]) || `操作失败 (${resp?.result?.code ?? "unavailable"})`;
        }
      }
    } finally {
      submitting = false;
      renderAuthorBar();
    }
  });

  el("ui-rescan-page")?.addEventListener("click", () => { void scanCurrentPage(); });

  el("ui-toggle-all")?.addEventListener("click", () => {
    const selectable = selectableItems();
    const allChecked = selectable.every((item) => selectedIds.has(item.id));
    selectedIds = allChecked ? new Set() : new Set(selectable.map((item) => item.id));
    renderCaptureList();
  });

  el("ui-import-selected")?.addEventListener("click", async () => {
    if (submitting) return;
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
    const chosen = selectableItems().filter((item) => selectedIds.has(item.id));
    const targetNodeId = effectiveCaptureNodeId();
    if (!chosen.length || !targetNodeId) return;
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
      const mediaPayload = chosen.map((item) => ({
        url: item.url,
        display_name: item.displayName,
        source_key: item.sourceKey ?? null
      }));
      let headers = { page: [{ name: "user-agent", value: snapshot.user_agent }], media: chosen.map(() => [{ name: "user-agent", value: snapshot.user_agent }]) };
      try {
        if (api?.permissions?.contains && api?.cookies?.getAllCookieStores) {
          headers = await captureHeaders(api, snapshot, mediaPayload, liveTab.id, false);
        }
      } catch { /* Fallback to UA-only headers. */ }

      const isPartial = chosen.length < selectableItems().length;
      const allHaveSourceKey = chosen.every((item) => Boolean(item.sourceKey));
      const selectedAssetIds = currentDescriptor.observedSnapshot || (isPartial && allHaveSourceKey)
        ? chosen.map((item) => item.sourceKey || item.id) : [];

      const capture = typeof currentDescriptor.buildCapture === "function"
        ? currentDescriptor.buildCapture(chosen, { headers, selectedAssetIds, snapshot })
        : prepareCapture(snapshot, mediaPayload, headers.media, uuidv7(), Date.now(), headers.page, {
          provider: currentDescriptor.provider,
          page_metadata: currentDescriptor.pageMetadata,
          selected_asset_ids: selectedAssetIds,
          observed_snapshot: currentDescriptor.observedSnapshot ?? undefined
        });

      const node = (bridgeState.nodes ?? []).find((n) => n.node_id === targetNodeId);
      const resp = await api.runtime.sendMessage({
        type: "bridge_rpc",
        action: {
          kind: "submit_capture",
          target_node_id: targetNodeId,
          route_mode: node?.default_route_mode ?? null,
          capture
        }
      });
      if (resp?.result?.type === "capture_submitted") {
        if (feedback) feedback.textContent = `已提交 ${chosen.length} 项到 ${node?.label ?? targetNodeId}。`;
        await refreshBridgeState();
        if (uiPrefs.autoCollapseOnSubmit && !isSidePanelContext() && typeof win?.close === "function") {
          win.close();
        }
      } else if (resp?.result?.type === "unconfirmed") {
        unconfirmedOps = [
          ...unconfirmedOps.filter((op) => op.request_id !== resp.result.request_id),
          {
            request_id: resp.result.request_id,
            action_kind: "submit_capture",
            capture_id: resp.result.capture_id ?? capture.capture_id,
            target_node_id: targetNodeId
          }
        ];
        if (feedback) feedback.textContent = `提交超时，状态未确认 (unconfirmed, capture=${capture.capture_id.slice(0, 8)})：请点击核对任务状态。`;
      } else if (feedback) {
        feedback.textContent = `提交失败 (${resp?.result?.code ?? "host_unavailable"})`;
      }
    } catch (error) {
      if (feedback) feedback.textContent = error?.message || "提交失败。";
    } finally {
      submitting = false;
      renderFooter();
    }
  });

  el("mini-job-bar")?.addEventListener("click", () => { setActiveTab("tasks"); });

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
      applyBridgePush(message.connected, message.state, message.unconfirmed);
    }
  };
  const onTabActivated = (activeInfo) => {
    if (Number.isSafeInteger(currentWindowId) && activeInfo?.windowId !== currentWindowId) return;
    invalidateScanState();
    void scanCurrentPage();
  };
  const onTabUpdated = (tabId, changeInfo) => {
    if (tabId !== currentTab?.id) return;
    if (changeInfo?.status === "loading" || changeInfo?.status === "complete" || typeof changeInfo?.url === "string") {
      invalidateScanState();
      void scanCurrentPage();
    }
  };
  api?.runtime?.onMessage?.addListener?.(onRuntimePush);
  api?.tabs?.onActivated?.addListener?.(onTabActivated);
  api?.tabs?.onUpdated?.addListener?.(onTabUpdated);
  win?.addEventListener?.("pagehide", () => {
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
    refreshBridgeState,
    scanCurrentPage,
    getState: () => ({
      activeTabName,
      currentWindowId,
      scannedContext,
      bridgeConnected,
      bridgeState,
      unconfirmedOps: [...unconfirmedOps],
      uiPrefs,
      currentItems,
      selectedIds: [...selectedIds],
      expandedIds: [...expandedIds],
      authorDescriptor,
      authorTags: [...authorTags],
      authorTagMode
    })
  };
}

if (typeof document !== "undefined" && typeof chrome !== "undefined" && document.getElementById("tab-btn-capture")) {
  initUnifiedUi();
}
