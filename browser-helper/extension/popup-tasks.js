import { receiptVersion } from "./capture-receipts.js";

const JOB_STATES = {
  pending: "排队中", running: "进行中", completed: "已完成", failed: "失败", cancelled: "已取消", paused: "已暂停"
};
const PHASES = {
  queued: "排队中", discover: "发现文件", resolve: "解析中", probe: "检查媒体", source_download: "源文件下载中",
  remux: "封装中", transcode: "转码中", transfer: "传输中", verify: "校验中", seal: "封存中",
  publish: "入库中", cleanup: "清理中"
};
const ADMISSIONS = { unsent: "未发送", rejected: "提交被拒", submitted: "已建单", admitted: "已准入", unknown: "结果未知" };
const CANCELLATIONS = { cancelled: "已撤销", already_settled: "撤销前已结束", failed: "撤销失败", unknown: "撤销结果未知" };
const ERRORS = {
  expired: "采集已过期", invalid_request: "请求无效", host_unavailable: "宿主暂不可用",
  node_offline: "目标节点离线", missing_plugin: "目标节点缺少插件", conflict: "原任务状态冲突",
  local_only: "仅本机可用", missing_scheduler: "目标节点缺少调度器", missing_route: "目标节点缺少可用线路",
  no_ready_account: "目标节点没有可用账号", ambiguous_account: "需要指定账号",
  not_found: "未找到原任务", unconfirmed: "结果待核对", failed: "操作失败",
  publication_failed: "入库失败", publication_cancelled: "入库已取消", inspection_rejected: "上游任务失败或已过期",
  inspection_unknown: "上游状态未知", need_confirm: "需要重新确认报价", rejected: "中转请求被拒",
  cancelled: "中转已取消", transport_error: "中转连接失败", invalid_input: "中转请求无效",
  ambiguous_dispatch_state: "派发结果待核对", dispatch_failed: "中转派发失败"
};

const activeJob = (job) => job?.state === "running" || job?.state === "pending";
const terminalJob = (job) => ["completed", "failed", "cancelled"].includes(job?.state);
const jobKey = (node, id) => node + "/" + id;
const join = (...parts) => parts.filter(Boolean).join(" · ");

function acceptJob(row, job) {
  // An exact lookup can return after a newer push. Only apply timestamp ordering
  // within the same command_id; switching to a replacement command always wins.
  const sameCommand = row.job?.command_id === job.command_id;
  const older = sameCommand && row.job?.updated_at_ms > job.updated_at_ms;
  if ((!older || !row.title) && job.title && job.title !== job.command_id) row.title = job.title;
  if (!older) row.job = job;
  row.readError = null;
}

function relayStatus({ relay, receipt, job }) {
  if (receipt?.published) return ["已入库", "positive"];
  if (relay.publishing) return ["正在提交入库", "pending"];
  if (relay.error === "unconfirmed") return [ERRORS.unconfirmed, "attention"];
  const error = receipt?.error || relay.error;
  if (error && receipt?.state !== "selected") return [ERRORS[error] ?? "中转失败", "attention"];
  if (!receipt) return relay.pending ? ["正在核对中转", "pending"] : ["等待核对", "neutral"];
  if (receipt.state === "withdrawn") return ["中转已撤销", "neutral"];
  if (receipt.cancel_requested) return ["已请求撤销", "neutral"];
  if (receipt.job_command_id) {
    if (job?.state === "failed") return ["入库失败", "attention"];
    if (job?.state === "cancelled") return ["入库已取消", "neutral"];
    if (job?.state === "completed") return ["等待入库回执", "pending"];
    return [PHASES[job?.phase] || "入库中", "pending"];
  }
  switch (receipt.state) {
    case "accepted":
      if (receipt.ready) return ["中转已就绪", relay.pending ? "pending" : "neutral"];
      return [relay.pending ? "中转中" : "上游已受理", "pending"];
    case "selected":
      return relay.pending ? ["正在报价", "pending"] : ["报价未完成 · 未派单", "attention",
        join(ERRORS[error], "请回到原帖，点击「中转导入（使用流量）」重试。")];
    case "quoted": return [receipt.confirmed ? "已确认报价" : "已报价", relay.pending ? "pending" : "neutral"];
    case "need_confirm": return ["需要重新确认报价", "attention"];
    case "not_sent": return ["中转请求未发出", "attention"];
    case "rejected": return ["中转请求被拒", "attention"];
    default: return ["中转结果待核对", "attention"];
  }
}

function captureStatus({ command, entry, job }) {
  if (entry.submitting) return ["提交中", "pending"];
  if (job) {
    if (activeJob(job)) return [PHASES[job.phase] ?? JOB_STATES[job.state], "pending"];
    return [JOB_STATES[job.state] ?? "待核对",
      job.state === "completed" ? "positive" : job.state === "failed" ? "attention" : "neutral"];
  }
  if (command.cancellation) return [CANCELLATIONS[command.cancellation], "attention"];
  return [ADMISSIONS[command.admission], command.error || command.admission === "unknown" ? "attention" : "neutral"];
}

function formatEta(seconds) {
  if (typeof seconds !== "number" || !Number.isFinite(seconds) || seconds < 0) return "";
  const rounded = Math.ceil(seconds);
  if (rounded < 60) return `剩余约 ${rounded}s`;
  const mins = Math.floor(rounded / 60);
  const secs = rounded % 60;
  if (mins < 60) return secs > 0 ? `剩余约 ${mins}m ${secs}s` : `剩余约 ${mins}m`;
  const hours = Math.floor(mins / 60);
  const remMins = mins % 60;
  return remMins > 0 ? `剩余约 ${hours}h ${remMins}m` : `剩余约 ${hours}h`;
}

function jobProgress(job, formatBytes) {
  const bytes = (n) => n === 0 ? "0 B" : formatBytes(n);
  const size = (done, total, estimated) => done == null ? "" :
    bytes(done) + " / " + (total == null ? "总量未知" : (estimated ? "约 " : "") + bytes(total));
  const progress = job.progress;
  const etaKind = progress?.eta_kind ?? job.eta_kind ?? null;
  const stale = Boolean(job.observation_stale || progress?.observation_stale || etaKind === "disconnected");
  const stalled = !stale && (etaKind === "stalled" || progress?.waiting_reason === "stalled");
  const active = activeJob(job);
  const rate = !stale && active ? (progress?.rate_per_sec ?? job.speed_bps) : null;
  const etaBlocked = stale || stalled || !active
    || ["paused", "queued", "backoff", "reused", "done", "unknown", "estimating"].includes(etaKind);
  const etaSeconds = etaBlocked ? null : (progress?.eta_seconds ?? job.eta_seconds);
  const estimatedTotal = progress?.total_kind === "estimated" || Boolean(progress?.estimated);
  const percent = progress?.total_kind === "unknown"
    ? null
    : (progress?.display_percent ?? job.percent);
  return join(
    percent != null && (estimatedTotal ? "~" : "") + percent + "%",
    job.state === "completed" ? "已发布 " + bytes(job.bytes_done) : size(job.bytes_done, job.bytes_total, estimatedTotal),
    progress?.source_bytes != null && "源下载 " + size(progress.source_bytes, progress.source_total, progress.source_estimated),
    rate != null && bytes(rate) + "/s",
    etaSeconds != null && formatEta(etaSeconds),
    stalled && "已停滞",
    job.items_total > 0 && job.items_done + "/" + job.items_total + " 项" + (progress?.targets_final ? "" : "（已知）"),
    job.error_code
  );
}

// The receipt determines membership. Node snapshots are bounded and can omit
// even a running import, so retain matched host views while this popup is open.
export function createImportTasks({ doc, api, formatBytes, refreshBridgeState }) {
  const el = (id) => doc.getElementById(id);
  let rows = new Map();
  let jobs = new Map();
  const replacements = new Map();
  let reading = false;
  let closed = false;
  let order = 0;

  function noteReplacement(nodeId, oldCommandId, newCommandId, persist = false) {
    if (!nodeId || !oldCommandId || !newCommandId || oldCommandId === newCommandId) return false;
    const k = jobKey(nodeId, oldCommandId);
    const changed = replacements.get(k) !== newCommandId;
    if (changed) replacements.set(k, newCommandId);
    if (persist && changed && typeof api?.runtime?.sendMessage === "function") {
      void Promise.resolve(api.runtime.sendMessage({
        type: "record_job_replacement",
        node_id: nodeId,
        old_command_id: oldCommandId,
        new_command_id: newCommandId
      })).catch(() => {});
    }
    return changed;
  }

  function resolveCommandId(nodeId, commandId) {
    let cur = commandId;
    const seen = new Set([cur]);
    for (let hops = 0; hops < 32; hops += 1) {
      const next = replacements.get(jobKey(nodeId, cur));
      if (!next || seen.has(next)) break;
      seen.add(next);
      cur = next;
    }
    return cur;
  }

  function update({ connected, state, captures, relays }) {
    jobs = new Map((state.jobs ?? []).map((j) => [jobKey(j.node_id, j.command_id), j]));
    if (state.job_replacements && typeof state.job_replacements === "object") {
      replacements.clear();
      for (const [k, nextId] of Object.entries(state.job_replacements)) {
        const sep = k.indexOf("/");
        if (sep > 0 && typeof nextId === "string" && nextId) {
          noteReplacement(k.slice(0, sep), k.slice(sep + 1), nextId, false);
        }
      }
    }
    for (const j of state.jobs ?? []) {
      if (j.replaced_by_command_id) {
        noteReplacement(j.node_id, j.command_id, j.replaced_by_command_id, false);
      } else if (j.can_retry === true) {
        replacements.delete(jobKey(j.node_id, j.command_id));
      }
      if (j.replaces_command_id && !(j.state === "cancelled" && !j.replaced_by_command_id)) {
        noteReplacement(j.node_id, j.replaces_command_id, j.command_id, false);
      } else if (j.state === "cancelled" && !j.replaces_command_id) {
        const prefix = `${j.node_id}/`;
        for (const [k, v] of [...replacements.entries()]) {
          if (k.startsWith(prefix) && v === j.command_id) replacements.delete(k);
        }
      }
    }
    const next = new Map();
    function add(key, ref, fields) {
      const node = state.nodes?.find((n) => n.node_id === ref.target_node_id);
      const old = rows.get(key);
      const row = old && old.at === ref.clicked_at_ms ? old : { key, lastRead: 0 };
      Object.assign(row, fields, {
        node: node?.label, at: ref.clicked_at_ms,
        online: connected && state.host_connected !== false && node?.online === true
      });
      next.set(key, row);
      return row;
    }

    for (const batch of captures) {
      for (const entry of batch.entries) {
        for (const command of entry.commands) {
          const key = jobKey(batch.target_node_id, command.command_id);
          const row = add(key, batch, { entry, command });
          const sent = !["unsent", "rejected"].includes(command.admission);
          const trackedId = resolveCommandId(batch.target_node_id, command.command_id);
          row.trackedCommandId = trackedId;
          if (row.job && row.job.command_id !== trackedId) {
            row.job = null;
          }
          const live = sent && jobs.get(jobKey(batch.target_node_id, trackedId));
          if (live) acceptJob(row, live);
          row.action = !sent || entry.submitting ? null : {
            kind: "get_job", node_id: batch.target_node_id, command_id: trackedId
          };
          row.due = live
            ? (!row.title && !row.lastRead) || Boolean(live.replaced_by_command_id)
            : (!terminalJob(row.job) || Boolean(row.job?.replaced_by_command_id));
        }
      }
    }
    for (const relay of relays) {
      const { target_node_id, provider, operation_id } = relay;
      const key = [target_node_id, provider, operation_id].join("/");
      const row = add(key, relay, {});
      if (row.source !== relay) {
        row.source = relay;
        row.relay = relay;
        row.receipt = relay.receipt;
        row.readError = null;
      }
      const receipt = row.receipt;
      row.job = receipt?.job_command_id && !receipt.published ? jobs.get(jobKey(target_node_id, receipt.job_command_id)) : null;
      row.action = relay.pending || receipt?.published ? null : {
        kind: "external_operation", target_node_id, provider, operation: { op: "get", operation_id }
      };
      row.due = receipt
        ? !receipt.error && !receipt.cancel_requested && ["accepted", "unknown", "dispatch_fenced"].includes(receipt.state)
        : !relay.error || relay.error === "unconfirmed";
    }
    rows = next;
    render();
    if (!reading) void refresh();
  }

  // Follow native state pushes, without a second timer or a burst of RPCs
  // against the serial bridge controller. Rotate omitted commands fairly.
  async function refresh() {
    reading = true;
    try {
      const due = [...rows.values()].filter((r) => r.due && r.online && r.action && !r.busy)
        .sort((a, b) => a.lastRead - b.lastRead || b.at - a.at);
      for (const row of due.slice(0, 4)) {
        if (closed) break;
        if (rows.get(row.key) === row && row.due && row.online && row.action) await read(row);
      }
    } finally {
      reading = false;
    }
  }

  async function read(row, depth = 0) {
    if (row.busy) return;
    row.busy = true;
    row.lastRead = ++order;
    const action = row.action;
    const source = row.source;
    const reply = await api.runtime.sendMessage({ type: "bridge_rpc", task_read: true, action,
      receipt_version: receiptVersion(row.receipt) }).catch(() => null);
    row.busy = false;
    if (closed || rows.get(row.key) !== row || row.relay?.pending || source !== row.source) return;
    const result = reply?.result;
    const job = result?.type === "job_updated" && result.job;
    if (action.kind === "get_job" && job?.node_id === action.node_id && job.command_id === action.command_id) {
      if (job.replaced_by_command_id) {
        noteReplacement(job.node_id, job.command_id, job.replaced_by_command_id, true);
        const nextId = resolveCommandId(job.node_id, job.command_id);
        row.trackedCommandId = nextId;
        row.action = { kind: "get_job", node_id: job.node_id, command_id: nextId };
        const cachedNext = jobs.get(jobKey(job.node_id, nextId));
        if (cachedNext) {
          acceptJob(row, cachedNext);
          row.due = Boolean(cachedNext.replaced_by_command_id);
        } else if (depth < 8 && nextId !== action.command_id) {
          row.job = null;
          row.due = true;
          render();
          await read(row, depth + 1);
          return;
        }
      } else {
        acceptJob(row, job);
      }
    } else if (row.relay && reply?.receipt_update) {
      row.readError = null;
      const receipt = reply.receipt_update.view;
      if (receipt) {
        if (receipt.published) row.action = null;
        row.job = receipt.job_command_id && !receipt.published
          ? jobs.get(jobKey(row.relay.target_node_id, receipt.job_command_id)) : null;
        row.receipt = receipt;
        if (reply.receipt_update.progress === "advanced") row.relay = { ...row.relay, error: null };
      }
    } else {
      row.readError = ERRORS[result?.code] ?? "查询未确认";
    }
    render();
  }

  function element(tag, className, text) {
    const node = doc.createElement(tag);
    node.className = className;
    if (text) node.textContent = text;
    return node;
  }

  function render() {
    const list = el("tasks-list");
    if (!list) return;
    const cards = [...rows.values()].map((row) => {
      let [status, tone, guidance] = row.relay ? relayStatus(row) : captureStatus(row);
      if (tone === "pending" && (!row.online || row.readError)) {
        status = "进度待核对";
        tone = "attention";
      }
      const ordinal = row.command && "第 " + row.command.ordinals.join("、") + " 项";
      const title = row.relay ? row.receipt?.display_name || "中转导入" : row.title || "浏览器导入 · " + ordinal;
      return { row, status, tone, ordinal, title, guidance };
    }).sort((a, b) => Number(b.tone === "pending") - Number(a.tone === "pending") || b.row.at - a.row.at);

    const active = cards.filter((c) => c.tone === "pending").length;
    const badge = el("tasks-badge");
    if (badge) {
      badge.hidden = !active;
      badge.textContent = String(active);
    }
    const mini = el("mini-job-bar");
    if (mini) mini.hidden = !cards.length;
    if (mini && cards.length) {
      const { title, status, row: { job } } = cards[0];
      el("mini-job-text").textContent = join(title, status, job?.percent != null && job.percent + "%",
        job?.speed_bps && formatBytes(job.speed_bps) + "/s");
      el("mini-job-fill").style.width = (job?.percent ?? 0) + "%";
    }
    const empty = el("tasks-empty");
    if (empty) {
      empty.hidden = Boolean(cards.length);
      empty.textContent = "暂无浏览器导入任务。";
    }
    list.setAttribute("aria-label", "浏览器导入任务");
    list.replaceChildren(...cards.map(card));
  }

  function card({ row, title, ordinal, status, tone, guidance }) {
    const { command, entry, job, relay, receipt } = row;
    const item = element("li", "task-card");
    const head = element("div", "task-head");
    const name = element("strong", "", title);
    name.style.overflowWrap = "anywhere";
    const pill = element("span", "status-badge", status);
    pill.dataset.tone = tone;
    const errorId = job?.progress?.error_id ?? command?.error_id;
    if (errorId) pill.title = "错误编号 " + errorId;
    head.append(name, pill);
    item.append(head);
    const detail = join(
      relay ? receipt?.display_name && "中转导入" : row.title && ordinal, row.node,
      !row.title && !receipt?.display_name && row.at && new Date(row.at).toLocaleString(),
      relay && receipt?.size_bytes && formatBytes(receipt.size_bytes),
      job && jobProgress(job, formatBytes), command?.error && ERRORS[command.error],
      job && command?.cancellation && CANCELLATIONS[command.cancellation],
      row.online ? row.readError : "目标节点未连接", guidance
    );
    if (detail) item.append(element("p", "detail", detail));
    if (activeJob(job) && tone === "pending") {
      const bar = element("progress", "task-progress");
      bar.max = 100;
      if (job.percent != null) bar.value = job.percent;
      bar.style.width = "100%";
      bar.setAttribute("aria-label", status);
      item.append(bar);
    }
    const actions = element("div", "task-actions");
    function button(label, handler, needsNode = true) {
      const btn = element("button", "small-btn", label);
      btn.type = "button";
      btn.disabled = needsNode && (!row.online || row.busy);
      btn.addEventListener("click", async () => {
        btn.disabled = true;
        try { await handler(); } finally { btn.disabled = false; }
      });
      actions.append(btn);
    }
    if (row.action) button(relay ? "刷新中转状态" : "查询原命令", () => read(row));
    if (entry?.checked && !entry.acknowledged && entry.commands.find((c) =>
      c.admission === "unknown" || c.cancellation === "unknown") === command) {
      button("保留未知记录，解除新提交限制", () =>
        api.runtime.sendMessage({ type: "capture_acknowledge_unknown", requestId: entry.request_id }), false);
    }
    if (job && !relay) {
      const act = async (job_action) => {
        const reply = await api.runtime.sendMessage({ type: "bridge_rpc", action: {
          kind: "job_action", node_id: job.node_id, command_id: job.command_id, job_action
        } });
        const updated = reply?.result?.type === "job_updated" ? reply.result.job : null;
        if (job_action === "retry" && updated && updated.node_id === job.node_id) {
          if (updated.command_id !== job.command_id) {
            noteReplacement(job.node_id, job.command_id, updated.command_id, true);
            const nextId = resolveCommandId(job.node_id, updated.command_id);
            row.trackedCommandId = nextId;
            row.action = { kind: "get_job", node_id: job.node_id, command_id: nextId };
          }
          acceptJob(row, updated);
          row.due = !terminalJob(updated) || Boolean(updated.replaced_by_command_id);
          render();
        }
        await refreshBridgeState();
      };
      if (job.can_pause) button("暂停", () => act("pause"));
      if (job.can_resume) button("继续", () => act("resume"));
      if (job.can_cancel) button("取消", () => act("cancel"));
      if (job.can_retry && !job.replaced_by_command_id && job.state !== "completed") button("重试", () => act("retry"));
      if (job.state === "completed" && job.local_date_type_path) {
        button("在 Finder 中定位", () => api.runtime.sendMessage({ type: "bridge_rpc",
          action: { kind: "locate_local_item", path: job.local_date_type_path } }));
      }
    }
    if (actions.children.length) item.append(actions);
    return item;
  }

  return { update, close() { closed = true; } };
}
