// The content script supplies only possible links in the current site. All
// identities are reconstructed in the worker by the packaged site adapter.
import { listSiteAdapters } from "./adapters/registry.js";

const MAX_BATCH = 32;
const MAX_MEDIA = 128;
const byteSize = (value) => new TextEncoder().encode(JSON.stringify(value)).length;
const safeId = (id) => typeof id === "string" && id && !/[\x00-\x1f\x7f-\x9f/?#=]/.test(id) && byteSize(id) <= 514;

export function captureTarget(state) {
  if (!state?.host_connected) return "";
  const nodes = state.nodes ?? [];
  const preferred = state.preferences?.capture_target_node_id;
  const selected = nodes.find((node) => node.node_id === preferred) ?? nodes.find((node) => node.online);
  return selected?.online ? selected.node_id : "";
}

export function sitePattern(pattern, url) {
  if (url.protocol !== "https:" || url.port || url.username || url.password) return false;
  const host = pattern.slice(8, -2);
  return host.startsWith("*.")
    ? url.hostname === host.slice(2) || url.hostname.endsWith(host.slice(1))
    : url.hostname === host;
}

function adapterFor(page) {
  return listSiteAdapters().find((a) => a.importStatus?.matches.some((p) => sitePattern(p, page)));
}

// A batch is scoped to one site and one capture target. Never let a returned
// position from a different response mark an unrelated work or attachment.
export async function lookupImports(rpc, target, provider, probes) {
  const action = { kind: "check_imports", target_node_id: target, provider, probes };
  if (byteSize(action) > 30000 && probes.length > 1) {
    const half = Math.ceil(probes.length / 2);
    const left = await lookupImports(rpc, target, provider, probes.slice(0, half));
    const right = await lookupImports(rpc, target, provider, probes.slice(half));
    return left && right ? [...left, ...right] : null;
  }
  const { result } = await rpc(action) ?? {};
  const matches = result?.matches;
  if (result?.type !== "import_status" || !Array.isArray(matches) || matches.length !== probes.length
      || !matches.every((m, i) => typeof m?.imported === "boolean" && Array.isArray(m.media)
        && (!m.media.length || m.imported) && m.media.every((id) => Number.isInteger(id)
          && id >= 0 && id < probes[i].media_ids.length))) return null;
  return matches;
}

// Only exact, same-work media evidence can mark individual assets. A gallery
// option is not a media ID and must not inherit a partial import.
export async function lookupDescriptor(rpc, target, descriptor, items, rawUrl) {
  const work = descriptor.workExternalId ?? descriptor.work_external_id;
  const page = new URL(rawUrl);
  const adapter = adapterFor(page);
  if (!adapter) return null;
  const provider = descriptor.provider.startsWith("trove.") ? descriptor.provider : "trove." + descriptor.provider;
  if (adapter.provider !== provider) return null;
  const identity = adapter.importStatus.identify(page);
  if (work && identity?.workId && work !== identity.workId) return null;
  const workId = work || identity?.workId || null;
  const source = identity?.sourceUrl ?? null;
  if (workId && !safeId(workId)) return null;

  // A feed can contain assets of different works, including identical short keys.
  const single = Boolean(workId || source);
  const groups = new Map(single ? [[workId, new Set()]] : []);
  for (const item of items) {
    const owner = item.workExternalId ?? workId;
    if (single ? owner !== workId : !safeId(owner)) continue;
    if (!groups.has(owner)) groups.set(owner, new Set());
    const ids = groups.get(owner);
    for (const entry of [item, ...(item.qualities ?? [])]) {
      for (const id of [entry.mediaExternalId ?? entry.media_external_id, entry.source_key ?? entry.sourceKey]) {
        if (id !== owner && safeId(id)) ids.add(id);
      }
    }
  }
  for (const link of [...(descriptor.relay?.requests ?? []), ...(descriptor.relay?.reusable_links ?? [])]) {
    const id = link.selected_key ?? link.source_key;
    if (single && safeId(id)) groups.get(workId).add(id);
  }
  if (!groups.size) return null;

  const probes = [];
  for (const [owner, ids] of groups) {
    const remaining = [...ids];
    do {
      const media = remaining.splice(0, MAX_MEDIA);
      while (byteSize(media) > 25000) remaining.unshift(media.pop());
      probes.push({ work_id: owner, source_url: source, media_ids: media });
    } while (remaining.length);
  }
  const byWork = new Map([...groups.keys()].map((key) => [key, new Set()]));
  let imported = false;
  while (probes.length) {
    const batch = [];
    let size = 0;
    while (batch.length < MAX_BATCH && probes.length && size + probes[0].media_ids.length <= MAX_MEDIA) {
      const probe = probes.shift();
      batch.push(probe);
      size += probe.media_ids.length;
    }
    const matches = await lookupImports(rpc, target, provider, batch);
    if (!matches) return null;
    for (const [i, hit] of matches.entries()) {
      const { work_id, media_ids } = batch[i];
      imported ||= single && hit.imported;
      for (const pos of hit.media) byWork.get(work_id).add(media_ids[pos]);
    }
  }
  return single ? { workId, imported, media: byWork.get(workId) }
    : { workId: null, imported: false, media: new Set(), byWork };
}

export function createPageImports(api, rpc, currentTarget, markTab) {
  const scripts = new Map();
  for (const { importStatus: rule } of listSiteAdapters()) {
    if (!rule) continue;
    if (!scripts.has(rule.script)) scripts.set(rule.script, new Set());
    for (const pattern of rule.matches) scripts.get(rule.script).add(pattern);
  }
  const prefix = "trove-imports-";
  const injected = new Map();
  let generation = 0;
  let pending = Promise.resolve();

  async function install() {
    if (!scripts.size || !api.scripting?.registerContentScripts || !api.permissions?.contains) return;
    const existing = (await api.scripting.getRegisteredContentScripts()).filter((s) => s.id.startsWith(prefix));
    const granted = (await api.permissions.getAll?.())?.origins ?? [];
    const configs = [];
    for (const [file, patterns] of scripts) {
      const matches = new Set();
      for (const pattern of patterns) {
        if (await api.permissions.contains({ origins: [pattern] })) matches.add(pattern);
        else for (const origin of granted) {
          // A grant for a single subdomain need not cover its wildcard.
          if (!origin.includes("*.") && /^https:\/\/[a-z0-9.-]+\/\*$/.test(origin)
              && sitePattern(pattern, new URL(origin))) matches.add(origin);
        }
      }
      if (matches.size) configs.push({
        id: prefix + configs.length, matches: [...matches].sort(), js: [file, "import-badges.js"],
        runAt: "document_idle", world: "ISOLATED", allFrames: false, persistAcrossSessions: false
      });
    }
    const obsolete = existing.filter((s) => !configs.some((c) => c.id === s.id));
    if (obsolete.length) await api.scripting.unregisterContentScripts({ ids: obsolete.map((s) => s.id) });
    for (const config of configs) {
      if (existing.some((s) => s.id === config.id)) await api.scripting.updateContentScripts([config]);
      else await api.scripting.registerContentScripts([config]);
      const tabs = await api.tabs.query({ url: config.matches });
      for (const tab of tabs) {
        if (tab.discarded || !tab.id || tab.status !== "complete") continue;
        // The idempotent script also covers tabs open before extension reload.
        await api.scripting.executeScript({
          target: { tabId: tab.id, frameIds: [0] }, files: config.js, world: "ISOLATED"
        }).catch(() => {});
      }
    }
  }

  function refresh() {
    generation++;
    for (const [tabId, documentId] of injected) {
      markTab(tabId, false);
      void api.tabs.sendMessage(tabId, { type: "refresh_import_badges" }, { documentId })
        .catch(() => { if (injected.get(tabId) === documentId) injected.delete(tabId); });
    }
  }
  const sync = () => { pending = pending.then(install).catch(() => {}); return pending; };
  if (!scripts.size) return { sync, refresh, read };
  api.permissions?.onAdded?.addListener(sync);
  api.permissions?.onRemoved?.addListener(() => { refresh(); void sync(); });
  api.tabs?.onRemoved?.addListener((id) => injected.delete(id));
  api.tabs?.onUpdated?.addListener((id, change) => {
    if (change.status === "loading") injected.delete(id);
  });

  async function read(sender, entries) {
    const empty = { imported: [] };
    if (sender?.id !== api.runtime.id || !Number.isInteger(sender.tab?.id) || sender.frameId !== 0
        || !sender.documentId || !Array.isArray(entries) || !entries.length || entries.length > MAX_BATCH) return empty;
    const gen = generation;
    const tabId = sender.tab.id;
    const page = new URL(sender.tab.url);
    const adapter = adapterFor(page);
    if (!adapter || sender.origin !== page.origin || new URL(sender.url).origin !== page.origin
        || !await api.permissions.contains({ origins: [page.origin + "/*"] })) return empty;
    if (gen !== generation) return empty;
    injected.set(tabId, sender.documentId);
    const target = currentTarget();
    if (!target) return empty;
    const mapped = [];
    for (const [i, entry] of entries.entries()) {
      if (typeof entry?.href !== "string" || entry.href.length > 2048 || !URL.canParse(entry.href)) continue;
      const url = new URL(entry.href);
      if (!adapter.importStatus.matches.some((p) => sitePattern(p, url))) continue;
      const key = adapter.importStatus.identify(url, entry.postId);
      if (!key || (key.workId && !safeId(key.workId))) continue;
      const detail = entry.detail === true;
      if (detail) {
        const current = adapter.importStatus.identify(page, entry.postId);
        if (!current || key.workId !== current.workId || key.sourceUrl !== current.sourceUrl) continue;
      }
      mapped.push({ i, detail, probe: { work_id: key.workId ?? null, source_url: key.sourceUrl ?? null, media_ids: [] } });
    }
    if (!mapped.length) return empty;
    const hits = await lookupImports(rpc, target, adapter.provider, mapped.map((m) => m.probe));
    const current = await api.tabs.get(tabId);
    if (generation !== gen || currentTarget() !== target || injected.get(tabId) !== sender.documentId
        || current.url !== page.href) return empty;
    const detail = mapped.findIndex((m) => m.detail);
    if (detail >= 0) markTab(tabId, hits?.[detail]?.imported === true);
    return { imported: mapped.filter((_, i) => hits?.[i]?.imported).map((m) => m.i) };
  }

  return { sync, refresh, read };
}
