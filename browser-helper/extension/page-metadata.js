// Generic page metadata extractor (canonical URL, JSON-LD, OpenGraph, Twitter Card, DOM)
// and DOM media scanner. Contains zero site-specific logic.

// The browser serializes only the injected function. The document entry point
// uses the same parser so tests and live capture share one set of rules.
export function extractPageMetadataFromDocument(doc, locationHref) {
  return extractGenericPageSnapshot(doc, locationHref, true);
}

export function extractGenericPageSnapshot(doc = document, locationHref = location.href, metadataOnly = false) {
  const encoder = new TextEncoder();
  const bounded = (value, limit) => {
    const bytes = encoder.encode(value.slice(0, limit));
    if (bytes.length <= limit) return value.slice(0, limit).trim();
    return new TextDecoder().decode(bytes.subarray(0, limit), { stream: true }).trim();
  };
  const cleanSingle = (value, limit) => typeof value === "string"
    ? bounded(value.replace(/[\u0000-\u001f\u007f-\u009f]+/g, " ").replace(/\s+/g, " ").trim(), limit)
    : "";
  const cleanMulti = (value, limit) => typeof value === "string"
    ? bounded(value.replace(/\r\n?/g, "\n").replace(/[\u0000-\u0008\u000b-\u001f\u007f-\u009f]/g, "").trim(), limit)
    : "";
  const normalizeUrl = (raw) => {
    if (typeof raw !== "string" || !raw.trim() || raw.length > 16 * 1024) return null;
    try {
      const url = new URL(raw.trim(), doc.baseURI || locationHref);
      if (!["http:", "https:"].includes(url.protocol) || url.username || url.password) return null;
      url.hash = "";
      return url.href.length <= 16 * 1024 ? url.href : null;
    } catch { return null; }
  };
  const getMeta = (selectors) => {
    for (const selector of selectors) {
      const el = doc.querySelector?.(selector);
      const val = el?.getAttribute?.("content") || el?.getAttribute?.("href") || el?.getAttribute?.("datetime");
      if (val?.trim()) return val.trim();
    }
    return null;
  };
  const textOf = (selector) => doc.querySelector?.(selector)?.textContent?.trim() || null;
  const guessMime = (href, kind) => {
    const path = new URL(href).pathname.toLowerCase();
    if (path.endsWith(".mp4") || path.endsWith(".m4v")) return "video/mp4";
    if (path.endsWith(".webm")) return kind === "audio" ? "audio/webm" : "video/webm";
    if (path.endsWith(".mov")) return "video/quicktime";
    if (path.endsWith(".m3u8")) return "application/vnd.apple.mpegurl";
    if (path.endsWith(".mp3")) return "audio/mpeg";
    if (path.endsWith(".m4a")) return "audio/mp4";
    if (path.endsWith(".flac")) return "audio/flac";
    if (path.endsWith(".ogg") || path.endsWith(".opus")) return "audio/ogg";
    if (path.endsWith(".wav")) return "audio/wav";
    if (path.endsWith(".png")) return "image/png";
    if (path.endsWith(".webp")) return "image/webp";
    if (path.endsWith(".gif")) return "image/gif";
    if (path.endsWith(".avif")) return "image/avif";
    if (path.endsWith(".jpg") || path.endsWith(".jpeg")) return "image/jpeg";
    return kind === "video" ? "video/mp4" : kind === "audio" ? "audio/mpeg" : "image/jpeg";
  };

  // Prefer the main work over navigation, site branding, and author records.
  const pool = [];
  const main = new Set();
  const asList = (value) => Array.isArray(value) ? value.slice(0, 64) : [value];
  const scripts = doc.querySelectorAll?.('script[type="application/ld+json"]') ?? [];
  for (let i = 0; i < Math.min(16, scripts.length) && pool.length < 64; i++) {
    const raw = scripts[i].textContent;
    if (!raw || raw.length > 256 * 1024) continue;
    try {
      const queue = asList(JSON.parse(raw));
      for (let j = 0; j < Math.min(128, queue.length) && pool.length < 64; j++) {
        const node = queue[j];
        if (!node || typeof node !== "object") continue;
        if (node["@graph"]) queue.push(...asList(node["@graph"]));
        for (const entity of asList(node.mainEntity)) {
          if (!entity) continue;
          main.add(entity["@id"] || entity);
          if (typeof entity === "object") queue.push(entity);
        }
        // A reference can precede its full entity in a later script block.
        if (node["@id"] && Object.keys(node).every((key) => key === "@id" || key === "@type")) continue;
        if (!node["@graph"] || node["@type"]) pool.push(node);
      }
    } catch { /* Malformed blocks do not invalidate other metadata. */ }
  }
  const refs = new Map(pool.filter((n) => n["@id"] && (n.name || n.headline)).map((n) => [n["@id"], n]));
  const rank = (node) => {
    const types = asList(node["@type"]);
    if (types.some((t) => /^(WebSite|BreadcrumbList|SiteNavigationElement|Organization|Person|ItemList)$/i.test(t))) return 0;
    if (main.has(node["@id"] || node)) return 4;
    if (types.some((t) => /Article|Posting|CreativeWork|VideoObject|ImageObject|AudioObject|Movie|MusicRecording|Photograph|VisualArtwork|Book|Product/i.test(t))) return 3;
    return types.includes("WebPage") ? 2 : 1;
  };
  const nodes = pool.filter(rank).sort((a, b) => rank(b) - rank(a));
  const work = nodes[0];
  const ldNodes = [work, ...nodes.slice(1).filter((n) => asList(n["@type"]).includes("WebPage"))].filter(Boolean);
  const ldStr = (keys) => {
    for (const node of ldNodes) {
      for (const key of keys) {
        if (typeof node[key] === "string" && node[key].trim()) return node[key].trim();
      }
    }
    return null;
  };
  const author = ldNodes.flatMap((n) => asList(n.author ?? n.creator ?? n.artist))
    .map((a) => refs.get(a?.["@id"] || a)?.name ?? a?.name ?? a)
    .find((name) => typeof name === "string" && name.trim() && !/^(?:https?:|#|\/)/i.test(name.trim()));
  const tagSet = new Set();
  const addTag = (raw) => {
    const tag = cleanSingle(raw, 128);
    if (tag && tagSet.size < 64) tagSet.add(tag);
  };
  for (const node of ldNodes) {
    for (const raw of [node.keywords, node.genre, node.articleSection]) {
      if (typeof raw === "string") raw.split(/[,;，、]/).forEach(addTag);
      else if (Array.isArray(raw)) raw.slice(0, 64).forEach(addTag);
    }
  }
  getMeta(['meta[name="keywords"]'])?.split(/[,;，、]/).forEach(addTag);
  for (const el of doc.querySelectorAll?.('meta[property="article:tag"], meta[property="og:video:tag"]') ?? []) {
    addTag(el.getAttribute("content"));
  }
  for (const el of doc.querySelectorAll?.('meta[property="video:tag"], article a[rel~="tag"], main a[rel~="tag"]') ?? []) {
    addTag(el.getAttribute("content") || el.textContent);
    if (tagSet.size >= 64) break;
  }
  const pageMetadata = {};
  const title = cleanSingle(ldStr(["headline", "name"])
    || getMeta(['meta[property="og:title"]', 'meta[name="twitter:title"]', 'meta[itemprop="name"]'])
    || textOf("article h1, main h1, h1") || doc.title, 1024);
  if (title) pageMetadata.title = title;
  const authorName = cleanSingle(author || textOf('[itemprop="author"] [itemprop="name"], [rel~="author"]')
    || getMeta(['meta[name="author"]', 'meta[name="twitter:creator"]', 'meta[property="article:author"]']), 512);
  if (authorName && !/^https?:/i.test(authorName)) pageMetadata.author = authorName;
  const summary = cleanMulti(ldStr(["description", "articleBody", "abstract"])
    || getMeta(['meta[property="og:description"]', 'meta[name="twitter:description"]', 'meta[name="description"]'])
    || textOf('article [itemprop="description"], main [itemprop="description"]'), 4096);
  if (summary) pageMetadata.summary = summary;
  const published = ldStr(["datePublished", "uploadDate", "dateCreated"])
    || getMeta(['meta[property="article:published_time"]', 'meta[property="video:release_date"]',
      '[itemprop="datePublished"]', '[itemprop="uploadDate"]', "article time[datetime]", "time[datetime]"]);
  if (published && /^[\x21-\x7e]{4,64}$/.test(published.trim())) pageMetadata.published_at = published.trim();
  if (tagSet.size) pageMetadata.tags = [...tagSet];
  const page = normalizeUrl(locationHref);
  if (page) {
    const hinted = normalizeUrl(getMeta(['link[rel="canonical"]', 'meta[property="og:url"]']) || ldStr(["url"]));
    pageMetadata.canonical_url = hinted && new URL(hinted).origin === new URL(page).origin ? hinted : page;
  }
  if (metadataOnly) return pageMetadata;

  // DOM media scan (images, videos, audio + <source> children + active <video> metadata)
  const items = [];
  const activeVideos = [];
  const seen = new Set();
  let budget = 0;
  const pushItem = (rawUrl, info) => {
    if (items.length >= 128) return;
    const href = normalizeUrl(rawUrl);
    if (!href || seen.has(href)) return;
    const isHls = new URL(href).pathname.toLowerCase().endsWith(".m3u8");
    const isDash = new URL(href).pathname.toLowerCase().endsWith(".mpd");
    if (isDash) return;
    budget += new TextEncoder().encode(href).length;
    if (budget > 200 * 1024) return;
    seen.add(href);
    const fallbackName = (() => {
      const seg = new URL(href).pathname.split("/").filter(Boolean).pop();
      if (!seg) return `${info.kind}-${items.length + 1}`;
      try { return cleanSingle(decodeURIComponent(seg), 120); }
      catch { return cleanSingle(seg, 120); }
    })();
    const entry = {
      id: `dom-${items.length + 1}`,
      url: href,
      previewUrl: info.kind === "image" || !isHls ? href : undefined,
      displayName: cleanSingle(info.displayName, 120) || fallbackName || `${info.kind}-${items.length + 1}`,
      kind: info.kind,
      mimeType: info.mimeType || guessMime(href, info.kind),
      width: info.width || undefined,
      height: info.height || undefined,
      durationMs: info.durationMs || undefined,
      sourceKind: isHls ? "hls_manifest" : info.sourceKind,
      sourceKey: null,
      index: items.length
    };
    if (info.posterUrl) entry.posterUrl = info.posterUrl;
    items.push(entry);
  };

  const walker = doc.createTreeWalker(doc.documentElement, NodeFilter.SHOW_ELEMENT);
  for (let count = 0; count < 4096 && (items.length < 128 || activeVideos.length < 16); count++) {
    const node = walker.nextNode();
    if (!node) break;
    const tag = node.tagName;
    if (tag === "IMG") {
      const raw = node.currentSrc || node.src || node.getAttribute("data-src") || node.getAttribute("data-original");
      if (!raw) continue;
      const width = Number(node.naturalWidth || node.getAttribute("width")) || 0;
      const height = Number(node.naturalHeight || node.getAttribute("height")) || 0;
      pushItem(raw, {
        kind: "image",
        displayName: node.getAttribute("alt") || node.getAttribute("title") || "",
        width,
        height,
        sourceKind: "dom"
      });
    } else if (tag === "VIDEO" || tag === "AUDIO") {
      const kind = tag === "VIDEO" ? "video" : "audio";
      const playing = !node.paused && !node.ended && node.readyState >= 2;
      const durationMs = Number.isFinite(node.duration) && node.duration > 0 ? Math.round(node.duration * 1000) : 0;
      const width = tag === "VIDEO" ? (Number(node.videoWidth || node.getAttribute("width")) || 0) : 0;
      const height = tag === "VIDEO" ? (Number(node.videoHeight || node.getAttribute("height")) || 0) : 0;
      const posterUrl = tag === "VIDEO"
        ? (normalizeUrl(node.poster || node.getAttribute("poster")) || null)
        : null;
      if (tag === "VIDEO" && activeVideos.length < 16
          && (posterUrl || width > 0 || height > 0 || durationMs > 0 || playing)) {
        activeVideos.push({
          posterUrl,
          width: width > 0 ? width : null,
          height: height > 0 ? height : null,
          durationMs: durationMs > 0 ? durationMs : null,
          playing: Boolean(playing)
        });
      }
      const direct = node.currentSrc || node.src;
      if (direct) {
        pushItem(direct, {
          kind,
          displayName: node.getAttribute("title") || node.getAttribute("aria-label") || "",
          posterUrl: posterUrl || undefined,
          width,
          height,
          durationMs,
          sourceKind: playing ? "active_playback" : "dom"
        });
      }
      for (const source of node.querySelectorAll("source[src]")) {
        pushItem(source.src, {
          kind,
          displayName: node.getAttribute("title") || source.getAttribute("label") || "",
          mimeType: source.getAttribute("type") || undefined,
          posterUrl: posterUrl || undefined,
          width,
          height,
          durationMs,
          sourceKind: playing ? "active_playback" : "dom"
        });
      }
    }
  }

  return {
    url: locationHref,
    title: cleanSingle(doc.title, 240) || "Captured page",
    user_agent: navigator.userAgent,
    page_metadata: pageMetadata,
    media: items.map((item) => ({ url: item.url, display_name: item.displayName })),
    items,
    activeVideos
  };
}
