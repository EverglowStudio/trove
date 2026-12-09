// Generic page metadata extractor (canonical URL, JSON-LD, OpenGraph, Twitter Card, DOM)
// and DOM media scanner. Contains zero site-specific logic.

/**
 * Pure, testable page metadata extractor operating on a DOM-like `document` object.
 * Extracts `title`, `author`, `summary`, `published_at`, `tags`, and `canonical_url`.
 */
export function extractPageMetadataFromDocument(doc, locationHref) {
  const cleanSingleLine = (value, max = 512) => {
    if (typeof value !== "string") return null;
    const text = value.replace(/[\u0000-\u001f\u007f-\u009f]+/g, " ").replace(/\s+/g, " ").trim();
    return text ? Array.from(text).slice(0, max).join("") : null;
  };
  const cleanMultiline = (value, max = 4096) => {
    if (typeof value !== "string") return null;
    const text = value.replace(/[\u0000-\u0008\u000b-\u001f\u007f-\u009f]/g, "").trim();
    return text ? Array.from(text).slice(0, max).join("") : null;
  };
  const normalizeHttpUrl = (raw) => {
    if (typeof raw !== "string" || !raw.trim()) return null;
    try {
      const url = new URL(raw.trim(), locationHref);
      if (!["http:", "https:"].includes(url.protocol) || url.username || url.password) return null;
      url.hash = "";
      return url.href;
    } catch {
      return null;
    }
  };
  const getMeta = (selectors) => {
    for (const selector of selectors) {
      const el = doc.querySelector?.(selector);
      const content = el?.getAttribute?.("content") ?? el?.getAttribute?.("href") ?? el?.getAttribute?.("datetime");
      if (typeof content === "string" && content.trim()) return content.trim();
    }
    return null;
  };

  // Parse JSON-LD blocks safely (bounded to avoid large scripts).
  const ldNodes = [];
  const scripts = [...(doc.querySelectorAll?.('script[type="application/ld+json"]') ?? [])];
  for (const script of scripts.slice(0, 16)) {
    const raw = script.textContent;
    if (typeof raw !== "string" || raw.length === 0 || raw.length > 256 * 1024) continue;
    try {
      const parsed = JSON.parse(raw);
      const queue = Array.isArray(parsed) ? [...parsed] : [parsed];
      while (queue.length && ldNodes.length < 32) {
        const node = queue.shift();
        if (!node || typeof node !== "object") continue;
        if (Array.isArray(node["@graph"])) {
          queue.push(...node["@graph"]);
        } else {
          ldNodes.push(node);
        }
      }
    } catch { /* Ignore malformed JSON-LD blocks. */ }
  }

  const ldFirstString = (keys) => {
    for (const node of ldNodes) {
      for (const key of keys) {
        const val = node[key];
        if (typeof val === "string" && val.trim()) return val.trim();
      }
    }
    return null;
  };

  const ldAuthor = () => {
    for (const node of ldNodes) {
      const author = node.author ?? node.creator;
      if (!author) continue;
      if (typeof author === "string" && author.trim()) return author.trim();
      if (Array.isArray(author)) {
        for (const entry of author) {
          if (typeof entry === "string" && entry.trim()) return entry.trim();
          if (typeof entry?.name === "string" && entry.name.trim()) return entry.name.trim();
        }
      } else if (typeof author?.name === "string" && author.name.trim()) {
        return author.name.trim();
      }
    }
    return null;
  };

  const tagSet = new Set();
  const pushTag = (raw) => {
    const cleaned = cleanSingleLine(raw, 128);
    if (!cleaned || tagSet.size >= 64) return;
    tagSet.add(cleaned);
  };
  for (const node of ldNodes) {
    const kw = node.keywords;
    if (typeof kw === "string") kw.split(/[,;]/).forEach(pushTag);
    else if (Array.isArray(kw)) kw.forEach((v) => { if (typeof v === "string") pushTag(v); });
  }
  const metaKeywords = getMeta(['meta[name="keywords"]']);
  if (metaKeywords) metaKeywords.split(/[,;]/).forEach(pushTag);
  for (const tagMeta of [...(doc.querySelectorAll?.('meta[property="article:tag"], meta[property="og:video:tag"]') ?? [])]) {
    pushTag(tagMeta.getAttribute?.("content"));
  }

  const canonicalRaw = getMeta(['link[rel="canonical"]', 'meta[property="og:url"]']) ?? locationHref;
  const canonicalUrl = normalizeHttpUrl(canonicalRaw);

  const title = cleanSingleLine(
    ldFirstString(["headline", "name"])
      ?? getMeta(['meta[property="og:title"]', 'meta[name="twitter:title"]'])
      ?? doc.title,
    1024
  );

  const author = cleanSingleLine(
    ldAuthor()
      ?? getMeta(['meta[name="author"]', 'meta[property="article:author"]', 'meta[name="twitter:creator"]']),
    512
  );

  const summary = cleanMultiline(
    ldFirstString(["description", "articleBody"])
      ?? getMeta(['meta[property="og:description"]', 'meta[name="twitter:description"]', 'meta[name="description"]']),
    4096
  );

  const publishedRaw = ldFirstString(["datePublished", "uploadDate", "dateCreated"])
    ?? getMeta(['meta[property="article:published_time"]', 'meta[property="og:updated_time"]', "time[datetime]"]);
  const publishedAt = typeof publishedRaw === "string"
    && /^[\x21-\x7e]{4,64}$/.test(publishedRaw.trim()) ? publishedRaw.trim() : null;

  const metadata = {};
  if (title) metadata.title = title;
  if (author) metadata.author = author;
  if (summary) metadata.summary = summary;
  if (publishedAt) metadata.published_at = publishedAt;
  if (tagSet.size > 0) metadata.tags = [...tagSet];
  if (canonicalUrl) metadata.canonical_url = canonicalUrl;
  return metadata;
}

/**
 * Zero-closure page scanner safe for `chrome.scripting.executeScript({ func })`.
 * Collects rich generic page metadata plus DOM images, videos, and audio with
 * dimensions, duration, MIME hints, and playback state.
 */
export function extractGenericPageSnapshot() {
  const cleanSingle = (value, limit) => {
    if (typeof value !== "string") return "";
    return Array.from(value.replace(/[\u0000-\u001f\u007f-\u009f]+/g, " ").replace(/\s+/g, " ").trim())
      .slice(0, limit).join("");
  };
  const cleanMulti = (value, limit) => {
    if (typeof value !== "string") return "";
    return Array.from(value.replace(/[\u0000-\u0008\u000b-\u001f\u007f-\u009f]/g, "").trim())
      .slice(0, limit).join("");
  };
  const normalizeUrl = (raw) => {
    if (typeof raw !== "string" || !raw.trim() || raw.length > 16 * 1024) return null;
    try {
      const url = new URL(raw.trim(), document.baseURI);
      if (!["http:", "https:"].includes(url.protocol) || url.username || url.password) return null;
      url.hash = "";
      return url.href;
    } catch { return null; }
  };
  const getMeta = (selectors) => {
    for (const selector of selectors) {
      const el = document.querySelector(selector);
      const val = el?.getAttribute("content") || el?.getAttribute("href") || el?.getAttribute("datetime");
      if (val && val.trim()) return val.trim();
    }
    return null;
  };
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

  // 1. Metadata extraction (JSON-LD + OpenGraph + Twitter Card + DOM)
  const ldNodes = [];
  for (const script of [...document.querySelectorAll('script[type="application/ld+json"]')].slice(0, 16)) {
    const raw = script.textContent || "";
    if (!raw || raw.length > 256 * 1024) continue;
    try {
      const parsed = JSON.parse(raw);
      const queue = Array.isArray(parsed) ? [...parsed] : [parsed];
      while (queue.length && ldNodes.length < 32) {
        const node = queue.shift();
        if (!node || typeof node !== "object") continue;
        if (Array.isArray(node["@graph"])) queue.push(...node["@graph"]);
        else ldNodes.push(node);
      }
    } catch { /* ignore invalid JSON-LD */ }
  }
  const ldStr = (keys) => {
    for (const node of ldNodes) {
      for (const k of keys) {
        if (typeof node[k] === "string" && node[k].trim()) return node[k].trim();
      }
    }
    return null;
  };
  let ldAuthor = null;
  for (const node of ldNodes) {
    const a = node.author || node.creator;
    if (!a) continue;
    if (typeof a === "string" && a.trim()) { ldAuthor = a.trim(); break; }
    if (Array.isArray(a)) {
      const first = a.find((e) => (typeof e === "string" && e.trim()) || (typeof e?.name === "string" && e.name.trim()));
      if (first) { ldAuthor = typeof first === "string" ? first.trim() : first.name.trim(); break; }
    } else if (typeof a?.name === "string" && a.name.trim()) { ldAuthor = a.name.trim(); break; }
  }
  const tagSet = new Set();
  const addTag = (raw) => {
    const t = cleanSingle(raw, 128);
    if (t && tagSet.size < 64) tagSet.add(t);
  };
  for (const node of ldNodes) {
    if (typeof node.keywords === "string") node.keywords.split(/[,;]/).forEach(addTag);
    else if (Array.isArray(node.keywords)) node.keywords.forEach((v) => { if (typeof v === "string") addTag(v); });
  }
  const kwMeta = getMeta(['meta[name="keywords"]']);
  if (kwMeta) kwMeta.split(/[,;]/).forEach(addTag);
  for (const el of document.querySelectorAll('meta[property="article:tag"], meta[property="og:video:tag"]')) {
    addTag(el.getAttribute("content"));
  }

  const pageMetadata = {};
  const metaTitle = cleanSingle(ldStr(["headline", "name"]) || getMeta(['meta[property="og:title"]', 'meta[name="twitter:title"]']) || document.title, 1024);
  if (metaTitle) pageMetadata.title = metaTitle;
  const metaAuthor = cleanSingle(ldAuthor || getMeta(['meta[name="author"]', 'meta[property="article:author"]', 'meta[name="twitter:creator"]']), 512);
  if (metaAuthor) pageMetadata.author = metaAuthor;
  const metaSummary = cleanMulti(ldStr(["description", "articleBody"]) || getMeta(['meta[property="og:description"]', 'meta[name="twitter:description"]', 'meta[name="description"]']), 4096);
  if (metaSummary) pageMetadata.summary = metaSummary;
  const pubRaw = ldStr(["datePublished", "uploadDate", "dateCreated"]) || getMeta(['meta[property="article:published_time"]', "time[datetime]"]);
  if (pubRaw && /^[\x21-\x7e]{4,64}$/.test(pubRaw.trim())) pageMetadata.published_at = pubRaw.trim();
  if (tagSet.size > 0) pageMetadata.tags = [...tagSet];
  const canonicalUrl = normalizeUrl(getMeta(['link[rel="canonical"]', 'meta[property="og:url"]']) || location.href);
  if (canonicalUrl) pageMetadata.canonical_url = canonicalUrl;

  // 2. DOM media scan (images, videos, audio + <source> children + active <video> metadata)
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
      return seg ? cleanSingle(decodeURIComponent(seg), 120) : `${info.kind}-${items.length + 1}`;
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

  const walker = document.createTreeWalker(document.documentElement, NodeFilter.SHOW_ELEMENT);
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
    url: location.href,
    title: cleanSingle(document.title, 240) || "Captured page",
    user_agent: navigator.userAgent,
    page_metadata: pageMetadata,
    media: items.map((item) => ({ url: item.url, display_name: item.displayName })),
    items,
    activeVideos
  };
}
