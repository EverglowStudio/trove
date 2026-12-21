import assert from "node:assert/strict";
import test from "node:test";
import { extractPageMetadataFromDocument, extractGenericPageSnapshot } from "../page-metadata.js";
import { collectDeepSearchSources } from "../page-capture.js";
import {
  desensitizeUrl,
  normalizePageUrl,
  sanitizePassiveObservation,
  classifyMediaFromHeaders,
  deduplicateMediaItems,
  updateTabBadge,
  MediaSniffer,
  SNIFFER_SESSION_KEY,
  parseHlsPlaylist,
  isAllowedHlsProbeUrl,
  extractDeepSearchCandidates,
  MAX_HLS_PLAYLIST_BYTES,
  MAX_DEEP_SEARCH_CANDIDATES
} from "../sniffer.js";

test("extractPageMetadataFromDocument combines JSON-LD, OpenGraph, Twitter Card, and DOM tags cleanly", () => {
  const metas = {
    'link[rel="canonical"]': { attrs: { href: "/articles/42#section" } },
    'meta[property="og:title"]': { attrs: { content: "OG Fallback Title" } },
    'meta[name="keywords"]': { attrs: { content: "rust, media, rust" } },
    'meta[name="description"]': { attrs: { content: "Meta description fallback" } }
  };
  const ldScript = {
    textContent: JSON.stringify({
      "@graph": [
        {
          "@type": "Article",
          headline: "  Generic Article   Headline ",
          author: { name: "Ada Lovelace" },
          description: "Line one\nLine two",
          datePublished: "2026-12-01T12:00:00Z",
          keywords: ["archive", "media"]
        }
      ]
    })
  };
  const articleTags = [
    { getAttribute: () => "showcase" }
  ];
  const fakeDoc = {
    title: "Raw Document Title",
    querySelector(selector) {
      const hit = metas[selector];
      return hit ? { getAttribute: (k) => hit.attrs[k] ?? null } : null;
    },
    querySelectorAll(selector) {
      if (selector === 'script[type="application/ld+json"]') return [ldScript];
      if (selector === 'meta[property="article:tag"], meta[property="og:video:tag"]') return articleTags;
      return [];
    }
  };

  const meta = extractPageMetadataFromDocument(fakeDoc, "https://blog.example/articles/42?utm=1");
  assert.deepEqual(meta, {
    title: "Generic Article Headline",
    author: "Ada Lovelace",
    summary: "Line one\nLine two",
    published_at: "2026-12-01T12:00:00Z",
    tags: ["archive", "media", "rust", "showcase"],
    canonical_url: "https://blog.example/articles/42"
  });
});

test("desensitizeUrl strips credentials, fragments, and ALL query values including arbitrary tickets", () => {
  const safe = desensitizeUrl("https://user:pass@cdn.example/video.mp4?quality=1080&ticket=opaque999&X-Amz-Signature=deadbeef#access_token=fragsecret");
  assert.equal(safe.includes("user:pass"), false);
  assert.equal(safe.includes("1080"), false);
  assert.equal(safe.includes("opaque999"), false);
  assert.equal(safe.includes("deadbeef"), false);
  assert.equal(safe.includes("fragsecret"), false);
  assert.equal(safe.includes("#"), false);
  assert.equal(safe, "https://cdn.example/video.mp4?quality=***&ticket=***&X-Amz-Signature=***");
});

test("classifyMediaFromHeaders classifies video/audio/image/HLS and skips tiny icons & DASH", () => {
  const video = classifyMediaFromHeaders("https://cdn.example/clip.mp4", [
    { name: "Content-Type", value: "video/mp4" },
    { name: "Content-Length", value: "2048000" }
  ], "media");
  assert.equal(video.kind, "video");
  assert.equal(video.sourceKind, "direct_file");
  assert.equal(video.sizeBytes, 2048000);

  const hls = classifyMediaFromHeaders("https://cdn.example/stream/master.m3u8", [
    { name: "Content-Type", value: "application/vnd.apple.mpegurl" }
  ], "xmlhttprequest");
  assert.equal(hls.kind, "video");
  assert.equal(hls.sourceKind, "hls_manifest");
  assert.equal(hls.previewUrl, undefined);

  // Tiny < 8 KiB images and SVG/ico icons are ignored.
  assert.equal(classifyMediaFromHeaders("https://cdn.example/icon.png", [
    { name: "Content-Type", value: "image/png" },
    { name: "Content-Length", value: "1024" }
  ], "image"), null);
  assert.equal(classifyMediaFromHeaders("https://cdn.example/logo.svg", [
    { name: "Content-Type", value: "image/svg+xml" }
  ], "image"), null);
  assert.equal(classifyMediaFromHeaders("https://cdn.example/manifest.mpd", [], "media"), null);
});

test("deduplicateMediaItems merges richer fields and respects minImageDimension", () => {
  const deduped = deduplicateMediaItems([
    { id: "dom-1", url: "https://cdn.example/pic.jpg#frag", kind: "image", displayName: "image-1", width: 1200, height: 800, sourceKind: "dom" },
    { id: "net-1", url: "https://cdn.example/pic.jpg", kind: "image", displayName: "pic.jpg", sizeBytes: 420_000, mimeType: "image/jpeg", sourceKind: "direct_file" },
    { id: "dom-2", url: "https://cdn.example/avatar.jpg", kind: "image", displayName: "avatar", width: 64, height: 64, sourceKind: "dom" }
  ], { minImageDimension: 200 });

  assert.equal(deduped.length, 1);
  assert.equal(deduped[0].url, "https://cdn.example/pic.jpg");
  assert.equal(deduped[0].width, 1200);
  assert.equal(deduped[0].sizeBytes, 420_000);
  assert.equal(deduped[0].sourceKind, "direct_file");
  assert.equal(deduped[0].displayName, "pic.jpg");
});

test("MediaSniffer tracks per-tab media & observations, updates badge, and clears on navigation", () => {
  const badgeUpdates = [];
  const listeners = {};
  const fakeApi = {
    action: {
      setBadgeText: (args) => { badgeUpdates.push(["text", args]); },
      setBadgeBackgroundColor: (args) => { badgeUpdates.push(["color", args]); }
    },
    webRequest: {
      onHeadersReceived: { addListener: (fn) => { listeners.headers = fn; } }
    },
    tabs: {
      onRemoved: { addListener: (fn) => { listeners.removed = fn; } },
      onUpdated: { addListener: (fn) => { listeners.updated = fn; } }
    }
  };

  const sniffer = new MediaSniffer(fakeApi);
  sniffer.install();

  listeners.headers({
    tabId: 12,
    statusCode: 200,
    url: "https://cdn.example/demo.mp4",
    type: "media",
    responseHeaders: [{ name: "content-type", value: "video/mp4" }, { name: "content-length", value: "500000" }]
  });
  assert.equal(sniffer.getMedia(12).length, 1);
  assert.deepEqual(badgeUpdates.at(-2), ["text", { tabId: 12, text: "1" }]);

  // Same-URL reload (status: "loading" without url) and SPA URL change both clear stale entries!
  sniffer.recordObservation(12, "site-alpha", {
    work_id: "w1",
    cookies: "session=secret",
    headers: { authorization: "Bearer raw" },
    assets: [
      { asset_id: "p0", url: "https://cdn.example/p0.jpg", kind: "image" },
      { asset_id: "p1", url: "https://cdn.example/p1.jpg", kind: "image" },
      { asset_id: "p2", url: "https://cdn.example/p2.jpg", kind: "image" }
    ]
  }, { url: "https://site.example/work/1", documentId: "doc-1" });
  const obs = sniffer.getObservations(12, { url: "https://site.example/work/1", documentId: "doc-1" });
  assert.equal(obs.length, 1);
  // Secrets stripped by allowlist sanitizer!
  assert.equal(obs[0].snapshot.cookies, undefined);
  assert.equal(obs[0].snapshot.headers, undefined);
  assert.deepEqual(badgeUpdates.at(-2), ["text", { tabId: 12, text: "3" }]);

  // Document mismatch filters out stale observations & ignores late responses from old doc.
  assert.equal(sniffer.getObservations(12, { url: "https://site.example/work/1", documentId: "doc-2" }).length, 0);
  listeners.headers({
    tabId: 12,
    statusCode: 200,
    documentId: "old-doc",
    url: "https://cdn.example/stale.mp4",
    type: "media",
    responseHeaders: [{ name: "content-type", value: "video/mp4" }]
  });
  assert.equal(sniffer.getMedia(12).some((m) => m.url.includes("stale.mp4")), false);

  // Same-URL reload without `url` field clears stale cache & badge.
  listeners.updated(12, { status: "loading" }, { url: "https://site.example/work/1" });
  assert.equal(sniffer.getMedia(12).length, 0);
  assert.equal(sniffer.getObservations(12).length, 0);
  assert.deepEqual(badgeUpdates.at(-1), ["text", { tabId: 12, text: "" }]);

  // SPA pushState URL change (without status: "loading") also clears stale cache.
  sniffer.recordObservation(12, "site-alpha", {
    work_id: "w2",
    assets: [{ asset_id: "a1", url: "https://cdn.example/a1.jpg", kind: "image" }]
  }, { url: "https://site.example/work/1" });
  assert.equal(sniffer.getObservations(12).length, 1);
  listeners.updated(12, { url: "https://site.example/work/2" }, { url: "https://site.example/work/2" });
  assert.equal(sniffer.getObservations(12).length, 0);

  // Oversized passive observation (> 64 KiB) is rejected fail-closed.
  const hugeAssets = Array.from({ length: 128 }, (_, i) => ({
    asset_id: `asset-${i}`,
    url: `https://cdn.example/${"a".repeat(600)}-${i}.jpg`,
    kind: "image"
  }));
  assert.equal(sanitizePassiveObservation({ work_id: "huge", assets: hugeAssets }), null);

  // Verify 99+ cap.
  updateTabBadge(fakeApi, 12, 140, "media");
  assert.deepEqual(badgeUpdates.at(-2), ["text", { tabId: 12, text: "99+" }]);
});

test("parseHlsPlaylist parses Master & Media playlists, computes estimated size, and enforces 512 KiB bound", () => {
  const master = [
    "#EXTM3U",
    '#EXT-X-STREAM-INF:BANDWIDTH=1800000,RESOLUTION=1280x720,CODECS="avc1.4d401f,mp4a.40.2",VIDEO-RANGE=SDR',
    "720p/index.m3u8",
    '#EXT-X-STREAM-INF:BANDWIDTH=6400000,AVERAGE-BANDWIDTH=5600000,RESOLUTION=3840x2160,CODECS="hvc1.2.4.L153.B0,mp4a.40.2",VIDEO-RANGE=PQ,FRAME-RATE=60.000',
    "https://cdn.video-site.example/streams/2160p.m3u8?sig=abc"
  ].join("\n");

  const parsedMaster = parseHlsPlaylist(master, "https://cdn.video-site.example/master/playlist.m3u8");
  assert.equal(parsedMaster.type, "master");
  assert.equal(parsedMaster.variants.length, 2);
  assert.equal(parsedMaster.variants[0].url, "https://cdn.video-site.example/master/720p/index.m3u8");
  assert.equal(parsedMaster.variants[0].width, 1280);
  assert.equal(parsedMaster.variants[0].height, 720);
  assert.equal(parsedMaster.variants[0].bitrate_bps, 1_800_000);
  assert.equal(parsedMaster.variants[0].codecs, "avc1.4d401f,mp4a.40.2");
  assert.equal(parsedMaster.variants[1].height, 2160);
  assert.equal(parsedMaster.variants[1].video_range, "PQ");
  assert.equal(parsedMaster.variants[1].frame_rate, 60);
  assert.ok(parsedMaster.variants[1].label.includes("2160p"));
  assert.ok(parsedMaster.variants[1].label.includes("HDR(PQ)"));

  const media = [
    "#EXTM3U",
    "#EXT-X-TARGETDURATION:6",
    "#EXTINF:6.0,",
    "seg-0.ts",
    "#EXTINF:6.0,",
    "seg-1.ts",
    "#EXTINF:8.0,",
    "seg-2.ts",
    "#EXT-X-ENDLIST"
  ].join("\n");

  const parsedMedia = parseHlsPlaylist(media, "https://cdn.video-site.example/master/720p/index.m3u8", {
    bandwidthBps: 4_000_000
  });
  assert.equal(parsedMedia.type, "media");
  assert.equal(parsedMedia.totalDurationSec, 20);
  assert.equal(parsedMedia.durationMs, 20_000);
  assert.equal(parsedMedia.segmentCount, 3);
  assert.equal(parsedMedia.estimatedSizeBytes, Math.round((20 * 4_000_000) / 8));
  assert.equal(parsedMedia.isLive, false);

  // Oversized playlist > 512 KiB is rejected fail-closed.
  const huge = `#EXTM3U\n${"#EXTINF:1.0,\nseg.ts\n".repeat(Math.ceil(MAX_HLS_PLAYLIST_BYTES / 16))}`;
  assert.equal(parseHlsPlaylist(huge, "https://cdn.video-site.example/huge.m3u8"), null);

  // Non-M3U text rejected.
  assert.equal(parseHlsPlaylist("<html>not a playlist</html>", "https://cdn.video-site.example/x.m3u8"), null);
});

test("extractDeepSearchCandidates scans scripts/JSON/data-* for direct media & m3u8, deduplicates, desensitizes, and enforces 2 MiB / 128 caps", () => {
  const sources = [
    'window.__DATA__ = {"video":"https:\\/\\/cdn.video-site.example\\/clip.mp4?token=secret123","hls":"https://cdn.video-site.example/live/master.m3u8?sig=xyz"};',
    '{"audio":"https:\\u002F\\u002Fcdn.video-site.example\\u002Ftrack.flac","cover":"/assets/poster.avif?v=2","existing":"https://cdn.video-site.example/already.jpg"}',
    "https://cdn.video-site.example/photo.webp?key=topsecret",
    "ftp://cdn.video-site.example/bad.mp4"
  ];
  const found = extractDeepSearchCandidates(
    sources,
    "https://video-site.example/watch/1",
    ["https://cdn.video-site.example/already.jpg"]
  );
  assert.equal(found.length, 5);
  assert.ok(found.some((c) => c.url === "https://cdn.video-site.example/clip.mp4?token=secret123" && c.kind === "video" && c.displayUrl === "https://cdn.video-site.example/clip.mp4?token=***"));
  assert.ok(found.some((c) => c.url === "https://cdn.video-site.example/live/master.m3u8?sig=xyz" && c.sourceKind === "hls_manifest"));
  assert.ok(found.some((c) => c.url === "https://cdn.video-site.example/track.flac" && c.kind === "audio"));
  assert.ok(found.some((c) => c.url === "https://video-site.example/assets/poster.avif?v=2" && c.kind === "image"));
  assert.ok(found.some((c) => c.url === "https://cdn.video-site.example/photo.webp?key=topsecret" && !c.displayUrl.includes("topsecret")));
  // Already-existing URL and non-HTTP URL are excluded.
  assert.equal(found.some((c) => c.url.includes("already.jpg")), false);
  assert.equal(found.some((c) => c.url.startsWith("ftp:")), false);

  // Enforce strict <= 128 candidate cap.
  const many = Array.from({ length: 200 }, (_, i) => `https://cdn.video-site.example/item-${i}.mp4`).join(" ");
  const capped = extractDeepSearchCandidates([many], "https://video-site.example/list");
  assert.equal(capped.length, MAX_DEEP_SEARCH_CANDIDATES);

  // Enforce strict <= 2 MiB input cap (URLs placed past 2 MiB are never scanned).
  const filler = "a".repeat(2 * 1024 * 1024 + 1024);
  const tailUrl = "https://cdn.video-site.example/after-budget.mp4";
  const bounded = extractDeepSearchCandidates([filler, tailUrl], "https://video-site.example/big");
  assert.equal(bounded.length, 0);
});

test("isAllowedHlsProbeUrl blocks loopback, private, link-local, metadata, IPv6 ULA/mapped, and non-HTTPS destinations", () => {
  const blocked = [
    "http://cdn.video-site.example/master.m3u8",
    "https://localhost/master.m3u8",
    "https://sub.localhost/master.m3u8",
    "https://127.0.0.1/master.m3u8",
    "https://127.0.0.42:8443/master.m3u8",
    "https://0.0.0.0/master.m3u8",
    "https://10.0.0.1/master.m3u8",
    "https://172.16.0.1/master.m3u8",
    "https://172.31.255.254/master.m3u8",
    "https://192.168.1.10/master.m3u8",
    "https://169.254.169.254/latest/meta-data/master.m3u8",
    "https://100.64.0.1/master.m3u8",
    "https://[::1]/master.m3u8",
    "https://[::]/master.m3u8",
    "https://[::ffff:127.0.0.1]/master.m3u8",
    "https://[::ffff:169.254.169.254]/master.m3u8",
    "https://[fc00::1]/master.m3u8",
    "https://[fd12:3456::1]/master.m3u8",
    "https://[fe80::1]/master.m3u8",
    "https://metadata.google.internal/master.m3u8",
    "https://intranet.local/master.m3u8",
    "https://internal-host/master.m3u8",
    "https://user:pass@cdn.video-site.example/master.m3u8",
    "file:///etc/passwd"
  ];
  for (const url of blocked) {
    assert.equal(isAllowedHlsProbeUrl(url), false, `expected blocked: ${url}`);
  }

  assert.equal(isAllowedHlsProbeUrl("https://cdn.video-site.example/master.m3u8"), true);
  assert.equal(isAllowedHlsProbeUrl("https://172.32.0.1/master.m3u8"), true);
  assert.equal(isAllowedHlsProbeUrl("http://127.0.0.1:8080/master.m3u8"), false);
  assert.equal(isAllowedHlsProbeUrl("http://127.0.0.1:8080/master.m3u8", { allowLoopback: true }), true);
  assert.equal(isAllowedHlsProbeUrl("http://10.0.0.1/master.m3u8", { allowLoopback: true }), false);
});

test("collectDeepSearchSources and extractDeepSearchCandidates enforce 2 MiB byte budget before encoding and run linearly on 2 MiB adversarial input", () => {
  // #23: collectDeepSearchSources slices oversized raw script BEFORE encoding.
  const hugeScript = "x".repeat(8 * 1024 * 1024);
  const origDoc = globalThis.document;
  const origLoc = globalThis.location;
  const origNodeFilter = globalThis.NodeFilter;
  try {
    globalThis.NodeFilter = { SHOW_ELEMENT: 1 };
    globalThis.location = { href: "https://video-site.example/watch/1" };
    globalThis.document = {
      documentElement: {},
      querySelectorAll: () => [{ textContent: hugeScript }],
      createTreeWalker: () => ({ nextNode: () => null })
    };
    const collected = collectDeepSearchSources();
    const totalBytes = collected.sources.reduce((sum, s) => sum + new TextEncoder().encode(s).byteLength, 0);
    assert.ok(totalBytes <= 2 * 1024 * 1024);
    assert.equal(totalBytes, 2 * 1024 * 1024);
  } finally {
    globalThis.document = origDoc;
    globalThis.location = origLoc;
    globalThis.NodeFilter = origNodeFilter;
  }

  // #24: 2 MiB delimiter-free adversarial inputs must stay strictly linear O(N) (< 500 ms).
  const adversarialPayloads = [
    "https://" + "a".repeat(2 * 1024 * 1024),
    "https://".repeat(262_144),
    '"/'.repeat(1_000_000)
  ];
  for (const payload of adversarialPayloads) {
    const start = performance.now();
    const result = extractDeepSearchCandidates([payload], "https://video-site.example/adversarial");
    const elapsedMs = performance.now() - start;
    assert.equal(result.length, 0);
    assert.ok(elapsedMs < 500, `expected linear-time scan (<500ms), got ${elapsedMs.toFixed(1)}ms`);
  }
});

test("sanitizePassiveObservation allowlists poster_url and bounded variants (<= 16) while stripping secrets, and deduplicateMediaItems merges visual fields", () => {
  const manyVariants = Array.from({ length: 20 }, (_, i) => ({
    id: `v-${i}`,
    label: `${360 + i * 20}p`,
    url: `https://cdn.video.example/stream-${i}.mp4`,
    width: 1280,
    height: 720,
    bitrate_bps: 2_000_000 + i * 100_000,
    size_bytes: 5_000_000,
    mime_type: "video/mp4",
    cookies: "secret-cookie",
    authorization: "Bearer raw"
  }));
  manyVariants.unshift({ id: "bad-js", label: "Bad", url: "javascript:alert(1)" });

  const sanitized = sanitizePassiveObservation({
    work_id: "video:work:10",
    assets: [
      {
        asset_id: "vid-1",
        kind: "video",
        url: "https://cdn.video.example/master.m3u8",
        poster_url: "https://cdn.video.example/poster.jpg",
        thumbnail_url: "https://cdn.video.example/thumb.jpg",
        variants: manyVariants
      },
      {
        asset_id: "vid-bad-poster",
        kind: "video",
        url: "https://cdn.video.example/clip2.mp4",
        poster_url: "data:image/png;base64,AAAA"
      }
    ]
  });
  assert.ok(sanitized);
  assert.equal(sanitized.snapshot.assets[0].poster_url, "https://cdn.video.example/poster.jpg");
  assert.equal(sanitized.snapshot.assets[0].thumbnail_url, "https://cdn.video.example/thumb.jpg");
  assert.equal(sanitized.snapshot.assets[0].variants.length, 16);
  assert.equal(sanitized.snapshot.assets[0].variants[0].id, "v-0");
  assert.equal(sanitized.snapshot.assets[0].variants[0].cookies, undefined);
  assert.equal(sanitized.snapshot.assets[0].variants[0].authorization, undefined);
  assert.equal(sanitized.snapshot.assets[1].poster_url, undefined);

  const merged = deduplicateMediaItems([
    { id: "a", url: "https://cdn.video.example/clip.mp4", kind: "video", displayName: "clip.mp4", sourceKind: "dom" },
    {
      id: "b",
      url: "https://cdn.video.example/clip.mp4",
      kind: "video",
      posterUrl: "https://cdn.video.example/poster.jpg",
      thumbnailUrl: "https://cdn.video.example/thumb.jpg",
      thumbnailSprite: { url: "https://cdn.video.example/sprite.jpg", x: 0, y: 90, width: 160, height: 90 },
      estimatedSizeBytes: 8_400_000,
      sourceKind: "direct_file"
    }
  ]);
  assert.equal(merged.length, 1);
  assert.equal(merged[0].posterUrl, "https://cdn.video.example/poster.jpg");
  assert.equal(merged[0].thumbnailUrl, "https://cdn.video.example/thumb.jpg");
  assert.deepEqual(merged[0].thumbnailSprite, { url: "https://cdn.video.example/sprite.jpg", x: 0, y: 90, width: 160, height: 90 });
  assert.equal(merged[0].estimatedSizeBytes, 8_400_000);
});

test("extractGenericPageSnapshot extracts video posterUrl and bounded activeVideos even for blob MSE players", () => {
  const origDoc = globalThis.document;
  const origLoc = globalThis.location;
  const origNav = Object.getOwnPropertyDescriptor(globalThis, "navigator");
  const origNodeFilter = globalThis.NodeFilter;
  try {
    const makeVideoNode = ({ src, poster, videoWidth, videoHeight, duration, paused, readyState }) => ({
      tagName: "VIDEO",
      currentSrc: src,
      src,
      poster,
      videoWidth,
      videoHeight,
      duration,
      paused,
      ended: false,
      readyState,
      getAttribute: (k) => (k === "poster" ? poster : null),
      querySelectorAll: () => []
    });
    const nodes = [
      makeVideoNode({
        src: "blob:https://video.example/mse-1",
        poster: "/posters/mse-cover.jpg",
        videoWidth: 1920,
        videoHeight: 1080,
        duration: 125.4,
        paused: false,
        readyState: 4
      }),
      makeVideoNode({
        src: "https://cdn.video.example/direct.mp4",
        poster: "https://cdn.video.example/direct-poster.jpg",
        videoWidth: 1280,
        videoHeight: 720,
        duration: 45,
        paused: true,
        readyState: 1
      }),
      ...Array.from({ length: 20 }, (_, i) => makeVideoNode({
        src: `blob:https://video.example/extra-${i}`,
        poster: `https://cdn.video.example/p-${i}.jpg`,
        videoWidth: 640,
        videoHeight: 360,
        duration: 10,
        paused: true,
        readyState: 1
      }))
    ];
    let idx = 0;
    globalThis.NodeFilter = { SHOW_ELEMENT: 1 };
    globalThis.location = { href: "https://video.example/watch/99" };
    Object.defineProperty(globalThis, "navigator", { configurable: true, value: { userAgent: "TroveTestUA/1" } });
    globalThis.document = {
      baseURI: "https://video.example/watch/99",
      title: "MSE Video Page",
      documentElement: {},
      querySelector: () => null,
      querySelectorAll: () => [],
      createTreeWalker: () => ({ nextNode: () => nodes[idx++] ?? null })
    };

    const snap = extractGenericPageSnapshot();
    assert.equal(snap.items.length, 1);
    assert.equal(snap.items[0].url, "https://cdn.video.example/direct.mp4");
    assert.equal(snap.items[0].posterUrl, "https://cdn.video.example/direct-poster.jpg");
    assert.equal(snap.activeVideos.length, 16);
    assert.deepEqual(snap.activeVideos[0], {
      posterUrl: "https://video.example/posters/mse-cover.jpg",
      width: 1920,
      height: 1080,
      durationMs: 125_400,
      playing: true
    });
    assert.deepEqual(snap.activeVideos[1], {
      posterUrl: "https://cdn.video.example/direct-poster.jpg",
      width: 1280,
      height: 720,
      durationMs: 45_000,
      playing: false
    });
  } finally {
    globalThis.document = origDoc;
    globalThis.location = origLoc;
    globalThis.NodeFilter = origNodeFilter;
    if (origNav) Object.defineProperty(globalThis, "navigator", origNav);
    else delete globalThis.navigator;
  }
});

test("MediaSniffer install is idempotent across permission grants, handles SPA URL changes, and persists/hydrates session state", async () => {
  const sessionStore = {};
  const badgeUpdates = [];
  const spaEvents = [];
  const counts = { headers: 0, removed: 0, updated: 0 };
  const listeners = {};
  const fakeApi = {
    action: {
      setBadgeText: (args) => { badgeUpdates.push(args); },
      setBadgeBackgroundColor: () => {}
    },
    storage: {
      session: {
        async get(key) { return { [key]: sessionStore[key] }; },
        async set(obj) { Object.assign(sessionStore, obj); }
      }
    },
    tabs: {
      onRemoved: { addListener: (fn) => { counts.removed += 1; listeners.removed = fn; } },
      onUpdated: { addListener: (fn) => { counts.updated += 1; listeners.updated = fn; } }
    }
  };

  // Start without chrome.webRequest (pre-permission grant), then add webRequest and call install() again!
  const sniffer = new MediaSniffer(fakeApi, {
    persistDebounceMs: 0,
    onSpaUrlChange: (tabId, url) => spaEvents.push({ tabId, url })
  });
  sniffer.install();
  assert.equal(counts.updated, 1);
  assert.equal(counts.headers, 0);

  fakeApi.webRequest = {
    onHeadersReceived: { addListener: (fn) => { counts.headers += 1; listeners.headers = fn; } }
  };
  sniffer.install();
  sniffer.install();
  assert.equal(counts.updated, 1, "tabs.onUpdated must not be registered twice");
  assert.equal(counts.removed, 1, "tabs.onRemoved must not be registered twice");
  assert.equal(counts.headers, 1, "webRequest.onHeadersReceived attaches once when permission becomes available");

  // Record initial media + observation for SPA page 1.
  listeners.headers({
    tabId: 44,
    statusCode: 200,
    documentId: "doc-spa-1",
    url: "https://cdn.gallery.example/page1.mp4",
    type: "media",
    responseHeaders: [{ name: "content-type", value: "video/mp4" }]
  });
  sniffer.recordObservation(44, "gallery-demo", {
    work_id: "w-1",
    assets: [{ asset_id: "p0", url: "https://cdn.gallery.example/p0.jpg", kind: "image" }]
  }, { url: "https://gallery.example/work/1", documentId: "doc-spa-1" });

  // SPA URL change fires -> prunes work/1, notifies onSpaUrlChange, keeps documentId alive!
  listeners.updated(44, { url: "https://gallery.example/work/2" }, { url: "https://gallery.example/work/2" });
  assert.deepEqual(spaEvents, [{ tabId: 44, url: "https://gallery.example/work/2" }]);
  assert.equal(sniffer.getObservations(44).length, 0);

  // Immediately re-record observation for work/2 without needing documentId -> inherits preserved documentId "doc-spa-1"!
  sniffer.recordObservation(44, "gallery-demo", {
    work_id: "w-2",
    assets: [
      { asset_id: "a1", url: "https://cdn.gallery.example/a1.jpg", kind: "image" },
      { asset_id: "a2", url: "https://cdn.gallery.example/a2.jpg", kind: "image" }
    ]
  }, { url: "https://gallery.example/work/2" });
  await sniffer.flushPersistence();

  // Simulate MV3 Service Worker suspension & restart: fresh MediaSniffer hydrates from chrome.storage.session!
  const rebootedBadges = [];
  const rebooted = new MediaSniffer({
    ...fakeApi,
    action: {
      setBadgeText: (args) => { rebootedBadges.push(args); },
      setBadgeBackgroundColor: () => {}
    }
  });
  await rebooted.hydrate();
  const restoredObs = rebooted.getObservations(44, { url: "https://gallery.example/work/2", documentId: "doc-spa-1" });
  assert.equal(restoredObs.length, 1);
  assert.equal(restoredObs[0].snapshot.work_id, "w-2");
  assert.ok(rebootedBadges.some((b) => b.tabId === 44 && b.text === "2"));
});

test("MediaSniffer preserves #fragment for hash-routed SPAs and reconciles early wake-up events with session hydration", async () => {
  assert.equal(normalizePageUrl("https://spa.example/#/work/A"), "https://spa.example/#/work/A");
  assert.notEqual(
    normalizePageUrl("https://spa.example/#/work/A"),
    normalizePageUrl("https://spa.example/#/work/B")
  );

  // Part 1: Hash-routed SPA navigation (#/work/A -> #/work/B) prunes old route & fires onSpaUrlChange!
  const spaNavEvents = [];
  const hashListeners = {};
  const hashSniffer = new MediaSniffer({
    action: { setBadgeText: () => {}, setBadgeBackgroundColor: () => {} },
    tabs: {
      onRemoved: { addListener: (fn) => { hashListeners.removed = fn; } },
      onUpdated: { addListener: (fn) => { hashListeners.updated = fn; } }
    }
  }, {
    onSpaUrlChange: (tabId, nextUrl) => spaNavEvents.push({ tabId, nextUrl })
  });
  hashSniffer.install();
  hashSniffer.recordObservation(11, "spa-site", {
    work_id: "hash-A",
    assets: [{ asset_id: "a1", url: "https://cdn.spa.example/a1.jpg", kind: "image" }]
  }, { url: "https://spa.example/#/work/A", documentId: "doc-hash-1" });
  assert.equal(hashSniffer.getObservations(11, { url: "https://spa.example/#/work/A" }).length, 1);
  assert.equal(hashSniffer.getObservations(11, { url: "https://spa.example/#/work/B" }).length, 0);

  hashListeners.updated(11, { url: "https://spa.example/#/work/B" }, { url: "https://spa.example/#/work/B" });
  assert.deepEqual(spaNavEvents, [{ tabId: 11, nextUrl: "https://spa.example/#/work/B" }]);
  assert.equal(hashSniffer.getObservations(11).length, 0);
  assert.equal(hashSniffer.getTabRouteState(11).url, "https://spa.example/#/work/B");
  assert.equal(hashSniffer.getTabRouteState(11).documentId, "doc-hash-1");

  // Part 2: Reconcile delayed storage.session hydration with early wake-up events!
  let resolveGet;
  const persistedState = {
    version: 1,
    tabs: [
      {
        tabId: 1, // Will be removed BEFORE hydration finishes -> must NOT resurrect!
        doc: { url: "https://gallery.example/closed", documentId: "doc-closed" },
        touchedAt: 100,
        media: [{ id: "m-closed", url: "https://cdn.gallery.example/closed.mp4", kind: "video", sourceKind: "direct_file", pageUrl: "https://gallery.example/closed", documentId: "doc-closed" }],
        observations: []
      },
      {
        tabId: 2, // Will navigate BEFORE hydration finishes -> must NOT overwrite new page!
        doc: { url: "https://gallery.example/old", documentId: "doc-old" },
        touchedAt: 100,
        media: [{ id: "m-old", url: "https://cdn.gallery.example/old.mp4", kind: "video", sourceKind: "direct_file", pageUrl: "https://gallery.example/old", documentId: "doc-old" }],
        observations: []
      },
      {
        tabId: 3, // Same document receives a new subresource BEFORE hydration resolves -> MUST MERGE!
        doc: { url: "https://gallery.example/same", documentId: "doc-same" },
        touchedAt: 100,
        media: [{ id: "m-prev", url: "https://cdn.gallery.example/prev.mp4", kind: "video", sourceKind: "direct_file", pageUrl: "https://gallery.example/same", documentId: "doc-same" }],
        observations: [{
          adapterId: "gallery-demo",
          snapshot: { work_id: "w-prev", assets: [{ asset_id: "p0", url: "https://cdn.gallery.example/p0.jpg", kind: "image" }] },
          byteSize: 120,
          documentId: "doc-same",
          pageUrl: "https://gallery.example/same",
          observedAtMs: 100
        }]
      }
    ]
  };
  const sessionStore = { [SNIFFER_SESSION_KEY]: persistedState };
  const wakeListeners = {};
  let sessionWrites = 0;
  const wakeSniffer = new MediaSniffer({
    action: { setBadgeText: () => {}, setBadgeBackgroundColor: () => {} },
    storage: {
      session: {
        get: () => new Promise((resolve) => { resolveGet = resolve; }),
        set: async (obj) => { sessionWrites += 1; Object.assign(sessionStore, obj); }
      }
    },
    webRequest: { onHeadersReceived: { addListener: (fn) => { wakeListeners.headers = fn; } } },
    tabs: {
      onRemoved: { addListener: (fn) => { wakeListeners.removed = fn; } },
      onUpdated: { addListener: (fn) => { wakeListeners.updated = fn; } }
    }
  }, { persistDebounceMs: 0 });
  wakeSniffer.install();
  const hydratePromise = wakeSniffer.hydrate();

  // Events occur BEFORE chrome.storage.session.get resolves!
  wakeListeners.removed(1);
  wakeListeners.updated(2, { status: "loading", url: "https://gallery.example/new" }, { url: "https://gallery.example/new" });
  wakeListeners.headers({
    tabId: 3,
    statusCode: 200,
    documentId: "doc-same",
    url: "https://cdn.gallery.example/newly-arrived.mp4",
    type: "media",
    responseHeaders: [{ name: "content-type", value: "video/mp4" }]
  });
  // Pre-hydration events must NOT clobber session storage before hydration finishes!
  assert.equal(sessionWrites, 0);

  resolveGet({ [SNIFFER_SESSION_KEY]: persistedState });
  await hydratePromise;

  // Tab 1 (closed) was NOT resurrected.
  assert.equal(wakeSniffer.getMedia(1).length, 0);
  // Tab 2 (navigated) was NOT overwritten with old media.
  assert.equal(wakeSniffer.getMedia(2).length, 0);
  assert.equal(wakeSniffer.getTabRouteState(2).url, "https://gallery.example/new");
  // Tab 3 (same document) MERGED persisted prev.mp4 + newly-arrived.mp4 AND restored observation + pageUrl!
  const mergedTab3Media = wakeSniffer.getMedia(3, 0, { url: "https://gallery.example/same", documentId: "doc-same" });
  assert.deepEqual(
    mergedTab3Media.map((m) => m.url).sort(),
    ["https://cdn.gallery.example/newly-arrived.mp4", "https://cdn.gallery.example/prev.mp4"]
  );
  assert.equal(wakeSniffer.getObservations(3, { url: "https://gallery.example/same", documentId: "doc-same" }).length, 1);
  assert.ok(sessionWrites >= 1, "merged state persists once hydration finishes");
});

test("primary work metadata survives graph references, unrelated branding and a foreign canonical", () => {
  const doc = {
    title: "Brand",
    querySelector(selector) {
      if (selector === 'link[rel="canonical"]') return {getAttribute: (k) => k === "href" ? "https://other.example/post" : null};
    },
    querySelectorAll(selector) {
      if (!selector.startsWith("script")) return [];
      return [{textContent: JSON.stringify({"@graph":[
        {"@type":"Organization", name:"Brand", keywords:["template"]},
        {"@type":"WebPage", name:"Page", mainEntity:{"@id":"#main"}},
        {"@type":"VideoObject", name:"Unrelated", author:"Another"},
        {"@type":"Person", "@id":"#author",name:"Creator"},
        {"@type":"VideoObject", "@id":"#main",name:"Featured", creator:{"@id":"#author"},
          uploadDate:"2026-01-02", genre:"music", keywords:"night，rain", description:"An evening"}
      ]})}];
    }
  };
  assert.deepEqual(extractPageMetadataFromDocument(doc, "https://gallery.example/p/1#video"), {
    canonical_url: "https://gallery.example/p/1", title:"Featured", summary:"An evening",
    author:"Creator", published_at:"2026-01-02", tags:["night","rain","music"]
  });
});

test("inline mainEntity and multilingual metadata fit byte limits without splitting code points", () => {
  const doc = {
    querySelectorAll(selector) {
      if (!selector.startsWith("script")) return [];
      return [{textContent: JSON.stringify({name:"Page", mainEntity:{
        name:"作品名".repeat(400), author:"作者".repeat(200), keywords:["音".repeat(60)], description:"A\r\nB"
      }})}];
    }
  };
  const meta = extractPageMetadataFromDocument(doc,"https://gallery.example/1");
  assert.equal(Buffer.byteLength(meta.title), 1023);
  assert.equal(Buffer.byteLength(meta.author), 510);
  assert.equal(Buffer.byteLength(meta.tags[0]), 126);
  assert.equal(meta.summary, "A\nB");
  assert.ok(!JSON.stringify(meta).includes("�"));
});

test("mainEntity references resolve across separate JSON-LD scripts", () => {
  const doc = {
    querySelectorAll(selector) {
      if (!selector.startsWith("script")) return [];
      return [
        { "@type": "WebPage", name: "Site", mainEntity: { "@id": "#film" }},
        { "@type": "VideoObject", "@id": "#film", name: "Feature", author: { "@id": "#credit" }, uploadDate: "2026-12-16", keywords: "music" },
        { "@type": "Person", "@id": "#credit", name: "Creator" }
      ].map((node) => ({ textContent: JSON.stringify(node) }));
    }
  };
  assert.deepEqual(extractPageMetadataFromDocument(doc, "https://film.example/watch/7"), {
    title: "Feature", author: "Creator", tags: ["music"], published_at: "2026-12-16",
    canonical_url: "https://film.example/watch/7"
  });
});

test("sub-frame webRequest responses never overwrite or conflict with top-level documentId", () => {
  const sniffer = new MediaSniffer({
    action: { setBadgeText() {}, setBadgeBackgroundColor() {} }
  }, { minImageDimension: 0, persistDebounceMs: 0 });

  // Tab begins loading without a known top-level documentId yet.
  sniffer.onHeadersReceived({
    tabId: 51,
    frameId: 7,
    type: "sub_frame",
    documentId: "iframe-doc-1",
    url: "https://embed.example/frame",
    statusCode: 200,
    responseHeaders: [{ name: "content-type", value: "text/html" }]
  });
  assert.equal(sniffer.getTabRouteState(51).documentId, null);

  // Top-level passive observation establishes the real top-frame documentId.
  const recorded = sniffer.recordObservation(51, "demo-site", {
    schema_version: 1,
    work_id: "demo:1",
    title: "Top Frame Work",
    assets: [{ asset_id: "demo:1:img:0", kind: "image", url: "https://cdn.example/photo.jpg", order_index: 0 }]
  }, { url: "https://demo.example/post/1", documentId: "top-doc-1" });
  assert.equal(recorded, true);
  assert.equal(sniffer.getTabRouteState(51).documentId, "top-doc-1");

  // A subsequent sub-frame media response with its own documentId is still captured
  // under the top-level documentId without dropping the top-frame observation.
  sniffer.onHeadersReceived({
    tabId: 51,
    frameId: 7,
    parentFrameId: 0,
    parentDocumentId: "top-doc-1",
    documentLifecycle: "active",
    type: "media",
    documentId: "iframe-doc-1",
    url: "https://cdn.example/embedded.mp4",
    statusCode: 200,
    responseHeaders: [{ name: "content-type", value: "video/mp4" }]
  });
  assert.equal(sniffer.getTabRouteState(51).documentId, "top-doc-1");
  assert.equal(sniffer.getObservations(51, { url: "https://demo.example/post/1", documentId: "top-doc-1" }).length, 1);
  assert.equal(sniffer.getMedia(51, 0, { url: "https://demo.example/post/1", documentId: "top-doc-1" }).length, 1);

  // Late sub-frame response from a previous top-level document (mismatched parentDocumentId)
  // and non-active lifecycles (pending_deletion / prerender) MUST be dropped.
  for (const staleSubFrame of [
    {
      tabId: 51, frameId: 7, parentFrameId: 0, parentDocumentId: "stale-top-doc-0",
      documentLifecycle: "active", type: "media", documentId: "old-iframe-doc",
      url: "https://cdn.example/old-iframe.mp4", statusCode: 200,
      responseHeaders: [{ name: "content-type", value: "video/mp4" }]
    },
    {
      tabId: 51, frameId: 8, parentFrameId: 0, parentDocumentId: "top-doc-1",
      documentLifecycle: "pending_deletion", type: "media", documentId: "dying-iframe-doc",
      url: "https://cdn.example/dying.mp4", statusCode: 200,
      responseHeaders: [{ name: "content-type", value: "video/mp4" }]
    },
    {
      tabId: 51, frameId: 0, documentLifecycle: "prerender", type: "media",
      documentId: "prerender-doc", url: "https://cdn.example/prerender.mp4",
      statusCode: 200, responseHeaders: [{ name: "content-type", value: "video/mp4" }]
    }
  ]) {
    sniffer.onHeadersReceived(staleSubFrame);
  }

  // Stale top-frame responses from an older document are still dropped.
  sniffer.onHeadersReceived({
    tabId: 51,
    frameId: 0,
    type: "media",
    documentId: "stale-top-doc-0",
    url: "https://cdn.example/stale.mp4",
    statusCode: 200,
    responseHeaders: [{ name: "content-type", value: "video/mp4" }]
  });
  assert.deepEqual(
    sniffer.getMedia(51, 0, { url: "https://demo.example/post/1", documentId: "top-doc-1" }).map((m) => m.url),
    ["https://cdn.example/embedded.mp4"]
  );
});

test("passive references preserve negative evidence and never truncate external IDs", () => {
  const { snapshot } = sanitizePassiveObservation({
    work_id: "post:42",
    references: {
      conversation_id: "post:4", reply_to: "post:40", is_quote: false,
      quotes: "q".repeat(257), reply_author: "invalid id", headers: { cookie: "secret" }
    }
  });
  assert.deepEqual(snapshot.references, {
    conversation_id: "post:4", reply_to: "post:40", is_quote: false
  });
});
