import assert from "node:assert/strict";
import test from "node:test";
import { extractPageMetadataFromDocument } from "../page-metadata.js";
import { collectDeepSearchSources } from "../page-capture.js";
import {
  desensitizeUrl,
  sanitizePassiveObservation,
  classifyMediaFromHeaders,
  deduplicateMediaItems,
  updateTabBadge,
  MediaSniffer,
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
