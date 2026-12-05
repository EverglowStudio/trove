import assert from "node:assert/strict";
import test from "node:test";
import { extractPageMetadataFromDocument } from "../page-metadata.js";
import {
  desensitizeUrl,
  classifyMediaFromHeaders,
  deduplicateMediaItems,
  updateTabBadge,
  MediaSniffer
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

test("desensitizeUrl strips credentials and redacts signature/token query parameters", () => {
  const safe = desensitizeUrl("https://user:pass@cdn.example/video.mp4?quality=1080&token=secret123&X-Amz-Signature=deadbeef");
  assert.equal(safe.includes("user:pass"), false);
  assert.equal(safe.includes("secret123"), false);
  assert.equal(safe.includes("deadbeef"), false);
  assert.match(safe, /quality=1080/);
  assert.match(safe, /token=%2A%2A%2A|token=\*\*\*/);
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

  sniffer.recordObservation(12, "site-alpha", { assets: [{ asset_id: "p0" }, { asset_id: "p1" }, { asset_id: "p2" }] });
  assert.equal(sniffer.getObservations(12).length, 1);
  assert.deepEqual(badgeUpdates.at(-2), ["text", { tabId: 12, text: "3" }]);

  // Navigating the tab resets both sniffed media and observations and clears the badge.
  listeners.updated(12, { status: "loading", url: "https://other.example/" });
  assert.equal(sniffer.getMedia(12).length, 0);
  assert.equal(sniffer.getObservations(12).length, 0);
  assert.deepEqual(badgeUpdates.at(-1), ["text", { tabId: 12, text: "" }]);

  // Verify 99+ cap.
  updateTabBadge(fakeApi, 12, 140, "media");
  assert.deepEqual(badgeUpdates.at(-2), ["text", { tabId: 12, text: "99+" }]);
});
