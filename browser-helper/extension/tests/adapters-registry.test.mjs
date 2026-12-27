import assert from "node:assert/strict";
import test from "node:test";
import {
  registerSiteAdapter,
  unregisterSiteAdapter,
  resetSiteAdapters,
  listSiteAdapters,
  matchSiteAdapter,
  resolveAuthorForUrl,
  isSubscribableAuthor,
  collectPassiveObserverConfigs,
  collectPreviewHeaderRules,
  sanitizePreviewUrlFilter,
  selectDefaultQuality,
  sanitizeCaptureDescriptor,
  sanitizeThumbnailSprite,
  validateReusableLinkCapture
} from "../adapters/registry.js";
import { hasPageAdapter } from "../page-capture.js";
import { applyQualitySelection } from "../popup-ui.js";

test("page-backed images only use explicit previews while direct images can display their source", () => {
  const url = "https://gallery.example/page/1";
  const previewUrl = "https://cdn.example/thumb.jpg";
  const page = { kind: "image", sourceKind: "api_spec", url };
  const { items } = sanitizeCaptureDescriptor({ items: [
    page, { ...page, previewUrl }, { ...page, previewUrl: "javascript:invalid" },
    { ...page, sourceKind: "direct_file", url: previewUrl }
  ] });
  assert.deepEqual(items.map((item) => item.previewUrl), [undefined, previewUrl, undefined, previewUrl]);
  assert.equal(items[0].url, url);
});

test("registerSiteAdapter validates inputs, matches URLs, resolves author metadata, and collects observers", (t) => {
  t.after(() => resetSiteAdapters());
  resetSiteAdapters();

  assert.throws(() => registerSiteAdapter({ id: "BAD ID", provider: "trove.demo", matchesUrl: () => true }));
  assert.throws(() => registerSiteAdapter({
    id: "bad-obs",
    provider: "trove.demo",
    matchesUrl: () => true,
    passiveObserver: { id: "obs", matches: ["http://insecure.example/*"], messageType: "demo_obs" }
  }));

  const registered = registerSiteAdapter({
    id: "site-alpha",
    provider: "trove.site-alpha",
    matchesUrl: (url) => url.hostname === "alpha.example" || url.hostname.endsWith(".alpha.example"),
    resolveAuthor(url) {
      const match = url.pathname.match(/^\/creators\/(\d+)(?:\/tags\/(.+))?$/);
      if (!match) return null;
      const tags = match[2] ? decodeURIComponent(match[2]).split("/") : [];
      return {
        provider: "trove.site-alpha",
        canonical_creator_id: `site-alpha:creator:${match[1]}`,
        display_name: `Creator ${match[1]}\n`,
        handle: `creator_${match[1]}`,
        prefill_tags: [...tags, ...tags, "  "],
        supports_tags: true,
        default_tag_mode: "all"
      };
    },
    passiveObserver: {
      id: "site-alpha-observer",
      matches: ["https://alpha.example/*"],
      mainWorldScript: "adapters/alpha-main.js",
      isolatedBridgeScript: "adapters/alpha-bridge.js",
      messageType: "site_alpha_observation"
    },
    pageAdapter: {
      provider: "site-alpha",
      matchesHost: (host) => host === "alpha.example",
      capture: () => ({}),
      prepare: () => ({})
    }
  });

  assert.equal(registered.captureProvider, "site-alpha");
  assert.equal(listSiteAdapters().length, 1);
  assert.equal(matchSiteAdapter("https://alpha.example/creators/42")?.id, "site-alpha");
  assert.equal(matchSiteAdapter("https://unrelated.example/page"), null);
  assert.equal(hasPageAdapter("site-alpha"), true);

  const author = resolveAuthorForUrl("https://alpha.example/creators/42/tags/landscape/sketch");
  assert.deepEqual(author, {
    adapter_id: "site-alpha",
    provider: "trove.site-alpha",
    canonical_creator_id: "site-alpha:creator:42",
    handle: "creator_42",
    display_name: "Creator 42",
    prefill_tags: ["landscape", "sketch"],
    supports_tags: true,
    default_tag_mode: "all",
    needs_refresh_for_id: false
  });

  assert.equal(resolveAuthorForUrl("https://alpha.example/about"), null);

  const observers = collectPassiveObserverConfigs();
  assert.equal(observers.length, 1);
  assert.equal(observers[0].adapterId, "site-alpha");
  assert.equal(observers[0].messageType, "site_alpha_observation");

  assert.equal(unregisterSiteAdapter("site-alpha"), true);
  assert.equal(listSiteAdapters().length, 0);
});

test("selectDefaultQuality enforces selected_quality_id -> is_original -> highest height/bitrate -> first priority", () => {
  const qualities = [
    { id: "720p", label: "720p", url: "https://cdn.site-a.example/720.mp4", height: 720, bitrate_bps: 2_000_000 },
    { id: "1080p", label: "1080p", url: "https://cdn.site-a.example/1080.mp4", height: 1080, bitrate_bps: 4_000_000 },
    { id: "orig", label: "原画", url: "https://cdn.site-a.example/orig.mp4", height: 1080, bitrate_bps: 8_000_000, is_original: true }
  ];
  assert.equal(selectDefaultQuality(qualities, "720p").id, "720p");
  assert.equal(selectDefaultQuality(qualities, null).id, "orig");
  assert.equal(selectDefaultQuality(qualities.slice(0, 2), null).id, "1080p");
  assert.equal(
    selectDefaultQuality([
      { id: "a", label: "A", url: "https://cdn.site-a.example/a.mp4" },
      { id: "b", label: "B", url: "https://cdn.site-a.example/b.mp4" }
    ]).id,
    "a"
  );
});

test("extractCapture sanitizes and validates qualities, selected_quality_id, relay, work_external_id, media_external_id, and page_metadata", async (t) => {
  t.after(() => resetSiteAdapters());
  resetSiteAdapters();

  const adapter = registerSiteAdapter({
    id: "site-a",
    provider: "trove.site-a",
    matchesUrl: (u) => u.hostname === "site-a.example",
    extractCapture() {
      return {
        provider: "site-a",
        work_external_id: "site-a:work:77\n",
        page_metadata: {
          title: "  Demo\tWork ",
          author: "Artist A",
          tags: ["art", "art", " "],
          canonical_url: "https://site-a.example/work/77#frag",
          secret_cookies: "must-be-dropped"
        },
        items: [
          {
            id: "v1",
            url: "https://cdn.site-a.example/fallback.mp4",
            displayName: "clip.mp4",
            kind: "video",
            media_external_id: "site-a:media:77:0",
            selected_quality_id: "1080p",
            qualities: [
              { id: "bad", label: "Bad", url: "javascript:alert(1)" },
              { id: "720p", label: "720p", url: "https://cdn.site-a.example/720.mp4", width: 1280, height: 720, bitrate_bps: 2_000_000, source_key: "sk-720" },
              { id: "1080p", label: "1080p", url: "https://cdn.site-a.example/1080.mp4", width: 1920, height: 1080, bitrate_bps: 5_000_000, source_key: "sk-1080" }
            ]
          },
          { id: "invalid-url", url: "ftp://bad.example/x.mp4", kind: "video" }
        ],
        relay: {
          provider: "trove.relay-provider",
          label: "Relay Import",
          reusable_links: [
            { id: "l1", label: "Cached Archive", url: "https://relay.example/dl/1.zip", expires_at_ms: 1_900_000_000_000, size_bytes: 4096 },
            { id: "l-bad", label: "Bad", url: "javascript:void(0)" }
          ],
          requests: [
            { id: "r1", label: "Full Pack", target: "relay:work:77", action_kind: "relay_download", input_json: '{"tier":"orig"}' },
            { id: "r-bad-json", label: "Broken", target: "relay:bad", action_kind: "relay_download", input_json: "{not json" }
          ]
        }
      };
    }
  });

  const desc = await adapter.extractCapture({ url: new URL("https://site-a.example/work/77") });
  assert.equal(desc.workExternalId, "site-a:work:77");
  assert.equal(desc.work_external_id, "site-a:work:77");
  assert.equal(desc.pageMetadata.title, "Demo Work");
  assert.equal(desc.page_metadata.canonical_url, "https://site-a.example/work/77");
  assert.equal(desc.pageMetadata.secret_cookies, undefined);
  assert.equal(desc.items.length, 1);
  assert.equal(desc.items[0].mediaExternalId, "site-a:media:77:0");
  assert.equal(desc.items[0].media_external_id, "site-a:media:77:0");
  assert.equal(desc.items[0].qualities.length, 2);
  assert.equal(desc.items[0].selected_quality_id, "1080p");
  assert.equal(desc.items[0].url, "https://cdn.site-a.example/1080.mp4");
  assert.equal(desc.items[0].sourceKey, "sk-1080");
  assert.equal(desc.relay.provider, "trove.relay-provider");
  assert.equal(desc.relay.reusable_links.length, 1);
  assert.equal(desc.relay.requests.length, 1);
  assert.equal(sanitizeCaptureDescriptor(null), null);
});

test("gallery counts require an unambiguous work option and a valid page count", () => {
  const book = { id: "book", url: "https://alpha.example/book" };
  const page = { id: "page", url: "https://alpha.example/page" };
  const raw = {
    viewKind: "gallery", workExternalId: book.id, fullGalleryItemId: book.id,
    totalPageCount: 600, items: [book, page], buildCapture() {}
  };
  for (const patch of [
    { items: [page] }, { items: [book, book] }, { fullGalleryItemId: page.id },
    { viewKind: "generic" }, { buildCapture: undefined }
  ]) {
    const descriptor = sanitizeCaptureDescriptor({ ...raw, ...patch });
    assert.equal(descriptor.fullGalleryItemId, undefined);
    assert.equal(descriptor.totalPageCount, undefined);
  }
  for (const totalPageCount of [undefined, 0, -1, 1.5, "600", Infinity]) {
    const descriptor = sanitizeCaptureDescriptor({ ...raw, totalPageCount });
    assert.equal(descriptor.fullGalleryItemId, book.id);
    assert.equal(descriptor.totalPageCount, undefined);
  }
});

test("sanitizeCaptureDescriptor preserves Rust ObservedSnapshot work_snapshot_v1 fields intact while stripping secrets", () => {
  const snapshot = {
    schema: "work_snapshot_v1",
    work_id: "site-a:post:42",
    references: { reply_to: "site-a:post:40", is_quote: false, token: "must-strip" },
    canonical_url: "https://site-a.example/author_a/status/42",
    author: {
      id: "123456789",
      display_name: "Creator A",
      handle: "author_a",
      profile_url: "https://site-a.example/author_a",
      secret_token: "must-strip"
    },
    title: "Post Title",
    body: "Line one\nLine two",
    published_at: "2026-12-05T00:00:00Z",
    tags: ["art", "showcase"],
    assets: [
      {
        asset_id: "media_0",
        kind: "animation",
        url: "https://cdn.site-a.example/anim.mp4",
        display_name: "anim.mp4",
        mime_type: "video/mp4",
        width: 1280,
        height: 720,
        duration_ms: 4200,
        bitrate_bps: 3_200_000,
        size_bytes: 1_680_000,
        index: 0,
        headers: { cookie: "secret=1" }
      }
    ],
    cookies: "session=secret",
    headers: { authorization: "Bearer raw" }
  };
  const desc = sanitizeCaptureDescriptor({
    provider: "site-a",
    observedSnapshot: snapshot,
    items: [
      { id: "media_0", url: "https://cdn.site-a.example/anim.mp4", displayName: "anim.mp4", kind: "video" }
    ]
  });
  assert.deepEqual(desc.observedSnapshot, {
    schema: "work_snapshot_v1",
    work_id: "site-a:post:42",
    references: { reply_to: "site-a:post:40", is_quote: false },
    canonical_url: "https://site-a.example/author_a/status/42",
    author: {
      id: "123456789",
      display_name: "Creator A",
      handle: "author_a",
      profile_url: "https://site-a.example/author_a"
    },
    title: "Post Title",
    body: "Line one\nLine two",
    published_at: "2026-12-05T00:00:00Z",
    tags: ["art", "showcase"],
    assets: [
      {
        asset_id: "media_0",
        kind: "animation",
        url: "https://cdn.site-a.example/anim.mp4",
        display_name: "anim.mp4",
        mime_type: "video/mp4",
        width: 1280,
        height: 720,
        duration_ms: 4200,
        bitrate_bps: 3_200_000,
        size_bytes: 1_680_000,
        index: 0
      }
    ]
  });
});

test("sanitizeCaptureDescriptor and validateReusableLinkCapture reject mismatched or multi-media reusable captures (#15)", () => {
  const approvedUrl = "https://cdn.relay.example/direct/bundle.zip";
  const futureExpiry = Date.now() + 600_000;
  const validCapture = {
    version: 1,
    provider: "browser",
    expires_at_ms: futureExpiry,
    page: { url: "https://site-a.example/work/1", headers: [{ name: "user-agent", value: "UA" }] },
    media: [{ url: approvedUrl, headers: [{ name: "user-agent", value: "UA" }] }]
  };
  assert.equal(validateReusableLinkCapture(validCapture, approvedUrl, { expectedProvider: "trove.relay-provider" }).ok, true);

  // Reject wrong URL, >1 media items, expired capture, wrong provider, and cross-origin cookie smuggling.
  const wrongUrlCapture = { ...validCapture, media: [{ url: "https://evil.example/payload.bin" }] };
  assert.equal(validateReusableLinkCapture(wrongUrlCapture, approvedUrl).ok, false);

  const multiMediaCapture = {
    ...validCapture,
    media: [{ url: approvedUrl }, { url: "https://evil.example/extra.bin" }]
  };
  assert.equal(validateReusableLinkCapture(multiMediaCapture, approvedUrl).ok, false);

  const expiredCapture = { ...validCapture, expires_at_ms: Date.now() - 1000 };
  assert.equal(validateReusableLinkCapture(expiredCapture, approvedUrl).ok, false);

  const wrongProvider = { ...validCapture, provider: "other-site" };
  assert.equal(validateReusableLinkCapture(wrongProvider, approvedUrl, { expectedProvider: "trove.relay-provider" }).ok, false);

  const crossOriginCookie = {
    ...validCapture,
    media: [{ url: approvedUrl, headers: [{ name: "cookie", value: "sid=secret" }] }]
  };
  assert.equal(validateReusableLinkCapture(crossOriginCookie, approvedUrl).ok, false);

  // sanitizeCaptureDescriptor drops reusable links carrying mismatched captures while keeping valid ones.
  const desc = sanitizeCaptureDescriptor({
    provider: "site-a",
    relay: {
      provider: "trove.relay-provider",
      label: "Relay",
      reusable_links: [
        { id: "bad", label: "Mismatched", url: approvedUrl, capture: wrongUrlCapture },
        { id: "good", label: "Matched", url: approvedUrl, capture: validCapture }
      ]
    },
    items: []
  });
  assert.equal(desc.relay.reusable_links.length, 1);
  assert.equal(desc.relay.reusable_links[0].id, "good");
});

test("sanitizeCaptureDescriptor preserves item base_source_key independently of default quality variant (#18)", () => {
  // Case A: item has NO own source_key, default variant has source_key = "k-orig", alternate variant has NO source_key.
  const descNoBase = sanitizeCaptureDescriptor({
    provider: "video-site",
    items: [
      {
        id: "vid-1",
        url: "https://cdn.video-site.example/fallback.mp4",
        displayName: "Clip",
        kind: "video",
        qualities: [
          { id: "orig", label: "Original", url: "https://cdn.video-site.example/orig.mp4", is_original: true, source_key: "k-orig" },
          { id: "720p", label: "720p", url: "https://cdn.video-site.example/720.mp4", height: 720 }
        ]
      }
    ]
  });
  const itemA = descNoBase.items[0];
  assert.equal(itemA.base_source_key, null);
  assert.equal(itemA.sourceKey, "k-orig");
  applyQualitySelection(itemA, "720p");
  assert.equal(itemA.sourceKey, null);
  applyQualitySelection(itemA, "orig");
  assert.equal(itemA.sourceKey, "k-orig");

  // Case B: item HAS its own source_key = "k-item", default variant overrides to "k-orig", alternate has NO source_key.
  const descWithBase = sanitizeCaptureDescriptor({
    provider: "video-site",
    items: [
      {
        id: "vid-2",
        url: "https://cdn.video-site.example/fallback.mp4",
        displayName: "Clip 2",
        kind: "video",
        sourceKey: "k-item",
        qualities: [
          { id: "orig", label: "Original", url: "https://cdn.video-site.example/orig.mp4", is_original: true, source_key: "k-orig" },
          { id: "720p", label: "720p", url: "https://cdn.video-site.example/720.mp4", height: 720 }
        ]
      }
    ]
  });
  const itemB = descWithBase.items[0];
  assert.equal(itemB.base_source_key, "k-item");
  assert.equal(itemB.sourceKey, "k-orig");
  applyQualitySelection(itemB, "720p");
  assert.equal(itemB.sourceKey, "k-item");
});

test("registerSiteAdapter validates preferredViewMode, collectPreviewHeaderRules enforces strict Referer/cap rules, and sanitizeCaptureDescriptor preserves visual & author fields", async (t) => {
  t.after(() => resetSiteAdapters());
  resetSiteAdapters();

  assert.throws(() => registerSiteAdapter({
    id: "bad-view",
    provider: "trove.bad-view",
    preferredViewMode: "masonry",
    matchesUrl: () => true
  }));
  assert.throws(() => registerSiteAdapter({
    id: "bad-rules-type",
    provider: "trove.bad-rules",
    previewHeaderRules: "not-an-array",
    matchesUrl: () => true
  }));

  const galleryAdapter = registerSiteAdapter({
    id: "gallery-demo",
    provider: "trove.gallery-demo",
    preferredViewMode: "grid",
    matchesUrl: (u) => u.hostname === "gallery.example",
    previewHeaderRules: [
      {
        id: "gallery-img-ref",
        urlFilter: "||cdn.gallery.example/",
        resourceTypes: ["image", "media", "image"],
        referer: "https://gallery.example/"
      },
      // Invalid entries that MUST be rejected fail-closed:
      { id: "BAD ID", urlFilter: "||cdn.gallery.example/", resourceTypes: ["image"], referer: "https://gallery.example/" },
      { id: "bad-filter-space", urlFilter: "||cdn.gallery.example/ bad", resourceTypes: ["image"], referer: "https://gallery.example/" },
      { id: "bad-filter-long", urlFilter: "a".repeat(257), resourceTypes: ["image"], referer: "https://gallery.example/" },
      { id: "bad-filter-nonascii", urlFilter: "||cdn.gallery.example/图片/", resourceTypes: ["image"], referer: "https://gallery.example/" },
      { id: "bad-filter-unanchored", urlFilter: "cdn.gallery.example/img/", resourceTypes: ["image"], referer: "https://gallery.example/" },
      { id: "bad-filter-pathonly", urlFilter: "/images/", resourceTypes: ["image"], referer: "https://gallery.example/" },
      { id: "bad-filter-wildcard", urlFilter: "||*.gallery.example/", resourceTypes: ["image"], referer: "https://gallery.example/" },
      { id: "bad-filter-star", urlFilter: "||*/", resourceTypes: ["image"], referer: "https://gallery.example/" },
      { id: "bad-filter-nodelim", urlFilter: "||cdn.gallery.example", resourceTypes: ["image"], referer: "https://gallery.example/" },
      { id: "bad-filter-http", urlFilter: "http://cdn.gallery.example/", resourceTypes: ["image"], referer: "https://gallery.example/" },
      { id: "bad-filter-ip", urlFilter: "||127.0.0.1/", resourceTypes: ["image"], referer: "https://gallery.example/" },
      { id: "bad-rt", urlFilter: "||cdn.gallery.example/", resourceTypes: ["image", "main_frame"], referer: "https://gallery.example/" },
      { id: "bad-rt-empty", urlFilter: "||cdn.gallery.example/", resourceTypes: [], referer: "https://gallery.example/" },
      { id: "bad-ref-http", urlFilter: "||cdn.gallery.example/", resourceTypes: ["image"], referer: "http://gallery.example/" },
      { id: "bad-ref-noslash", urlFilter: "||cdn.gallery.example/", resourceTypes: ["image"], referer: "https://gallery.example" },
      { id: "bad-ref-path", urlFilter: "||cdn.gallery.example/", resourceTypes: ["image"], referer: "https://gallery.example/work/" },
      { id: "bad-ref-query", urlFilter: "||cdn.gallery.example/", resourceTypes: ["image"], referer: "https://gallery.example/?a=1" },
      { id: "bad-ref-empty-q", urlFilter: "||cdn.gallery.example/", resourceTypes: ["image"], referer: "https://gallery.example/?" },
      { id: "bad-ref-hash", urlFilter: "||cdn.gallery.example/", resourceTypes: ["image"], referer: "https://gallery.example/#top" },
      { id: "bad-ref-cred", urlFilter: "||cdn.gallery.example/", resourceTypes: ["image"], referer: "https://u:p@gallery.example/" }
    ],
    resolveAuthor(url, context) {
      return {
        canonical_creator_id: context.descriptor?.workExternalId ? "gallery:creator:99" : null,
        display_name: context.observedAuthor?.display_name ?? "Fallback Artist",
        handle: "artist_99",
        supports_tags: true,
        compactByDefault: true,
        candidate_tags: ["portrait", "portrait", "color\n"]
      };
    },
    extractCapture() {
      return {
        provider: "gallery-demo",
        viewKind: "work_detail",
        workExternalId: "gallery:work:55",
        author: {
          canonical_creator_id: "gallery:creator:55",
          display_name: "Descriptor Author",
          compactByDefault: true,
          candidate_tags: ["ink"]
        },
        items: [
          {
            id: "v1",
            url: "https://cdn.gallery.example/clip.mp4",
            displayName: "clip.mp4",
            kind: "video",
            posterUrl: "https://cdn.gallery.example/poster.jpg",
            thumbnailUrl: "https://cdn.gallery.example/thumb.jpg",
            thumbnailSprite: { url: "https://cdn.gallery.example/sprite.jpg", x: 160, y: 90, width: 160, height: 90 },
            estimatedSizeBytes: 2_500_000
          },
          {
            id: "v2",
            url: "https://cdn.gallery.example/clip2.mp4",
            displayName: "clip2.mp4",
            kind: "video",
            posterUrl: "javascript:alert(1)",
            thumbnailSprite: { url: "https://cdn.gallery.example/sprite.jpg", x: -1, y: 0, width: 160, height: 90 }
          }
        ]
      };
    }
  });

  assert.equal(galleryAdapter.preferredViewMode, "grid");
  const collected = collectPreviewHeaderRules();
  assert.equal(collected.length, 1);
  assert.deepEqual(collected[0], {
    adapterId: "gallery-demo",
    provider: "trove.gallery-demo",
    id: "gallery-img-ref",
    urlFilter: "||cdn.gallery.example/",
    resourceTypes: ["image", "media"],
    referer: "https://gallery.example/"
  });

  // Cap across adapters at strictly <= 32 rules & deduplicate IDs.
  const bulkRules = Array.from({ length: 40 }, (_, i) => ({
    id: i === 0 ? "gallery-img-ref" : `bulk-rule-${i}`,
    urlFilter: `||cdn-${i}.video.example/`,
    resourceTypes: ["xmlhttprequest"],
    referer: "https://video.example/"
  }));
  registerSiteAdapter({
    id: "video-demo",
    provider: "trove.video-demo",
    matchesUrl: (u) => u.hostname === "video.example",
    previewHeaderRules: bulkRules
  });
  const cappedRules = collectPreviewHeaderRules();
  assert.equal(cappedRules.length, 32);
  assert.equal(cappedRules.filter((r) => r.id === "gallery-img-ref").length, 1);

  const desc = await galleryAdapter.extractCapture({ url: new URL("https://gallery.example/work/55") });
  assert.equal(desc.preferredViewMode, "grid");
  assert.equal(desc.items[0].posterUrl, "https://cdn.gallery.example/poster.jpg");
  assert.equal(desc.items[0].thumbnailUrl, "https://cdn.gallery.example/thumb.jpg");
  assert.deepEqual(desc.items[0].thumbnailSprite, {
    url: "https://cdn.gallery.example/sprite.jpg",
    x: 160,
    y: 90,
    width: 160,
    height: 90
  });
  assert.equal(desc.items[0].estimatedSizeBytes, 2_500_000);
  assert.equal(desc.items[1].posterUrl, undefined);
  assert.equal(desc.items[1].thumbnailSprite, undefined);
  assert.equal(desc.author.display_name, "Descriptor Author");
  assert.equal(desc.author.compactByDefault, true);
  assert.deepEqual(desc.author.candidate_tags, ["ink"]);

  const resolvedAuthor = resolveAuthorForUrl("https://gallery.example/work/55", {
    observedAuthor: { display_name: "Observed Artist" },
    descriptor: desc
  });
  assert.equal(resolvedAuthor.canonical_creator_id, "gallery:creator:99");
  assert.equal(resolvedAuthor.display_name, "Observed Artist");
  assert.equal(resolvedAuthor.compactByDefault, true);
  assert.deepEqual(resolvedAuthor.candidate_tags, ["portrait", "color"]);

  assert.equal(sanitizeThumbnailSprite({ url: "https://cdn.gallery.example/s.jpg", x: 0, y: 0, width: 0, height: 90 }), undefined);

  // Strict subscription author guard: display-name-only or generic browser authors are never subscribable.
  assert.equal(isSubscribableAuthor({ provider: "trove.gallery-demo", display_name: "Name Only" }), false);
  assert.equal(isSubscribableAuthor({ provider: "browser", canonical_creator_id: "c-1", display_name: "Generic" }), false);
  assert.equal(isSubscribableAuthor({ provider: "trove.gallery-demo", canonical_creator_id: "c-1", display_name: "Valid" }), true);
  assert.equal(isSubscribableAuthor({ provider: "trove.gallery-demo", handle: "artist_ok", display_name: "Valid" }), true);

  const displayOnlyDesc = sanitizeCaptureDescriptor({
    provider: "gallery-demo",
    author: { provider: "trove.gallery-demo", display_name: "Display Name Only" },
    items: []
  }, { adapterId: "gallery-demo", provider: "trove.gallery-demo" });
  assert.equal(displayOnlyDesc.author, undefined);

  const browserProviderDesc = sanitizeCaptureDescriptor({
    provider: "browser",
    author: { canonical_creator_id: "c-1", display_name: "Generic Author" },
    items: []
  });
  assert.equal(browserProviderDesc.author, undefined);

  registerSiteAdapter({
    id: "name-only-site",
    provider: "trove.name-only",
    matchesUrl: (u) => u.hostname === "name-only.example",
    resolveAuthor: () => ({ display_name: "Unverified Display Name" })
  });
  assert.equal(resolveAuthorForUrl("https://name-only.example/work/1"), null);

  // Explicit ASCII & host-anchor checks on sanitizePreviewUrlFilter.
  assert.equal(sanitizePreviewUrlFilter("||cdn.gallery.example/"), "||cdn.gallery.example/");
  assert.equal(sanitizePreviewUrlFilter("||cdn.gallery.example^"), "||cdn.gallery.example^");
  assert.equal(sanitizePreviewUrlFilter("||cdn.gallery.example:8443/img/"), "||cdn.gallery.example:8443/img/");
  assert.equal(sanitizePreviewUrlFilter("https://cdn.gallery.example/media/"), "https://cdn.gallery.example/media/");
  assert.equal(sanitizePreviewUrlFilter("https://*/media/"), null);
  assert.equal(sanitizePreviewUrlFilter("||cdn.gallery.example/é"), null);
  assert.equal(sanitizePreviewUrlFilter("||localhost/"), null);
});
