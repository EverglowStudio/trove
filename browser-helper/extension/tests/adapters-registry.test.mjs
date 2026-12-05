import assert from "node:assert/strict";
import test from "node:test";
import {
  registerSiteAdapter,
  unregisterSiteAdapter,
  resetSiteAdapters,
  listSiteAdapters,
  matchSiteAdapter,
  resolveAuthorForUrl,
  collectPassiveObserverConfigs
} from "../adapters/registry.js";
import { hasPageAdapter } from "../page-capture.js";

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
