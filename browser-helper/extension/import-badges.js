(() => {
  "use strict";

  if (window !== window.top || globalThis.troveImportBadgesActive ||
      typeof globalThis.troveImportedCards !== "function" || !chrome.runtime?.id) return;

  const BATCH_SIZE = 32;
  const REFRESH_MS = 25_000;
  const SIZE = 22;
  const host = document.createElement("div");
  host.style.cssText = `
    all: initial !important; position: fixed !important; inset: 0 !important;
    z-index: 2147483647 !important; pointer-events: none !important;
    contain: strict !important; overflow: hidden !important;
  `;
  const shadow = host.attachShadow({ mode: "closed" });
  const sheet = new CSSStyleSheet();
  sheet.replaceSync(`
    span {
      position: absolute; top: 0; left: 0; width: ${SIZE}px; height: ${SIZE}px;
      border-radius: 50%; box-sizing: border-box; pointer-events: none;
      background: linear-gradient(145deg, #24c980, #048255);
      border: 1.5px solid white;
      box-shadow: 0 1px 5px #001e2652, 0 0 0 1px #003e2826;
    }
    span::after {
      content: ""; position: absolute; left: 50%; top: 44%;
      width: 9px; height: 5px; border: solid white; border-width: 0 0 2.5px 2.5px;
      transform: translate(-50%, -50%) rotate(-45deg);
    }
  `);
  shadow.adoptedStyleSheets = [sheet];

  const marks = new Map();
  const nearby = new Set();
  let cards = new Map();
  let details = [];
  let results = new Map();
  let page = location.href;
  let querying = false;
  let dirty = true;
  let frame = null;
  const events = new AbortController();
  const { signal } = events;

  function schedule() {
    if (!signal.aborted && frame === null && !document.hidden) frame = requestAnimationFrame(render);
  }

  function rescan() {
    dirty = true;
    schedule();
  }

  const sizes = new ResizeObserver(schedule);
  const proximity = new IntersectionObserver((changes) => {
    for (const { target, isIntersecting } of changes) {
      if (isIntersecting && cards.has(target)) {
        nearby.add(target);
        sizes.observe(target);
      } else {
        nearby.delete(target);
        sizes.unobserve(target);
      }
    }
    schedule();
  }, { rootMargin: "240px" });

  // Discover identities on DOM changes. Scrolling only measures the nearby subset.
  function scan() {
    const next = new Map();
    try {
      for (const { element, href, postId, detail } of globalThis.troveImportedCards()) {
        if (typeof href !== "string" || href.length > 2048 || !/^https?:\/\//i.test(href) ||
            !URL.canParse(href) || (!element && !detail) || (element && !element.isConnected)) continue;
        if (next.get(element)?.entry.detail) continue;
        const entry = { href };
        if (typeof postId === "string") entry.postId = postId;
        if (detail === true) entry.detail = true;
        next.set(element, { entry, key: JSON.stringify(entry) });
      }
    } catch {
      next.clear();
    }
    for (const element of cards.keys()) {
      if (!element || next.has(element)) continue;
      proximity.unobserve(element);
      nearby.delete(element);
      sizes.unobserve(element);
    }
    for (const element of next.keys()) {
      if (element && !cards.has(element)) proximity.observe(element);
    }
    cards = next;
    details = [...cards.values()].filter(({ entry }) => entry.detail);
    dirty = false;
  }

  function paint(positions) {
    for (const [element, mark] of marks) {
      if (!positions.has(element)) {
        mark.remove();
        marks.delete(element);
      }
    }
    // The shared DOM must look identical for hits, misses and unbound libraries.
    if (!host.isConnected) document.documentElement.append(host);
    for (const [element, position] of positions) {
      let mark = marks.get(element);
      if (!mark) {
        mark = document.createElement("span");
        mark.setAttribute("role", "img");
        mark.setAttribute("aria-label", "已导入");
        mark.lang = "zh-CN";
        marks.set(element, mark);
        shadow.append(mark);
      }
      if (mark.style.translate !== position) mark.style.translate = position;
    }
  }

  async function query(batch) {
    const current = results;
    querying = true;
    let imported = [];
    try {
      const reply = await chrome.runtime.sendMessage({
        type: "import_badges", entries: batch.map(({ entry }) => entry),
      });
      if (Array.isArray(reply?.imported) && reply.imported.length <= batch.length &&
          reply.imported.every((index) => Number.isInteger(index) && index >= 0 && index < batch.length)) {
        imported = reply.imported;
      }
    } catch (error) {
      if (!chrome.runtime?.id || /extension context invalidated/i.test(error?.message)) {
        stop();
        return;
      }
    }
    // Never paint from a reply. The next frame joins hits to the latest card identities.
    if (current !== results) return;
    batch.forEach(({ key }, index) => current.set(key, imported.includes(index)));
    querying = false;
    schedule();
  }

  function render() {
    frame = null;
    if (!chrome.runtime?.id) return stop();
    if (document.hidden) return;
    if (location.href !== page) return refresh();
    if (dirty) scan();

    const { clientWidth: width, clientHeight: height } = document.documentElement;
    const positions = new Map();
    const wanted = new Map();
    const margin = [];
    function request(card) {
      if (!querying && !results.has(card.key) && wanted.size < BATCH_SIZE) wanted.set(card.key, card);
    }
    for (const card of details) request(card);
    if (results.get(cards.get(null)?.key)) {
      positions.set(null, `${width - SIZE - 16}px ${height - SIZE - 16}px`);
    }
    for (const element of nearby) {
      if (!element.isConnected || !element.checkVisibility({ checkOpacity: true, checkVisibilityCSS: true })) continue;
      const card = cards.get(element);
      const rect = element.getBoundingClientRect();
      if (rect.width < SIZE || rect.height < SIZE) continue;
      if (rect.right <= 0 || rect.bottom <= 0 || rect.left >= width || rect.top >= height) {
        margin.push(card);
        continue;
      }
      request(card);
      if (!results.get(card.key)) continue;
      const inset = Math.min(7, Math.max(0, (Math.min(rect.width, rect.height) - SIZE) / 2));
      const x = Math.round(rect.right - SIZE - inset);
      const y = Math.round(rect.bottom - SIZE - inset);
      if (x >= 0 && y >= 0 && x + SIZE <= width && y + SIZE <= height) {
        positions.set(element, `${x}px ${y}px`);
      }
    }
    paint(positions);
    for (const card of margin) request(card);
    if (wanted.size) void query([...wanted.values()]);
  }

  function refresh() {
    if (!chrome.runtime?.id) return stop();
    results = new Map();
    querying = false;
    page = location.href;
    paint(new Map());
    rescan();
  }

  function onMessage(message) {
    if (message?.type === "refresh_import_badges") refresh();
  }

  function stop() {
    if (signal.aborted) return;
    events.abort();
    clearInterval(timer);
    cancelAnimationFrame(frame);
    mutations.disconnect();
    sizes.disconnect();
    proximity.disconnect();
    results = new Map();
    host.remove();
    if (chrome.runtime?.id) chrome.runtime.onMessage.removeListener(onMessage);
    delete globalThis.troveImportBadgesActive;
  }

  globalThis.troveImportBadgesActive = true;
  const mutations = new MutationObserver(rescan);
  mutations.observe(document, {
    childList: true, subtree: true,
    attributeFilter: ["href", "src", "data-src", "hidden", "aria-hidden", "data-post-id", "id", "class", "data-testid", "data-bg", "data-background"]
  });
  window.addEventListener("scroll", schedule, { capture: true, passive: true, signal });
  window.addEventListener("resize", rescan, { signal });
  window.addEventListener("load", schedule, { capture: true, signal });
  window.navigation?.addEventListener("currententrychange", () => {
    if (location.href !== page) refresh();
    else rescan();
  }, { signal });
  document.addEventListener("visibilitychange", refresh, { signal });
  chrome.runtime.onMessage.addListener(onMessage);
  const timer = setInterval(refresh, REFRESH_MS);
  schedule();
})();
