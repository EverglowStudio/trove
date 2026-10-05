// Executed only in the active tab after the user clicks Scan. No persistent script.
export function capturePage() {
  const clean = (value, limit) => Array.from(String(value).replace(/[\u0000-\u001f\u007f-\u009f]/g, " ").trim()).slice(0, limit).join("");
  const media = [];
  const seen = new Set();
  let byteBudget = 0;
  const walker = document.createTreeWalker(document.documentElement, NodeFilter.SHOW_ELEMENT);
  for (let count = 0; count < 4096 && media.length < 128; count++) {
    const node = walker.nextNode();
    if (!node) break;
    const tag = node.tagName;
    if (!["IMG", "VIDEO", "AUDIO"].includes(tag)) continue;
    const raw = node.currentSrc || node.src;
    if (!raw || raw.length > 16 * 1024) continue;
    let url;
    try { url = new URL(raw, document.baseURI); } catch { continue; }
    if (!["http:", "https:"].includes(url.protocol) || url.username || url.password) continue;
    url.hash = "";
    if (seen.has(url.href)) continue;
    if (url.pathname.toLowerCase().endsWith(".m3u8") || url.pathname.toLowerCase().endsWith(".mpd")) continue;
    byteBudget += new TextEncoder().encode(url.href).length;
    if (byteBudget > 200 * 1024) break;
    seen.add(url.href);
    const fallback = `${tag.toLowerCase()}-${media.length + 1}`;
    media.push({ url: url.href, display_name: clean(node.getAttribute("alt") || node.getAttribute("title") || fallback, 120) || fallback });
  }
  return { url: location.href, title: clean(document.title, 240) || "Captured page", user_agent: navigator.userAgent, media };
}
