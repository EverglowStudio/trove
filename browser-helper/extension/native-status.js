const message = document.getElementById("native-status");
const permission = document.getElementById("native-permission");
const session = document.getElementById("native-session");
let tab;

try {
  const state = await chrome.runtime.sendMessage({ type: "native_status" });
  message.textContent = state.connected ? (state.busy ? "Trove is collecting the requested page."
    : "Connected to Trove. Start capture in Trove; no connection code or Send is needed.")
    : "Trove's browser connection is unavailable. Install the Trove browser connection on this computer.";
  [tab] = await chrome.tabs.query({ active: true, currentWindow: true });
  const url = new URL(tab.url);
  if (!/^https?:$/.test(url.protocol) || url.username || url.password || tab.incognito) throw new Error();
  document.getElementById("native-site").textContent = url.origin;
  permission.disabled = false;
} catch {
  permission.disabled = true;
}

permission.addEventListener("click", async () => {
  if (permission.disabled || !tab) return;
  const request = { origins: [`${new URL(tab.url).origin}/*`] };
  if (session.checked) request.permissions = ["cookies"];
  // Chrome requires this one-time permission request to originate in a gesture.
  const operation = chrome.permissions.request(request);
  permission.disabled = true;
  session.disabled = true;
  try {
    message.textContent = await operation ? "Site access allowed. Trove can now request this page directly."
      : "Site access was not allowed. No capture was started.";
  } catch { message.textContent = "Chrome could not grant site access. No capture was started."; }
  finally { permission.disabled = false; session.disabled = false; }
});
