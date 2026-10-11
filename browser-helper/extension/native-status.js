import { validatePermissionPlan } from "./credential-permissions.js";
import { HTTP_SITE_ORIGINS, sitePermissionRequest } from "./site-permissions.js";
import { describeObservationDiagnostics } from "./credential-observation-diagnostics.js";

const failureMessages = Object.freeze({
  resource_exhausted: "The authorized request exceeded its size or collection budget.",
  cancelled: "The authorized request was cancelled.",
  expired: "The authorization expired before collection finished.",
  permission_required: "The required site or session permission is missing.",
  page_not_found: "The authorized tab is unavailable.",
  page_changed: "The authorized page changed before collection finished.",
  no_media: "No supported media was found on the authorized page.",
  capture_failed: "The authorized collection failed.",
  permission_api: "Chrome could not check the required permissions.",
  tab_lookup_api: "Chrome could not read the authorized tab.",
  tab_query_api: "Chrome could not find the authorized tabs.",
  tab_inventory: "The matching tab list exceeded its limit or contained invalid identities.",
  page_script_api: "Chrome could not finish reading the authorized page.",
  capture_result: "The captured page result was invalid or exceeded its budget.",
  capture_headers: "The authorized page headers could not be collected.",
  credential_invalid: "The sign-in update failed validation.",
  credential_target: "The sign-in authorization was invalid or expired.",
  credential_rule: "The sign-in collection rule was invalid or unsupported.",
  credential_origin: "The current site did not match the authorized provider.",
  credential_tab: "The authorized sign-in tab was unavailable or unsupported.",
  credential_session: "The site session fields were invalid or incomplete.",
  credential_budget: "The sign-in update exceeded its budget.",
  credential_collection: "The authorized site session could not be collected.",
  credential_observation_scope: "The observed request did not match the authorized tab and request scope.",
  credential_observation_headers: "The observed request did not contain the required valid session headers.",
  credential_observation_material: "The site request did not contain the expected sign-in fields.",
  credential_observation_budget: "Too many or oversized session requests were observed.",
  credential_observation_response_scope: "The response did not match the authorized pending request.",
  credential_observation_response_status: "The observed response was unsuccessful or required a browser challenge.",
  credential_observation_response_order: "Chrome did not report all required response events.",
  credential_observation_network: "The observed request failed before completion.",
  credential_observation_navigation: "A page change interrupted session collection.",
  credential_observation_unavailable: "The retained session request was unavailable or expired before collection.",
  cookie_required_missing: "A required session cookie was missing.",
  cookie_duplicate: "A session cookie that must be unique was duplicated.",
  cookie_name: "A sign-in cookie name was unsupported or malformed.",
  cookie_value: "A sign-in cookie value was unsupported or malformed.",
  cookie_budget: "The sign-in cookies exceeded their count or size budget.",
  cookie_store: "The authorized tab's cookie store was unavailable, ambiguous or changed.",
  cookie_scope: "A sign-in cookie was outside the authorized domain or path.",
  cookie_partition: "Partitioned sign-in cookies are unsupported.",
  cookie_shape: "The sign-in cookie result had an unsupported shape.",
  cookie_store_api: "Chrome could not read the authorized tab's cookie stores.",
  cookie_read_api: "Chrome could not read the authorized tab's cookies."
});

const message = document.getElementById("native-status");
const permission = document.getElementById("native-permission");
const site = document.getElementById("native-site");
const collection = document.getElementById("native-collection");
const access = document.getElementById("native-access");
let tab, plan, ready = false, requesting = false, revision = 0;
let observationDiagnostics = "";

function describePlan(value) {
  const { capability, parameters } = value.collection.collector;
  const detail = capability === "cookies_v1"
    ? `Read cookies for this page: ${parameters.names?.join(", ") ?? "all matching cookies"}.`
    : `Observe this tab's successful GET requests to ${parameters.scope.origin}${parameters.scope.path}${parameters.scope.path_match === "prefix" ? "…" : ""}.\nHeaders: ${[...parameters.scope.required_headers, ...parameters.scope.optional_headers].join(", ")}.`;
  const special = capability === "token_identity_v1" ? "\nRead the site's current account identity using the token identity collector."
    : capability === "session_capture_v1" ? "\nCapture the site's short-lived session using the session capture collector." : "";
  return `${value.rule_ref.provider} · ${value.origin}\n${detail}${special}\nReturn: ${value.collection.fields.map((field) => field.id).join(", ")}.`;
}

function requiredForSelection() {
  if (plan) return validatePermissionPlan(plan).permissions;
  const origin = new URL(tab.url).origin;
  return { origins: [`${origin}/*`] };
}

async function renderScope() {
  const current = ++revision;
  permission.disabled = true;
  if (!ready || requesting) return;
  permission.textContent = "Checking access…";
  access.textContent = "Checking Chrome permissions…";
  try {
    const required = requiredForSelection();
    site.textContent = `Website permission: ${HTTP_SITE_ORIGINS.join(", ")}\nCurrent capture scope: ${required.origins.join(", ")}`;
    collection.textContent = [plan ? describePlan(plan) : "", observationDiagnostics].filter(Boolean).join("\n\n");
    collection.hidden = !collection.textContent;
    const [allSites, granted] = await Promise.all([
      chrome.permissions.contains(sitePermissionRequest()),
      chrome.permissions.contains(required)
    ]);
    if (current !== revision || requesting) return;
    // Revalidate a pending plan after the asynchronous Chrome lookup as well.
    requiredForSelection();
    access.textContent = allSites ? "All HTTP/HTTPS websites and required sign-in access are already authorized."
      : granted ? "This site's required access is already authorized. The optional all-website and sign-in grant is not complete."
        : "This site's required access is not authorized. Allow HTTP/HTTPS websites and required sign-in access once.";
    permission.textContent = allSites ? "Already authorized" : "Allow all HTTP/HTTPS sites";
    permission.disabled = allSites;
  } catch {
    if (current !== revision) return;
    permission.disabled = true;
    permission.textContent = "Access unavailable";
    access.textContent = "Could not check site access or the permission plan expired. Reopen this popup or start a new authorization in Trove.";
  }
}

chrome.permissions.onAdded.addListener(renderScope);
chrome.permissions.onRemoved.addListener(renderScope);

try {
  const state = await chrome.runtime.sendMessage({ type: "native_status" });
  observationDiagnostics = describeObservationDiagnostics(state.observation_diagnostics);
  collection.textContent = observationDiagnostics;
  collection.hidden = !collection.textContent;
  message.textContent = state.connected ? (state.busy ? "Trove is collecting the authorized tab. Token sites need a normal website API request during this authorization."
    : "Browser bridge connected. Account availability and saving are shown separately below.")
    : "Trove's browser connection is unavailable. Install the Trove browser connection on this computer.";
  if (state.connected && !state.busy && typeof state.last_failure === "string"
      && Object.hasOwn(failureMessages, state.last_failure)) {
    message.textContent += ` Collection diagnostic: ${failureMessages[state.last_failure]}`;
  }
  [tab] = await chrome.tabs.query({ active: true, currentWindow: true });
  const url = new URL(tab.url);
  if (!/^https?:$/.test(url.protocol) || url.username || url.password || tab.incognito || tab.pendingUrl) throw new Error();
  if (state.connected && !state.busy && state.last_failure === "permission_required" && state.permission_plan) {
    plan = validatePermissionPlan(state.permission_plan);
    if (plan.tab_id !== tab.id || plan.origin !== url.origin) throw new Error();
  }
  ready = true;
  await renderScope();
} catch {
  permission.disabled = true;
  permission.textContent = "Access unavailable";
  access.textContent = "Open an HTTP/HTTPS page or start a new authorization in Trove to check site access.";
}

permission.addEventListener("click", async () => {
  if (permission.disabled || !tab) return;
  let operation;
  try {
    // Keep the Chrome permission request in this actual click stack. Reading a
    // status or a rule never grants access, collects material or retries a call.
    requiredForSelection();
    operation = chrome.permissions.request(sitePermissionRequest());
  } catch {
    permission.disabled = true;
    message.textContent = "The permission plan is unavailable. Start a new authorization in Trove.";
    return;
  }
  permission.disabled = true;
  requesting = true;
  try {
    message.textContent = await operation ? "HTTP/HTTPS website access allowed. Wait for Trove to bind and save automatically. No collection was started or retried by this permission grant; saving a sign-in does not verify authentication."
      : "Site access was not allowed. No capture was started.";
  } catch { message.textContent = "Chrome could not grant site access. No capture was started."; }
  finally { requesting = false; await renderScope(); }
});
