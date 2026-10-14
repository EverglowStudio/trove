export const statusId = (n) => `00000000-0000-4000-8000-${String(n).padStart(12, "0")}`;

export function statusFrame(now = Date.now()) {
  return { version: 1, type: "credential_status", browser_id: statusId(1), host_instance_id: statusId(2), sequence: 1,
    issued_at_ms: now, expires_at_ms: now + 30_000, host_state: "live", failure: null, bindings: [{
      binding_id: statusId(3), binding_revision: "1", account_id: statusId(4), account_revision: "1", provider: "trove.synthetic",
      label: "Synthetic account", enabled: true, tab_id: 7, collection: "saved", collection_error: null, saved: true,
      credential_revision: "9007199254740993", phase: "ready", sync: "pending", site_authentication: "unverified",
      members: [{ peer_id: "nas-main", delivery: "pending", current_phase: "ready", confirmed_revision: null },
        { peer_id: "desktop.2", delivery: "confirmed", current_phase: "ready", confirmed_revision: "9007199254740993" }]
    }] };
}

export const liveStatus = (frame = statusFrame()) => ({ availability: "live", frame });
