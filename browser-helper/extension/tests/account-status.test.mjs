import assert from "node:assert/strict";
import test from "node:test";
import { CredentialStatusView, validateCredentialStatus } from "../account-status.js";
import { statusFrame, statusId } from "./account-status-fixtures.mjs";

const now = 1_800_000_000_000;
const validate = (value) => validateCredentialStatus(value, statusId(1), now);

test("the exact Rust status projection preserves string revisions and platform peer components", () => {
  const input = statusFrame(now);
  input.bindings[0].members[0].peer_id = "__proto__";
  const output = validate(input);
  assert.deepEqual(output, input);
  assert.notEqual(output, input);
  assert.equal(output.bindings[0].credential_revision, "9007199254740993");
  assert.equal(Object.isFrozen(output.bindings[0].members[0]), true);
  input.bindings[0].label = "Changed after validation";
  assert.equal(output.bindings[0].label, "Synthetic account");
});

test("closed enum and exact object contracts reject unknown fields, script/material payloads and fake authentication", () => {
  for (const mutate of [
    (f) => { f.materials = [{ cookie: "must-not-leak" }]; },
    (f) => { f.script = "must-not-execute"; },
    (f) => { f.host_state = "saved"; },
    (f) => { f.failure = "raw-private-error"; },
    (f) => { f.bindings[0].collection = "constructor"; },
    (f) => { f.bindings[0].collection_error = "raw-private-error"; },
    (f) => { f.bindings[0].phase = "authenticated"; },
    (f) => { f.bindings[0].sync = "connected"; },
    (f) => { f.bindings[0].site_authentication = "verified"; },
    (f) => { f.bindings[0].headers = "must-not-leak"; },
    (f) => { f.bindings[0].members[0].delivery = "accepted"; },
    (f) => { f.bindings[0].members[0].secret = "must-not-leak"; },
    (f) => { Object.setPrototypeOf(f, { inherited: true }); },
    (f) => { Object.defineProperty(f.bindings[0], "__proto__", { value: {}, enumerable: true }); }
  ]) {
    const frame = statusFrame(now); mutate(frame);
    assert.throws(() => validate(frame));
  }
});

test("profile, identity, bounds, freshness and saved/confirmed invariants fail closed", () => {
  for (const mutate of [
    (f) => { f.version = 2; }, (f) => { f.type = "result"; }, (f) => { f.browser_id = statusId(9); },
    (f) => { f.host_instance_id = "not-a-uuid"; }, (f) => { f.sequence = 0; },
    (f) => { f.sequence = Number.MAX_SAFE_INTEGER + 1; }, (f) => { f.issued_at_ms++; f.expires_at_ms++; },
    (f) => { f.issued_at_ms -= 30000; f.expires_at_ms -= 30000; }, (f) => { f.expires_at_ms++; },
    (f) => { f.host_state = "closed"; }, (f) => { f.failure = "internal"; },
    (f) => { f.bindings[0].binding_revision = "0"; }, (f) => { f.bindings[0].account_revision = "01"; },
    (f) => { f.bindings[0].credential_revision = "9223372036854775808"; },
    (f) => { f.bindings[0].credential_revision = 1; }, (f) => { f.bindings[0].enabled = "true"; },
    (f) => { f.bindings[0].tab_id = -1; }, (f) => { f.bindings[0].provider = ""; },
    (f) => { f.bindings[0].provider = "x".repeat(129); }, (f) => { f.bindings[0].label = "界".repeat(342); },
    (f) => { f.bindings[0].saved = false; }, (f) => { f.bindings[0].members[0].peer_id = "private/route"; },
    (f) => { f.bindings[0].members[0].peer_id = "x".repeat(129); },
    (f) => { f.bindings[0].members[0].current_phase = "deleted"; },
    (f) => { f.bindings[0].members[0].confirmed_revision = "9007199254740993"; },
    (f) => { f.bindings[0].members[1].confirmed_revision = "1"; },
    (f) => { f.bindings[0].members.push(structuredClone(f.bindings[0].members[0])); },
    (f) => { f.bindings.push(structuredClone(f.bindings[0])); },
    (f) => { f.bindings.push({ ...structuredClone(f.bindings[0]), binding_id: statusId(5) }); }
  ]) {
    const frame = statusFrame(now); mutate(frame);
    assert.throws(() => validate(frame));
  }
});

test("binding/member count and whole-frame byte budgets are independently enforced", () => {
  const frame = statusFrame(now), binding = frame.bindings[0];
  binding.members = Array.from({ length: 64 }, (_, index) => ({ peer_id: `peer-${index}`, delivery: "pending", current_phase: "ready", confirmed_revision: null }));
  validate(frame);
  binding.members.push({ ...binding.members[0], peer_id: "overflow" });
  assert.throws(() => validate(frame));
  binding.members = [];
  frame.bindings = Array.from({ length: 16 }, (_, index) => ({ ...structuredClone(binding), binding_id: statusId(20 + index), account_id: statusId(40 + index) }));
  validate(frame);
  frame.bindings.push({ ...binding, binding_id: statusId(99), account_id: statusId(100) });
  assert.throws(() => validate(frame));
  frame.bindings.pop();
  for (const item of frame.bindings) item.members = Array.from({ length: 64 }, (_, index) => ({ peer_id: `peer-${index}`, delivery: "pending", current_phase: "ready", confirmed_revision: null }));
  assert.ok(Buffer.byteLength(JSON.stringify(frame)) > 32768);
  assert.throws(() => validate(frame));
});

test("complete view replacement clears stale/invalid/disconnected cards without accepting repeated sequences", () => {
  const cache = new CredentialStatusView(statusId(1));
  const first = statusFrame(now);
  assert.deepEqual(cache.read(now), { availability: "unavailable", frame: null });
  assert.equal(cache.accept(first, now), true);
  const copy = cache.read(now); copy.frame.bindings.length = 0;
  assert.equal(cache.read(now).frame.bindings.length, 1);
  assert.deepEqual(cache.read(now + 30000), { availability: "stale", frame: null });
  assert.equal(cache.accept(first, now), false);
  assert.deepEqual(cache.read(now), { availability: "invalid", frame: null });
  assert.equal(cache.accept({ ...first, sequence: 2 }, now), true);
  assert.equal(cache.accept({ ...first, sequence: 3, browser_id: statusId(9) }, now), false);
  assert.equal(cache.read(now).frame, null);
  assert.equal(cache.accept({ ...first, host_instance_id: statusId(8) }, now), true);
  const closed = { ...first, host_instance_id: statusId(8), sequence: 2, host_state: "closed", bindings: [] };
  assert.equal(cache.accept(closed, now), true);
  assert.deepEqual(cache.read(now), { availability: "closed", frame: closed });
  cache.clear();
  assert.deepEqual(cache.read(now), { availability: "disconnected", frame: null });
});

test("all local phases remain independent of delivery and website authentication", () => {
  for (const phase of ["missing", "ready", "conflict", "deleted", "bootstrapping"]) {
    const frame = statusFrame(now), binding = frame.bindings[0];
    binding.phase = phase; binding.saved = phase === "ready";
    for (const member of binding.members) member.current_phase = phase;
    const result = validate(frame).bindings[0];
    assert.equal(result.saved, phase === "ready");
    assert.equal(result.members[1].delivery, "confirmed");
    assert.equal(result.site_authentication, "unverified");
  }
});
