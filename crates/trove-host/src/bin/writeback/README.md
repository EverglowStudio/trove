# Exact published-version acknowledgement

This product composition reuses writeback publication/receipt/ACK/retire, FileHost's
owned public gates, Owner Pair/metadata synchronization/PeerService, ManagedFiles and authenticated
FileService/FileHttp. It has no SQL, business publisher, second transfer protocol,
shared database file or persisted receiver receipt. The NAS role never opens the
Mac's writeback schema.

## Evidence flow

1. Mac FileHost reads a raw writeback page, then reads its same-database Owner state.
   The complete FileReceipt (operation, canonical Item, file hash/size/media type,
   catalog revision), session, source epoch and applied vector remain intact.
   This post-page vector is a conservative barrier, not the original commit vector.
2. Mac resolves its fixed saved NAS Pair, probes the real scoped PeerService and
   checks the configured node ID. ReceivePublished binds both node IDs and both
   live service generations, workspace and mount ID. The request has a 1 MiB
   control limit; file content is absent from the control protocol.
3. NAS verifies its own target identity and fixed Mac source, resolves its saved
   reverse Pair, probes Mac PeerService and checks the source epoch/vector. It
   waits for its local applied vector to cover the supplied barrier. Original
   metadata synchronization owns logical synchronization; NAS does not copy databases or replay Items.
4. For both current and superseded versions, NAS uses the public fixed remote for
   the original receipt's hash and size through the SAME ManagedFiles/CAS. It
   never persists SelectFile(true): that worker can otherwise resume downloads on
   reopen before this role's identity probe. No historical receipt is reconstructed
   from current metadata.
5. NAS awaits complete `ready_path` verification (all chunks, whole hash and
   durable CAS publication) and checks the local reader's exact manifest size,
   even on a local CAS hit. If the current Item still matches, the existing
   `item_mark_local_ready` records a verified fact while preserving local selection.
   NAS rechecks the Mac generation and returns the exact request plus NAS applied
   vector, verified hash, size and bytes.
6. Mac compares the entire returned request and proof, probes NAS identity again,
   then awaits `acknowledge_writeback(session, original_receipt)`. A later sweep
   calls the existing retire gate. V1 and V2 are independent acknowledgements,
   including consecutive local publications while NAS was offline.

### One-time browser captures

The local Mac browser provider enrolls its one-file Job in the Management binding
before receiving the ephemeral capture context. When ingest publishes the file,
Management retains the original target's Item, object revision, hash, size, media
type and Item batch UUID. When publication produces no new Item batch, the
receipt uses the capture command UUID. The command is also the Writeback session ID.
The pending binding protects the original hash through the file release gate,
including after Job compaction and subsequent edits to the Item.

The configured Mac coordinator sweeps these bindings alongside mount sessions.
It recovers an interrupted handoff from the Job's original target, samples the
local Owner fence after reading the receipt, and sends the same ReceivePublished
request as a mount publication. Matching Ready evidence and the final peer probe
allow an exact, idempotent acknowledgement on the binding. This removes the
capture's retention obligation and leaves byte reclamation to the usual release
checks. ReadAcknowledgements exposes the verified receipt.

The `capture::captured_publication_replays_through_writeback_after_a_lost_nas_reply`
case in `writeback_contract` runs with the `nas` feature. Supply a fresh
`TROVE_TEST_DATABASE_URL_FILE`, the production browser plugin's
`TROVE_BROWSER_BIN`, `TROVE_BROWSER_SHA256` and `TROVE_BROWSER_ARTIFACT`,
and `TROVE_BROWSER_TEST_PACKAGE` pointing to the web package with Playwright.
The test runs the extension scanner in a fresh Chrome profile, posts the
captured envelope through the loopback helper, then reads the original bytes
on both peers after compaction, Item replacement, a discarded reply and restart.

## Capacity, failures and ownership

NAS holds at most one active request and one current terminal result. The same
request observes active progress or reuses its current Ready; a different active
request gets ResourceExhausted. A failed terminal result is observed once, then
eligible for a fresh attempt. A different request replaces the terminal result.
Restart forgets it and checks actual identity, metadata and CAS facts again.
There is no unbounded history or durable "received" table.

Mac runs one coordinator. Page size is 128, receiver polling is 250 ms, control
RPC/identity probes have five-second bounds, and metadata observations have
thirty-second bounds. Pending failures retry with one-to-thirty-second
sweep backoff. Each sweep starts with an empty cursor because new session UUIDs
can sort before an earlier page. The fixed remote retains the shared thirty-second
per-RPC bound. Full file scans/transfers scale with file size: there is no invented
whole-file thirty-second completion or shutdown guarantee. An admitted scan is
awaited; an explicit transfer cancellation is followed by its real join.

Wrong identities, source epochs, receipt data or incomplete vectors never ACK.
Missing/corrupt bytes and network/unknown outcomes preserve Mac pending records.
writeback ACK and retire errors retain their FileHost types; local fatal failures and
server/join failures reach the role supervisor. Cleanup preserves first and
cleanup causes. Diagnostics use finite descriptions rather than secrets or raw
remote errors. Token/key files are read-only and private; no token enters stdout.

RPC observers own no transfer. Role supervisors retain joins when startup/close
observers disappear. On Mac, stop/join coordinator and listener precedes original
host/native close; newly published receipts from final native handle close stay
pending. NAS stops admission and joins receiver/servers before Owner/CAS close.
Once a local ACK is admitted it finishes through cancellation, and its error is
retained. A stopped observer cannot revoke an already committed ACK. These async
guarantees require the runtime to remain alive; forced termination is recovery.

**Identity boundary:** expected node and generation guard Receive/byte/ACK work.
Existing Owner reopen can restore metadata synchronization metadata synchronization before these
probes. This slice adds no strict-open metadata identity gate and cannot claim
zero metadata traffic to a saved Pair before expected-node verification.

## Prepared direct contracts

`tests/writeback_contract.rs` uses the same source modules as both roles.
The ordinary SQLite test initializes a real FileHost mount domain, closes it,
then exclusively opens that same closed root through public writeback/Store/CAS APIs
to publish consecutive V1 and V2. Reopened FileHost gates must return both exact
receipts still pending, reject the wrong version and every changed receipt field,
and refuse premature retirement. This directly exercises writeback persistence; it
does not fabricate a native mount or FSKit callbacks.

The ignored PG test uses a new dedicated PostgreSQL database and private temporary
TLS files. Actual Pair/metadata synchronization carries the metadata, and product ReceivePublished
pulls bytes through the real Mac listener. It checks wrong node/generation,
single active admission, dropped RPC/close observers, historical V1 with latest
V2, missing source CAS, same-size NAS CAS corruption, exact-size cache checks,
loss of the NAS before ACK, both-role reopen/generation changes, fresh fact checks,
and individual V1/V2 acknowledgements. Its final assertions read the real writeback
gate and full NAS content, not status or RPC counters. Filesystem fault injection
only renames/corrupts/restores this test's temporary blobs; it is explicit and
does not simulate an imaginary natural driver failure.

After central wiring and dependency integration, schedule these separately:

```sh
cargo test -p trove-host --features nas --test writeback_contract \
  offline_continuous_versions_reopen_as_exact_unacknowledged_writeback_receipts -- --exact
cargo test -p trove-host --features nas --test writeback_contract \
  exact_offline_versions_cross_real_pair_tls_cas_before_each_ack_and_survive_lost_observers \
  -- --exact --ignored --test-threads=1
```

The PG invocation requires centrally supplied `TROVE_TEST_DATABASE_URL_FILE`, a
temporary mode-0600 file naming a fresh empty isolated database. Missing input
fails explicitly. No default DSN, production credential, existing CAS or NAS is
used. The fixture creator owns database teardown. local-import provider artifacts are not needed
by this direct writeback test; the first-slice ingest contract still requires actual
local-import provider build receipts. Neither test has been run by this worker.

This is not Linux/NAS deployment, real FSKit writeback/syscall testing, IINA seek,
provider route egress, forced-power-loss or mixed-load performance evidence.
Those original NAS integration completion requirements remain open; the first read slice
and a passing local contract alone cannot complete NAS integration.

## Read-only Mac observations

The independent observation increment registers two unary methods on the **same
Mac TLS/Bearer listener**, with the same PeerService identity and fixed scope:

- `/trove.writeback.v1.WritebackObservation/ReadCurrent`
- `/trove.writeback.v1.WritebackObservation/ReadAcknowledgements`

Both reject forwarding headers and require `expected_mac { node_id,
service_generation }`. There is no new listener, token, database, configuration
flag or CLI command. The same-process read-only handle is
`MacRole::observations()`; its async methods accept/return the generated types in
`observation::api`. The NAS receiver has no observation service. The coarse
stdout watch remains progress only and can coalesce intermediate states.

`ReadCurrent { expected_mac, after, limit }` calls the original FileHost page
gate. Its response preserves the raw page cursor/exhaustion and same-source
post-page fence, with typed phases and an optional `PublishedState` containing
the **whole original FileReceipt** and durable `remote_acknowledged` bit. No
published state is returned for earlier phases. The bit does not store a remote
node/generation or Ready evidence: never label it with today's NAS identity.
Each sweep starts with an empty cursor; multiple pages are not an atomic
snapshot. An empty page or missing retired session does not prove an ACK.

`ReadAcknowledgements { expected_mac, after_sequence, limit }` returns either
an `AcknowledgementsPage` or `GenerationChanged { actual_source }`. Only the
original coordinator appends records, synchronously after its verified exact
writeback ACK await succeeds. Each record has a sequence and the original complete
`ReceivedPublished`: both peer identities/generations, scope/mount/session,
operation/canonical Item/file hash-size-media-type/catalog revision, source
epoch/post-page fence, NAS applied vector and full verified hash/size/bytes.
No read operation calls ReceivePublished, ACK, retire or a content transfer.
V1 and V2 remain separate records, including equal hashes with different
operation/session identities. This is an observation of a past authenticated
result, not a signed proof of future NAS retention.

The window holds at most **128 records and 4 MiB of encoded charge**; each charge
is the larger of protobuf and JSON sizes. It is not an RSS claim. Requests and
complete replies are limited to **1 MiB in both formats**, `limit` is 1..=128,
and a useful client default is 16. Complete entries are paged without truncating
receipts. A small conservative envelope reserve keeps a single retained record
readable; every complete reply is still measured exactly. A current page that
does not fit returns ResourceExhausted, so the caller can lower its limit without
silently skipping raw rows.

`head` is the last assigned sequence in this generation; `floor` is the last
unavailable sequence. When `after_sequence < floor`, the page explicitly returns
`gap { requested_after, unavailable_through }` alongside retained records.
`through` only advances over returned complete entries or the reported gap;
`exhausted` is relative to that response's head. A cursor beyond head is invalid.
Wrong fixed node and current-page generation yield FailedPrecondition. A window
generation change must be handled by rechecking the original fixed Mac node
through PeerIdentify and starting a new observation generation; it does not
repair the previous gap. Sequences use checked addition and never wrap. Sequence
exhaustion disables that window with ResourceExhausted; current writeback queries and
the business coordinator remain available.

Encoding/size failure after a successful ACK clears the observation window and
advances its floor, preserving an explicit gap. It cannot undo the writeback commit,
return a business failure or suppress normal retirement. If a process dies
between ACK commit and append, the observation may be absent: a surviving writeback
row can still show its durable bit, but a retired row and its remote identity
cannot be reconstructed. The window is volatile, not a persistent audit log.

Only one read is admitted at a time; overlapping requests fail immediately with
ResourceExhausted instead of queuing. Its bounded request-owned task/completion
survives an abandoned RPC observer. It is not another business worker. Close
seals read admission, joins the original coordinator, then stops/joins the
listener and drains the actual admitted read before host/native/Pair close.
The LAN layer's connection shutdown timeout is not treated as proof that a
FileHost gate drained. Unexpected read-task failures and cleanup errors remain
typed; normal invalid cursor/lifecycle/limit responses do not poison shutdown.
Slow or absent observers never pause ACK or retirement.

### Additional source-only contracts

`tests/writeback_observation_contract.rs` reuses the real original fixture. Its
ordinary SQLite/TLS contract checks exact current-page receipts/raw cursors,
identity/generation/limit rejection, single read admission, observer drop and
the original admitted read's result after role/listener drain. Two codec/sequence
boundary checks do not construct ACK evidence. Three **separate ignored fresh-PG
contracts** run actual Pair/metadata synchronization/TLS/CAS and the product coordinator: two exact
offline receipts through retirement/reopen; an explicitly injected observation
codec failure after a real ACK, with the gap and continued retirement; and 130
real writeback sessions, including identical CAS bytes with distinct receipts, forcing
the 128-record window to evict without pausing retirement. They consume the
typed observation API, not stdout watch or direct database queries. Each ignored
test needs its own newly provisioned `TROVE_TEST_DATABASE_URL_FILE`; never run all
three against the same database. The 130-session case has its own 180-second
completion bound; original ACK-contract assertions/timeouts are unchanged.

After central assembly, the ordinary target is
`cargo test -p trove-host --features nas --test writeback_observation_contract`.
Run each ignored name separately with `--exact --ignored --test-threads=1` and
its own fresh PG input. This worker has not built/generated/run these additions.
Existing Linux/Mac release and earlier ACK results do not verify this increment;
its affected consumers require new central evidence.
