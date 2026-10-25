# Image preview control

`trove_core::library::preview` carries one fixed operation: a whole-image
thumbnail, frame zero, maximum edge 1024, recipe version 1. A request contains
the Trove workspace, original Item ID and its complete expected `ItemFile`
(`hash`, `size`, `media_type`). It cannot select tools, an output Item, a tile,
or a different recipe. The authenticated native host supplies those capabilities.

`ImagePreviewClient::new(client)` borrows the Library's existing Weft
`Client::connection()` and `Client::run()` domain. It preserves the transport,
origin, TLS and authentication configuration and owns no additional HTTP client.
Direct clients use the owning host's Rust method instead. Proxy routing headers
`x-weft-remote` and `x-weft-pair` are explicitly unsupported; a resolved paired
connection is supported. Dropping this wrapper does not close its borrowed Client.

```rust,ignore
use trove_core::library::preview::{ImagePreviewClient, ThumbnailRequest};

let preview = ImagePreviewClient::new(library_client.clone())?;
let events = preview.thumbnail(ThumbnailRequest {
    workspace_id,
    source_item_id,
    expected,
}).await?;
// An owned Library task must consume events through completion and stream end.
```

`Thumbnail` is a server stream with exactly `Accepted(PreviewOperation)` followed
by `Finished(PreviewFinished)` and a successful protocol end. Acceptance supplies
the transient producer/operation/request identity for the unary `CancelAndWait`.
This is not a durable job key or a resume token. Missing operations and transport
errors cannot acknowledge cleanup.

Accepted confirms registration of the owned host slot, not that media derivation has started.
The host reads source metadata before admission. A VersionChanged or NotReady
preflight result can settle that slot as a typed failed Finished without starting
media derivation. Structural validation, authorization and capacity rejection remain Connect
errors. The client does not guess a business category from FailedPrecondition.

The client validates every message and compares the complete accepted request,
then the complete operation on completion. It withholds `Finished` until it has
also consumed normal EOF. Empty streams, missing/extra events, failed trailers,
unknown fields or failure codes, missing oneofs, invalid identity, and unsupported
recipe values never become a deliverable result. Both generated messages and
domain DTOs have fallible conversions; public DTO `validate()` methods provide
the same structural checks for direct Rust callers. Limits are enforced on the
actual generated Connect calls and on the typed projections.

Only the new routes have a 16 KiB protobuf control budget (plus Connect's five
framing bytes), a 32 KiB decoded frame/element budget, two events and a 240-second
control deadline. One local deadline covers establishment and consumption of
the entire Thumbnail stream, including EOF. CancelAndWait has its own bounded
240-second wait. The existing Client configuration and unrelated route deadlines
are unchanged. Deadline expiry returns Unavailable with cleanup unconfirmed;
an unavailable transport or dropped future is never converted to Finished.

`PreviewFailure` contains a finite `primary` category and an ordered `cleanup`
vector. Hosts flatten nested cleanup errors in primary-first leaf order, retaining
every category, including repeated ones. At most 32 total causes are accepted;
overflow is rejected, never silently truncated. Paths, tool output, credentials
and arbitrary diagnostics have no wire fields.

`ReadyPreview` is an authenticated host publication receipt, not a
`weft_media_derive::ReadyDerivation`. The host must verify the actual media derivation/weft-ingest
completion, publication Item and local verified bytes. The Library must re-read
the source and output metadata, compare complete files, and check its current
selection before opening preview bytes. `published_file` retains the exact
persisted MIME, including `application/octet-stream`; the fixed thumbnail
contract supplies the display MIME `image/png` separately. Only that output
becomes `Representation::Preview` with the original CAS hash as its lineage.
No conversion here claims durable Ready, changes Item metadata or reads CAS.

A Thumbnail receipt may identify its source Item as output only when its complete
`published_file` equals the request's expected `ItemFile`, including the persisted
MIME. An idempotent thumbnail of a published thumbnail can reuse that same weft-ingest
target; the host still verifies the Completed job/request/recipe, target intent,
metadata, local Ready/CAS and original again. The receipt keeps the actual Item
and file; the Library keeps Preview lineage. `reused` telemetry grants no exception.
Tile still requires a distinct output Item, even when the complete files match.

The Library owns the start future even if cancellation arrives before Accepted.
After acceptance it can drive CancelAndWait concurrently with the original
stream, await both, and compare their terminal results. It must settle this
control work before closing the Client. Host close and observer-drop handling
belong to the host adapter: drop only signals cancellation; the host retains and
joins the actual derivation. Library/host cleanup is not supplied by a managed
watch or by dropping a Connect response.

The public `api` module contains the generated `ImagePreview` server trait,
`ImagePreviewExt`, client and wire messages. `register(router, Arc<adapter>)`
registers the service on the host's existing router with these route limits.
The adapter must enforce its existing authorization boundary and proxy rejection,
register its bounded owned slot before Accepted, and hold real completion through
cancellation and close. `RequestContext` provides headers and deadlines; it does
not provide a cancellation token. Use `request.to_owned_message().try_into()?`
and `api::PreviewEvent::try_from(event)` at the adapter boundary. Generated source
is included from `OUT_DIR` and is never hand-maintained.

Contract source covers actual protobuf encode/decode and the generated Connect
client/server through Weft's byte bridge, with no database or network service.
It checks ordering, identity, missing/unknown messages, budgets, cancellation,
EOF, cleanup categories, parent Client lifetime and control deadlines. Its
synthetic publication fields exercise serialization only; host media derivation publication,
Library metadata validation, browser behavior and visible previews require their
separate product contracts. This source-only handoff has not run generation,
compilation or these contracts.
