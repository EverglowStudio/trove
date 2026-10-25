# Explicit remote MP4 remux

`RemoteRemuxClient` borrows the existing authenticated `Client` and its lifetime.
It is cloneable and does not create or close a connection. Direct clients require
the owning host's API; `x-weft-remote` and `x-weft-pair` proxy routes are rejected.
Register `api::RemoteRemux` on the host's existing router with `register` and the
host's normal authorization. The fixed service paths are
`/trove.library.remux.v1.RemoteRemux/{Probe,Remux,CancelAndWait}`.

`probe(VideoSourceRequest)` returns actual source facts and the worker/tool identity.
`remux(RemuxRequest)` requests MP4 stream copy of explicitly selected source indices.
There is no path, argv, arbitrary operation, job key, tool execution instruction or
fallback transcoder in this API. `ToolFingerprint` is a portable DTO with the same
version and two BLAKE3 fields as media derivation; no Unix-only worker dependency is introduced.
`PreviewFailure` and its finite cause codes are the existing public preview types.

Every protobuf record has a checked `TryFrom` conversion in both directions.
`validate()` checks structural invariants; `RemuxRequest::validate_for(&receipt)`
additionally verifies the complete source/producer and selected actual indices,
rejecting absent or `Other` streams. It does not sort, deduplicate or guess tracks.
Probe preserves actual index/order, including indices that cannot be selected by
media derivation. The host must recheck the actual source and trusted producer, and validate
selection against fresh facts before invoking the original media derivation/weft-ingest path.

Control messages remain at most 16 KiB, frames at most 32 KiB, and the complete
control uses one 240-second deadline. Sources are at most 512 MiB and outputs at
most 128 MiB; recipe version is one. A selection contains one to eight strictly
increasing distinct indices at most 127. Probe has one to 128 distinct streams.
Versions/codecs are nonempty, NUL-free UTF-8 with at most 256 bytes; time bases
have at most 32 bytes and positive numerator/denominator at most 1e9. Present
numeric facts are nonzero. Hashes are 64 lowercase hex characters; scope, UUID
and file metadata retain the existing library identity conventions. Combined
wire size is checked at each envelope; excess data is rejected, never truncated.
Failure retains one primary and at most 31 ordered cleanup causes.

The client yields exactly `Accepted -> Finished -> EOF`. It compares the accepted
request and entire finished operation and withholds **every** Finished until the
stream has normal EOF. Missing/extra frames, mismatches, invalid fields, oversize
messages and failed trailers cannot deliver a successful receipt. `Probed` only
answers its exact Probe source. `Ready` only answers Remux with the exact producer
and selection. Its output Item ID must differ from the original; equal CAS hashes
require equal sizes, and actual publication verification remains the host's responsibility.
`published_file` retains the exact weft-ingest MIME, including `application/octet-stream`;
the consuming media layer may apply `video/mp4` only after comparing metadata.

Keep both the in-flight start future and returned stream owned during detachment
or cancellation. `cancel_and_wait(operation)` returns a matching typed completion;
the caller must separately retain the original stream through normal EOF and
reconcile the two terminal values. NotFound, deadline, connection loss, stream
drop and HTTP `Client::close` are not remote cleanup acknowledgements. This module
does not claim TCP disconnection proves worker drain.

These DTOs are authenticated host receipts, not local `ReadyDerivation` proofs.
Actual CAS/weft-ingest/Item verification and process cleanup belong to the host; Library
must reread both source and output and retain its normal media/close ownership.
The source contracts exercise real Connect routing over the existing byte bridge
without sockets or media. They do not establish product playback, worker drain,
NAS operation or completed Runtime integration.
