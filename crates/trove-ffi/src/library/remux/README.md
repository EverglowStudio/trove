# Remote video probe and explicit MP4 remux

`TroveLibrary::probe_video(original)` accepts a live source-only Original from the
same Library and admitted page revision. `TroveLibraryVideoProbe::streams()` exposes
bounded actual source indices and facts. The opaque object retains that Original,
owner, revision and validated Core receipt. It has no public constructor or mutable
source/producer fields. Probe does not open a parser, consume another media slot or
create a publication.

`TroveLibrary::remote_remux(probe, indices)` accepts one to eight ascending unique
actual indices (at most 127), present in the receipt and not of kind Other. The
request uses the retained source and producer. UI selection is draft state only;
it must not replace source indices with row positions or guess default tracks.

Both commands use the existing Library command owner, authenticated Client,
foreground/thumbnail drain, five media slots and close lifecycle. Native Local
without a trusted Host capability is explicitly Unsupported. Pair and Web use the
same portable RemoteRemuxClient. This module changes no image protocol, media
budget, Range implementation, tool configuration, worker or weft-ingest publisher.

Once started, the exact start future and original event stream remain owned even
when the observer detaches before Accepted. Original close, navigation, source
metadata changes observed through the existing Library watch and Library close
cancel and join the work. Cancellation reconciles CancelAndWait with the original
Finished and normal EOF. A mismatched reply, broken stream or unknown ACK keeps
control uncertain and blocks subsequent foreground work. NotFound is usable only
alongside the validated original Finished and normal EOF. TCP disconnect is not
a drain acknowledgement. Ordered typed primary/cleanup failures remain available
in Library close; HTTP Client local drain does not imply remote cleanup ACK.

Before replacement, the Library re-reads the source and output ItemFile and compares
the complete persisted publication including its weft-ingest MIME. It closes the Original,
reserves an existing slot and opens the fixed output through Native/Web open_fixed.
A late open is still registered, rechecked and drained if stale or detached. Only
the media presentation uses `video/mp4` and Remux lineage; item, entry and display
name remain the Original's. No Item is rewritten and no ReadyDerivation or
Media.derivation proof is manufactured. A completed publication winning cancellation
is left intact but not selected.

Consumers must keep the original renderer/byte pump alive until Rust close finishes.
Cancel through Original begin_close or the existing Library lifecycle, retain the
pending call and close/dispose late media. Do not serialize close behind the same
pending call whose renderer must handle that close. Reopen the saved Original
explicitly to play the original bytes.

`tests/library_remux_contract.rs` is a real Connect/Item/CAS/Range contract with a
controlled typed peer. Its bounded synthetic CAS data and receipts are not playable
video and do not establish media derivation execution, weft-ingest publication, decoding, packet equality
or browser playback. Those require the central Host/worker/product validation.

One separately ignored central contract,
`actual_host_probe_remux_library_range_and_full_completed_reuse`, uses the frozen
media fixture `video-1080p` row, explicitly supplied tools and the real enabled Host. It checks
Library consumption, published output Range and stable output identity/item count
on Full Completed reuse. It generates no fixture and has no automatic fallback.
Its successful execution would still not prove browser decoding or remote-provider playback.
