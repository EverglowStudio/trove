# Visible Library thumbnails

This module extends the existing `LibraryView` stream with `thumbnails`. It owns
at most four caller-visible rows in the current Rust directory window. It does
not create another Client, Host, cache, task queue, worker or subscription API.

`set_visible_thumbnails(page.revision, entries)` accepts complete `LibraryEntry`
copies, including the entire `LibraryFile`. Nonempty input requires a settled
page, an exact revision, file rows from that page and distinct Item/Entry pairs.
The call is atomic. Empty input immediately seals and withdraws the current
outputs regardless of revision; `close_thumbnails()` observes the owned join.
Nonempty input while that join is pending returns Busy. Closing the Library
closes the same window and rejects further admission.

The return value is a visible epoch. `thumbnail(epoch, index)` only returns a
Ready output; it never derives, queues or retries anything. Repeated reads return
the same `Arc<TroveLibraryThumbnail>`. Dropping a getter result does not close
the window's internally owned output. The output exposes `media`, `info`,
`ensure_current`, `begin_close` and `close`.

The host must call the existing image-work guard and `ensure_current(epoch)`
immediately before assigning or drawing pixels, without awaiting between the
checks and the assignment. Navigation, visible membership, a changed full source
or publication, replacement and close synchronously reject stale output. While
Rust revalidates observed namespace changes, the guard returns NotReady. This
proves the last namespace state observed and checked by this Library; it is not
a distributed linearizability promise.

## Window and publication proof

The current window retains its first Entry identity (or first Item for roots).
A real watch change clears continuation and marks validation pending while
retaining the old metadata and output owners. The worker calls the existing
Library's new `children_window(anchor, 64)` once to get an inclusive window at
the anchor's current position. It never scans from the beginning or reuses the
old keyset cursor after mutation. Only a ChildrenWindow NotFound maps to
VersionChanged. The user must explicitly refresh after a disappeared anchor;
there is no first-page fallback. An empty window has no anchor and uses one
ordinary first-page query.

The proof checks namespace epoch/change-head/applied-version before and after
the window and full source/publication reads. Only the latest navigation and
validation generation may commit. Actual changes coalesce into one next proof;
unknown or database errors are retained, not interpreted as missing anchors or
automatic retry requests. Next also checks the current namespace before using
the settled window's continuation and discards a result changed during the read.

Unchanged source identity/file and unchanged publication reuse the same media
and wrapper. Renames update row metadata without deriving pixels again. Changed
membership or a full file difference seals the old output. An explicit repeat
of a failed visible set may start another attempt; watch notifications and Busy
errors do not cause retry polling.

Preparation uses the real Host Thumbnail or the existing remote Accepted /
Finished / normal-EOF / CancelAndWait control. `Publication` validates the same
actual media derivation/weft-ingest receipt and facts used by ROI. The source and raw published
ItemFile are compared before the recipe MIME becomes `image/png`. The existing
native/Web `open_fixed` readers expose actual PNG bytes with Preview lineage to
the Original CAS identity. A directory output never fabricates an ROI selection
or accepts a foreign Ready value. Local iOS/macabi derivation remains Unsupported;
Pair uses the real authenticated remote control.

## Shared capacity and foreground handoff

Pending reservations, live media and draining media share the existing five
slots. The requested visible set can contain four targets while only two or
three currently fit beside the foreground Preview, Detail and draining Detail.
No capacity is returned until actual media `close_result` exists.

A foreground intent stops new thumbnail preparation, cancels the active low
priority control, and waits for its actual settlement. Unconfirmed settlement
prevents another Host control. A foreground reservation seals the last available
thumbnail and publishes Yielded before waiting for media close, allowing the UI
to hide pixels and release its leases. Only after that join may it reserve.
Thumbnail preparation resumes on real state/capacity events, never a timer.

The existing Library worker continuously polls one active command, one thumbnail
operation and one current-window proof. S1's revision-sensitive commands retain
their revision through settlement: a self-publication still seals thumbnail
guards immediately, but window commit waits until that command finishes. This
also keeps foreground command futures polling while thumbnail cancellation and
media drain make progress; the command arm does not await a handoff that depends
on the same stopped worker.

Output close errors enter the original MediaSlot accounting once. Window close
reports retain their own observation without merging the same errors into the
parent again. A detached close observer cannot cancel the lifetime. Repeated
close observes its retained first error, cleanup group and real completion facts.
A later window has a new completion channel, so an earlier observer cannot
accidentally attach to a new lifetime.

## Source-only handoff

The new public Rust API is defined in `../thumbnails.rs`; generated Swift/TS must
come from the central generator. This source requires the separately supplied
Weft ChildrenWindow revision and TroveCore thin wrapper. Cargo/lock/Host/wire/UI
are not modified by this worktree. The narrow S1 remote-settlement notification
is supplied separately for central integration.

`tests/library_thumbnail_contract.rs` adds ordinary real storage/typed-control
contracts and three ignored real media derivation contracts. The latter require the unchanged
`WEFT_M13_IMAGE`, `WEFT_M13_DERIVE_EXECUTABLE`, `WEFT_M13_VIPS` and
`WEFT_M13_VIPSHEADER` inputs. They cover actual PNG/CAS bytes, second-page
self-publication, retained wrapper reuse, source and output MIME changes, and
foreground ROI yielding with real leases and five total media slots, and the
real typed remote/Range path with one shared I/O close. They do
not claim platform drawing, NAS, codec or performance results.

No build, typecheck, test, database, fixture, external media tool or network run was
performed by this source worker. Installed rustfmt and static source/hash/patch
checks are the only verification. The original pagination contract requiring a
watch to restart at the first page remains unchanged; it conflicts with the new
accepted anchored-window behavior and is explicitly identified in the handoff.

Media close consumption maps the retained media first error and ordered
cleanup errors into the existing window summary and parent MediaSlot accounting.
A nonzero media omitted count marks failure with `LibraryError::Media`; its exact
value remains available from the output's MediaSession. Public thumbnail
`close()` is a first-classification scalar projection. Reaping and repeated
observation cannot import the same media report into the parent twice.

The window summary retains its pre-existing 32-cleanup cap without an omitted
field. It cannot claim a lossless multi-media error list; the parent Library
retains the full mapped groups and each MediaSession retains its exact bounded
report. The close-report reaping contracts are prepared source only, pending the central
native test queue.
