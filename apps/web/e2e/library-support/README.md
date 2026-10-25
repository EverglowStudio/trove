# Production Library contracts

These are source-only contract preparations. They have not been executed.
Run `e2e/library.spec.ts` centrally after integrating the Rust Web source,
applying the generated re-export wiring, regenerating the real WASM artifact,
type checking, and preparing the contract application through the existing
Web workflow. Do not substitute old generated bindings or handwritten types.

The suite requires a real, authenticated, direct HTTP(S) Weft/Trove server with
the production Item/FileService/FileHttp implementation. Set
`TROVE_LIBRARY_INPUT` to a private JSON receipt and `TROVE_LIBRARY_TOKEN` to its
actual access token. No values are provided or discovered by this worker.
Missing input fails explicitly; it does not substitute a JavaScript directory,
skip a contract, initialize a database, or manufacture Ready. The ordinary
File/media regressions remain separate and use their existing inputs.

The receipt contains:

- `url`: the real HTTP(S) origin, trusted by the browser and Node. No credentials,
  query, fragment, relay route, or custom base path. The server must permit the
  contract application's origin `http://127.0.0.1:4186` with the normal Connect
  and file CORS headers and browser isolation policy. TLS verification is not
  bypassed.
- `workspaceId`: the provisioned workspace in the fixed `trove` namespace.
- `folderItemId`: a real folder in the first root page. The root must have at
  least 65 distinct children in stable order. No concurrent unrelated mutation
  should change that page during the pagination assertion.
- `media`: `{itemId, parentItemId, hash, size, seekUs}` from the real import or
  ingest receipt. The media must be a playable video larger than 8 MiB, with
  its Item on the first page of `parentItemId`. `size` and `seekUs` are decimal
  strings; the positive seek target must be a different decodable frame within
  the actual duration. The original CAS content remains available after Item
  replacement.
- `replacementHash`: a different already ingested version for the same Item.
- `replaceCommand` and `restoreCommand`: explicit executable/argument arrays
  supplied by the coordinator. These must update that actual Item through the
  production API and return only after its receipt commits. The first installs
  the replacement; the second restores the original media. Use a private,
  isolated workspace and keep credentials in the command's environment, not
  argv. There is no guessed server mutation endpoint or direct database edit.

For example, the coordinator's existing invocation is:

```sh
bun run --cwd apps/web test:browser e2e/library.spec.ts
```

This runs one browser worker using the repository's existing configuration.
The 301-second pause contract has a 390-second deadline; its real elapsed time
and observed server 403 are required. Do not replace that wait with a synthetic
expiry and claim the long-pause contract passed.

`http.ts` starts a private ephemeral loopback fault boundary only when those
tests run. It forwards real Connect bytes and authentication to the supplied
server without parsing or replacing metadata. Its file path can return one
403, repeat denial, 412, 200, changed headers, overflow, disconnect, or hold a
real upstream body after sending its first byte. The same production Library,
generated Rust session, RangeIO and MSE remain in use. The direct authentication,
pagination and large-video contracts also exercise the actual server without
that boundary. Controlled faults prove adapter behavior, not a real outage or
NAS deployment. No mock source or successful backend observation is injected.

Assertions cover real bounded directory pages, >8 MiB media, exact HTTP range
headers, actual frame reports and seek frames, fixed selection before/after Item
replacement, bounded same-hash renewal, real server expiry after 301 seconds,
typed failures, repeated close, and read/close observer drop during an actual
held response body. Library close checks local Client drain and zero callback
read/body/cancel/observer counts. `cacheClosed=false` / `hostClosed=null` describe
the Web backing; there is no remote cleanup acknowledgement claim. Native cache
Ready and derived Ready are not inputs to this suite.

Trace, automatic video and screenshots are disabled for this suite because
network archives can contain bearer tokens and capabilities. Explicit evidence
contains only content hashes, hashed ticket fingerprints, range/header facts,
counts and close results. Never attach the input receipt, tokens, complete
request URLs, or private command output. The central run still needs to record
its actual server/Item/CAS origin, WASM source receipt, runtime facts and any
unsupported deployment policy. This worker has not started a fixture, process,
network listener, database, or browser.


## ROI production image contracts

`library-roi.spec.ts` uses the actual generated WASM, production Library/Host/media derivation,
weft-ingest outputs and the existing HTTP byte boundary. It requires a contract build,
`TROVE_LIBRARY_ROI_INPUT` pointing to a private JSON receipt, and the existing
`TROVE_LIBRARY_TOKEN`. No fallback fixture, mock Ready or skipped case is provided.
The browser downloads and hashes its real WASM using `bootLibrary`; the coordinator
must associate that with the final source/binding/tool receipts and actual owned
Host exit. A contract result is not a Safari system-paint observation.

The JSON shape is `Omit<RoiInput, "token">` in `roi.ts`. `giant` identifies the real
approximately 201 MB TIFF. `oriented` contains exactly four separately prepared
images with EXIF orientations 5, 6, 7 and 8. Each includes exact original metadata
and two different measured ROI oracles. These are real pre-provisioned Items, not
new API fixtures. Each image also requires a `preview` oracle with `hash`, `sha256`,
`size` and `pixels`. Every `hash` is the actual CAS BLAKE3 identity, compared with
the Rust output file/version; every `sha256` is an independently measured SHA256
of the complete encoded PNG bytes. Each Detail view requires both fields too.
Never use a CAS hash as the expected SHA256 or derive the Preview oracle from the
same browser output under assertion. Both Preview and Detail retain full-body
SHA256, CAS identity, size and PNG-header dimension checks.
Each view fixes CSS content viewport (tested at DPR2), supported
slider values, oriented source region, actual output dimensions, PNG CAS hash/SHA256/size,
first HTTP Range to hold, bounded exact RGBA sample points and corresponding
Preview/Detail marker positions whose RGB difference is at least 32. At least one
giant output exceeds 1024 pixels so the actual image pipeline Fit-to-Detail pass is asserted.
Use independently derived marker/oracle evidence; a uniformly coloured source is
not enough to prove native ROI detail. The UI computes no oracle geometry.

The test sizes the real stage content box, consumes ResizeObserver plus DPR,
and operates public sliders/buttons. It checks actual DOM placement/clipping and
frontmost canvas, real canvas pixels, whole-body SHA256 in bounded 64 KiB chunks,
PNG header dimensions, immutable original lineage, two regions, repeat content
at a new Rust epoch, and explicit return to Original. Same output bytes do not by
themselves establish media derivation reuse/report=None; retain the coordinator Host receipt.
The held-body contract forwards genuine bytes, rejects stale attachment and closes
while an actual read is pending. It does not replace Rust APIs or backend events.

`replaceCommand`/`restoreCommand` must use the real product mutation API to change
only the giant ItemFile MIME and restore it, keeping the original hash/size. The
watch contract requires exact `VersionChanged`, repeated-close first cause and
owned settlement/drain. Commands never print private output. The test harness has
explicit outer deadlines proportional to its real control operations; product
240-second bounds and all existing Library media assertions/timeouts remain unchanged.

These are unexecuted contract sources. Preparing the real image/pixel input receipt,
build/typecheck, runtime scheduling and Chrome/Safari observation belong to the
coordinator. Never fabricate receipt values merely to start the suite.

## Visible Library thumbnail contracts

`library-thumbnails.spec.ts` is a separate four-contract suite. It consumes the
same `TROVE_LIBRARY_ROI_INPUT` and private `TROVE_LIBRARY_TOKEN`, plus the fixture's
existing `png/giant-preview.png` and `png/exif-5-preview.png` through
`png/exif-8-preview.png` beside that input. All five Items must be in the prepared
folder, with the giant among the initial four visible entries. The coordinator
must run the real fixture preparation first; missing inputs fail explicitly.
No fixture source, generation, Host startup or database mutation is hidden in
the test loader. The old four ROI contracts retain every assertion and timeout.

Each saved PNG is checked against its independent complete SHA256, size and
header before the browser uses it as a pixel reference. The real thumbnail Media
is separately read in bounded 64 KiB chunks and checked for complete SHA256,
CAS BLAKE3/version/size, PNG dimensions and Original lineage. Four actual canvas
sample points are compared with a separate browser decode of the hash-checked
fixture PNG fitted to the submitted canvas. This proves correct output pixels
and attachment; the fixture's existing CPU/source oracle and Host reuse receipts
remain distinct evidence. It is not a claim about browser process memory or
independent browser decoder implementation. Borrowed Media handles are disposed
after body checks; only the real renderer owns their close.

The suite covers four real visible rows, self-publication retaining a canvas and
valid output, scroll to the fifth, foreground ROI yielding with real lease drain,
a held real PNG body during Library close, and MIME-only watch invalidation with
explicit retry. It drives actual DOM layout/scroll/details/buttons, checks actual
layout dimensions at DPR2, and never mocks observers, Rust Ready, generations or
capacity. `roi.ts` is consumed with the coordinator's independent viewport fix
(`roi-web-viewport-contract-delta-01`, SHA256
`96dd43496abcef6997a4f7816ef624640d769134f3ac190eac251afe7ba224d4`):
fixed fixture dimensions require `flex=none` and an explicit native-surface size
assertion. That helper is not modified by this thumbnail slice.

Window/Library close assertions preserve real first/cleanup errors, observer
settlement and zero leases/body/read counts. Rust's actual thumbnail contract
keeps a successful cleanup report after a row's `VersionChanged`; the test checks
the exact old guard before Library close and does not invent a cleanup error.
Global five-slot reservation accounting remains covered by the real Rust
contract; the browser observes its returned owners, yield and lease facts.
The suite does not claim the additional 65-row anchored-page/alias runtime cases.

Only the coordinator runs `bun run --cwd apps/web test:browser
e2e/library-thumbnails.spec.ts` against the final assembled source and binding
receipt. There is one browser worker, no retries, no trace/video/automatic
screenshot, no private command output, and no relaxation of image pipeline, product
240-second control deadlines, four visible targets, Library five or Host one.
This worker prepared source and static hashes/patches only; no execution result
is implied by this README.
