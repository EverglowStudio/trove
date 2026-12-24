# Web Library input fixture

This Unix example provisions real Item and CAS data for the frozen Web Library
contracts. It uses one `FileStore`, `Owner::attach_files`, Trove `Library::apply`,
and the existing authenticated LAN Item/FileService/FileHttp implementation.
It does not create media, synthesize Ready, or represent remote native media derivation.

The same executable accepts these modes and one absolute private JSON path:

```text
web_library_fixture serve /absolute/input.json
web_library_fixture replace /absolute/new-root/control.json
web_library_fixture restore /absolute/new-root/control.json
web_library_fixture --help
```

The coordinator provides a private regular input file (0600, no symlink) with
these exact fields:

| Field | Required input |
| --- | --- |
| `root` | Absent absolute directory, with an existing parent. Atomic creation uses 0700; an existing file, directory or symlink fails. |
| `originalPath` | Absolute path to a real playable video larger than 8 MiB. |
| `replacementPath` | Absolute path to a real nonempty different video, using the same MIME type. |
| `tokenFile` | Absolute path to an existing private regular file, accessible only to its user, containing a valid 32–512 character Bearer token. |
| `publicUrl` | Explicit `http://127.0.0.1:loopbackPort` (optional trailing slash) for this listener, or a Browser/Node-trusted HTTPS origin forwarding to it. No credentials, query, fragment or custom path. HTTP hostnames, other addresses, abbreviated IPv4 and a different port are rejected. |
| `loopbackPort` | Nonzero port for `127.0.0.1`; it must match explicit HTTP input, or the upstream of the coordinator's HTTPS reverse proxy. |
| `mediaType` | Explicit `video/*` MIME type confirmed by the coordinator for both files. |
| `seekUs` | Positive decimal string within JavaScript's safe integer range, identifying an actual different decodable frame within the original video's duration. |

Both imported sizes must fit JavaScript's safe integer range. The fixture checks
the actual imported size and distinct content hashes; playback and seek validity
remain inputs verified by the coordinator. It does not run media tools or probe
the supplied public TLS endpoint.

The namespace is `trove`, and the isolated workspace is `m12-web-fixture`.
Initialization creates exactly 65 real root folders, selects a folder from the
actual first page, and links one mutable media Item inside it. A second folder
holds separate, stable Items for the original and replacement. These references
keep both versions authorized within this workspace while the selection changes.
An authenticated loopback Client verifies 64+1 root pagination, the sole child
and its original metadata, and denial of both files before local verification.
The Owner checks each file in the CAS and records Ready for all three Items.
The Client checks tickets for both versions before writing the receipt and
after each replacement or restoration.

The root receives `token`, `control.json` and `receipt.json`, each newly created
with 0600 permissions. Only `token` contains the credential. Standard output
receives a single token-free receipt line with the Web input fields:
`url`, `workspaceId`, `folderItemId`, `media` (`itemId`, `parentItemId`, `hash`,
`size`, `seekUs`), `replacementHash`, `replaceCommand`, `restoreCommand`.
Commands use the running executable's absolute path, mode, and private control
path. They contain no credential. Keep the receipt private because it identifies
the actual server and content.

The coordinator sets `TROVE_LIBRARY_INPUT` to `root/receipt.json` and passes the
contents of the private token file as `TROVE_LIBRARY_TOKEN` to the Web suite.
The command arrays work with the same local control file; they use authenticated
HTTP Client calls and `Library::apply`, never reopen the database or CAS.
Each invocation uses a fresh command ID, checks the Item still references one
of the two fixture versions, applies against the captured Item-space version,
and waits for a durable/applied receipt and local Client close before returning.
There is no automatic retry of a concurrent mutation.

Keep the parent's stdin pipe open for the lifetime of the Web run. EOF or CtrlC
cancels the listener and joins it before `Owner::close`; started imports are
awaited through actual cancellation cleanup and started Item calls are awaited
to completion. The nonblocking stdin observer and signal observer are explicitly
joined. It does not leave a blocking stdin worker behind on CtrlC. Initialization,
publication and serving errors follow the same cleanup path and retain cleanup
errors after the primary failure. Partial roots are retained for the coordinator;
they are never reopened, removed or reused automatically.

`serve_ssh_loopback_service` provides existing Bearer authorization and Connect
and file CORS headers, including the contract origin `http://127.0.0.1:4186`.
The fixture itself serves loopback HTTP. The coordinator's portable export adds
`openLoopback` through the existing `Client::authenticated_loopback`; explicit
HTTP input uses that typed entry point. Explicit HTTPS input continues to use
`openPeer` through `Client::peer`, with public TLS termination provided by the
coordinator. Selection follows the input scheme without retrying HTTPS as HTTP.
The central UI owner also connects the numeric HTTP fault boundary through
`openLoopback`. This example does not modify either factory or UI, install
certificates, bypass trust or introduce fallback.

Only the central validation queue may build/run this source, supply real media,
start the server, resolve manifest/lock wiring, or run the browser contracts.
