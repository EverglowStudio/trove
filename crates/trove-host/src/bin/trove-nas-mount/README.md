# Trove NAS mount consumer

This macOS-only entry point configures the existing `TroveHost` and its actual
FSKit mount. It reuses the fixed `trove` namespace, formal persisted Pair,
authenticated Client, publisher, catalog, cache and writeback/drain lifetime.
It does not implement a second mount backend, catalog or download path.

Supply a regular owner-only JSON file (32 KiB maximum) with absolute paths:

```json
{
  "data_root": "/absolute/path/to/trove-mount/mac-library",
  "pair_file": "/absolute/path/to/trove-mount/private/pair.json",
  "workspace_id": "library",
  "root_item_id": "11111111-1111-4111-8111-111111111111",
  "mount_id": "22222222-2222-4222-8222-222222222222",
  "mount_path": "/absolute/path/to/trove-mount/mounted",
  "volume_name": "Trove",
  "uid": 501,
  "gid": 20,
  "max_realized_entries": 100000,
  "cache_bytes": 2147483648,
  "cache_resident_bytes": 8388608,
  "cache_blocks": 8192,
  "dirty_bytes": 17179869184,
  "write_sessions": 128,
  "write_operations": 1000000,
  "staging_bytes": 17179869184,
  "root_wait_seconds": 120,
  "writeback": null,
  "log_filter": "info"
}
```

Replace IDs with the actual Item graph root Item and a new mount ID, and UID/GID with
the intended local owner. The NAS root Item, mount directory and installed
FSKit extension must exist. The root wait is bounded to 1–3600 seconds.

The separate pair file contains no inline bearer secret:

```json
{
  "workspace_id": "library",
  "pairing_id": "nas",
  "base_url": "https://nas.example:8787",
  "trusted_cert_file": "/absolute/path/to/trove-mount/private/nas-certificate.pem",
  "token_file": "/absolute/path/to/trove-mount/private/nas-token"
}
```

The token file is regular and owner-only, opened read-only (mode `0400` works).
Its optional LF/CRLF is stripped before storing the Pair. The trusted PEM is
explicit and nonempty, at most 64 KiB. Normal TLS chain/hostname verification and
Bearer authorization remain enabled; there is no insecure/plaintext switch.
metadata synchronization persists the Pair's credentials in the private SQLite library using its
existing storage contract. The endpoint URL and credentials are not logged.

```sh
trove-nas-mount --config /absolute/path/to/trove-mount/private/mac.json init
trove-nas-mount --config /absolute/path/to/trove-mount/private/mac.json pair
trove-nas-mount --config /absolute/path/to/trove-mount/private/mac.json mount-init
# After clean close/unmount, strictly reopen the same mount domain:
trove-nas-mount --config /absolute/path/to/trove-mount/private/mac.json mount
```

`init` creates only a new local Trove library, prints its actual `node_id`, then closes; it does not pair or
mount. `pair` strictly reopens that library, saves/starts metadata synchronization and closes; its
receipt means **saved**, not caught up. On both mount commands the explicit Pair
is saved through the same API, and the role waits for `Owner::item_get` to return
the existing root folder. It then calls `initialize_mount` or `open_mount`, with
`mount::Config.remote = Some(client.into())`. A mounted receipt follows
TroveHost's real OS mount, ownership check and attachment, not a synthetic probe.
An unavailable peer/root yields an error or bounded wait, not an empty fake mount.

Do **not** call `item_select_file(selected=true)` for the cold-read target.
Missing local CAS content is read through the existing fixed-version read cache reader against a fixed
hash/size, initially using 60-second renewable tickets. Access the mounted path
from IINA only after NAS publication, metadata synchronization visibility and the real mounted receipt.
Capture first open/seek, partial/cache-hit behavior, source/artifact identity and
cache evidence separately. The prepared PG contract is not macOS/IINA acceptance.

## Send local published versions

To enable the second slice, replace `writeback: null` with:

```json
{
  "expected_mac_node_id": "ACTUAL_MAC_NODE_ID",
  "expected_nas_node_id": "ACTUAL_NAS_NODE_ID",
  "listen": "0.0.0.0:8788",
  "tls_cert_file": "/absolute/path/to/trove-mount/private/mac-certificate.pem",
  "tls_key_file": "/absolute/path/to/trove-mount/private/mac-key.pem",
  "token_file": "/absolute/path/to/trove-mount/private/mac-token"
}
```

Use both actual init identities. Configure the NAS reverse Pair with this
listener's reachable HTTPS URL, explicit certificate and separate private token
file. The listener serves the FileHost's existing CAS through its original
authenticated FileService/FileHttp, including older immutable published hashes.
It is not a second store or a service that substitutes current Item contents.
Both listener and coordinator are owned by this role. It starts the listener
before mounting and the coordinator only after the mount has opened/recovered.

The coordinator reads at most 128 raw writeback rows per page and restarts each sweep
at the empty cursor. It sends each unacknowledged Published session with the full
original FileReceipt and a conservative same-database post-page applied vector.
The vector is not the original commit vector. NAS V2 Ready cannot acknowledge V1;
both versions require their own full fixed-CAS verification and exact receipt.
Only matching Ready plus a fresh NAS identity check admits the writeback ACK gate.
Retirement is a separate later sweep and still obeys writeback's pin checks.

Additional stdout `writeback` records contain finite phases, a session UUID and
a finite error category. `nas_confirmed` follows the real ACK gate; polling,
`nas_receiving_pending_ack`, metadata arrival and successful close are not ACKs.
Loss of the peer, wrong node/generation, cancellation and unknown remote results
leave the writeback record pending. Dropping an observer does not cancel already
admitted owned work, and an already admitted local ACK is awaited through close.

SIGINT/SIGTERM stop and join the coordinator and CAS listener before closing the
real mount, publisher, native replies and shared host, then close the Pair Client.
A final native handle close can create a new local pending receipt after the
coordinator has stopped; that record remains for the next run. No shutdown path
pretends to flush an unavailable NAS. Existing metadata synchronization reopen may restore metadata
sync before expected-node probes; the identity promise covers Receive/bytes/ACK,
not zero metadata traffic before verification.

The second slice and its direct SQLite/PG contracts are source preparation.
No NAS/FSKit/provider/IINA writeback execution or full NAS integration acceptance is claimed.
See the [protocol and exact verification boundaries](../writeback/README.md)
and the [NAS role configuration](../trove-nas/README.md).
