# Assigned Mac subscriptions

Start the Mac host with `trove-daemon --data-root <library> run --plugins <manifest> --subscription-pull <config>`. The NAS schedules subscriptions in the configured workspace. The Mac uses its own registered provider, account credentials and selected route. Local filesystem subscriptions also require an absolute root, indexed by the subscription Item UUID in the Mac configuration.

Set permissions to `0600` on the Mac configuration, peer configuration, tokens and private key. A Mac configuration can contain these fields.

```json
{
  "workspace": "media",
  "expected_mac_id": "owner-mac-uuid",
  "expected_nas_id": "owner-nas-uuid",
  "nas_peer": "/private/trove/nas-peer.json",
  "worker_token": "/private/trove/subscription-token",
  "listen": "192.0.2.2:8443",
  "certificate": "/private/trove/mac.crt",
  "key": "/private/trove/mac.key",
  "mac_token": "/private/trove/mac-file-token",
  "local_roots": {}
}
```

The NAS peer file uses the host's HTTPS peer format with `workspace_id`, `pairing_id`, `base_url`, `trusted_cert_file`, and `token_file`. The NAS supplies its Library bearer and a separate subscription worker capability. Configure the NAS receiver with the same workspace, the assigned Mac node, the worker capability, and a fixed reverse HTTPS peer using the Mac file token. The Mac file listener serves its private temporary subscription CAS and peer identity.

The NAS retains the directory cursor, pending files and additional placements across attempts. A worker heartbeats while preparing credentials, reading providers and delivering files. For each file it sends a deterministic delivery UUID, the pinned source version and placement, and a hash and byte count. The NAS reads the exact file under a CAS use guard and verifies it before committing the publication and receipt with the job lease. Repeating an acknowledged delivery returns its original receipt across expiry and compaction. The worker removes its staging copy after the delivery attempt settles. Whole-job completion follows all target and placement receipts and wakes the subscription scheduler for catalog projection and checkpoint advancement.

A file delivery allows one hour for the NAS transfer and commit while the Mac continues its heartbeats. An interrupted acknowledgement or busy receiver retries the same command after one and two seconds. After the third unconfirmed result the worker releases its staged copy and stops renewing the attempt. The next claim resumes the NAS frontier. A file over the Mac staging limit records a terminal capacity failure.

For cold CAS recovery after compaction, the NAS checks the original delivery command and content against its permanent receipt before fetching any bytes. It returns that receipt after the recovered file passes full verification.
