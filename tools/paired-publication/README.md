# Paired publication binding

Run this local operator for one File already received through native organization Pair and verified by File selection. The destination subscription must be disabled and assigned to the destination Owner. Use the original source database at its authorized freeze point or a read-only copy preserving its Owner, epoch, native creation batch and publication ledger. Give the source connection only read access.

```sh
trove-bind-paired-publication \
  --evidence /input/publication.json \
  --source-database-url-file /input/source-url \
  --target-nas-config /config/nas.json
```

Both connection URL files require owner-only permissions. The destination configuration supplies its database URL file and data root. The operator checks the volume marker and opens the existing CAS under that root. Mount the same volume the destination Library uses.

The JSON evidence identifies the following inputs.

- `source` supplies the original Owner, space, epoch, File creation batch, provider, canonical media ID and the complete original JobStore publication object.
- `destination` supplies the destination Owner, epoch, publication scope and the pairing ID retained in this File's local selection state.
- `projection.subscription` supplies the original scheduling subscription UUID. Both snapshots must contain that subscription with the same public external ID and provider. Each Owner's publication scope is computed from its stored subscription.
- `projection.author_external_id` supplies the original published author's external ID value. The original `authored_edge` supplies the author UUID. The operator requires its unique public Catalog identity and the exact author–Work assertion on both sides. Supply the original `work` UUID, `work_external_id` value and `file_edge` UUID as well. The File UUID comes from the publication object and its stored public external ID must match the source canonical ID.
- `source_database` and `destination_database` each contain `database` and `role`. `destination_volume_id` is the expected NAS volume marker.

The normal output contains the destination object and a deterministic command ID and content digest. Use ItemService ReplayIntent in the destination space with operation `weft:bind-paired-publication` and the decoded digest to read the original source, destination and projection evidence. The recorded `subscription_external_id` comes from the scheduling Item. The recorded `authored_edge` identifies the public author's original assertion. A successful retry returns `duplicate: true`. After a lost reply, rerun with the same evidence. A changed identity or graph requires a fresh check before a further attempt.
