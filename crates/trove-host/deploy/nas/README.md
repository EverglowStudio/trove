# Isolated NAS deployment

Build the locked Linux/amd64 `trove-nas` (feature `nas`) and `trove`
executables. Put them alongside this Dockerfile and `healthcheck` in a clean
build context. Record the image ID returned by `docker build --build-arg TROVE_REVISION=<commit> --iidfile id .`
and load that exact image and the chosen PostgreSQL 18 image on the NAS.
The runtime includes Debian's public CA bundle from the pinned Bookworm
image so providers using the system trust store can verify HTTPS peers.

Create one private store directory on the intended volume. Run
`findmnt -no UUID -T "$VOLUME_ROOT"`, compare it with the operator's
expected filesystem UUID and write it to `$VOLUME_ROOT/.trove-volume-id`.
Use that UUID in the private [NAS configuration](../../src/bin/trove-nas/README.md).
The Compose paths inside the container are `/volume/library` (data root),
`/config` (secrets and role configuration), `/plugins` and `/input`. The target
PG data directory resides on the SSD. Give the volume root, PostgreSQL 18
parent directory and the password file to the postgres UID from the pinned image. Provision a dedicated empty PG directory, a
`0600` `pg-password` file and a corresponding `0600` database URL file with host
`pg`, user `trove` and database `trove`. Place the private TLS key and both
tokens in the config directory. Publish the TLS listener on the LAN IP recorded
in its certificate. Health checks use container loopback port 8788.

The optional owner-only `plugins_file` uses the existing daemon manifest format.
Every registration checks the executable handshake against its expected ID and
artifact. A mismatched plugin fails startup and drains providers already opened.
The NAS manifest can include the real local-import executable.

```json
{"plugins":[{"plugin_id":"weft.local-import","artifact":"local-import:<source fingerprint>","executable":"/plugins/weft-local-import","env":{}}]}
```

Put `compose.yaml`, `deploy` and a `releases/` subdirectory in the deployment
directory. Create one immutable env file per release with these values:

```dotenv
COMPOSE_PROJECT_NAME=trove-isolated
NAS_IMAGE=sha256:<64 hex digits>
PG_IMAGE=sha256:<64 hex digits>
PG_ROOT=/volume2/ssd/trove-isolated/pg
CONFIG_ROOT=/volume2/ssd/trove-isolated/releases/r1/config
PLUGIN_ROOT=/volume2/ssd/trove-isolated/releases/r1/plugins
INPUT_ROOT=/volume1/store/trove-isolated-input
VOLUME_ROOT=/volume1/store/trove-isolated
LAN_IP=192.0.2.10
LAN_PORT=8787
```

Keep `COMPOSE_PROJECT_NAME`, PG identity and volume binding stable across releases.
The runtime checks the volume label, the filesystem ID recorded during initialization
and the device numbers of CAS and staging. Each new download checks the 500 GiB
reserve. Completed receipts and reads remain available under the reserve. An
automatically dispatched download can start after capacity returns.

```sh
./deploy init r1
./deploy deploy r1
./deploy deploy r2
./deploy rollback
```

After a healthy change the script records the current and previous releases.
A failed upgrade restores the previously healthy release. Rollback reuses the
same PG and CAS and requires a release that reads their current format.
