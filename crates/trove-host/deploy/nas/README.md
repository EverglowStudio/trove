# Isolated NAS deployment

Build the locked Linux/amd64 `trove-nas` (feature `nas`) and `trove`
executables. Put them alongside this Dockerfile and `healthcheck` in a clean
build context. Set `revision` to the source commit and capture the image ID.

```sh
docker build --platform linux/amd64 --build-arg TROVE_REVISION="$revision" \
  --label io.frain.trove.nas.managed=true --label io.frain.trove.nas.revision="$revision" --iidfile id .
```

Load that exact image and the chosen PostgreSQL 18 image on the NAS.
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
TROVE_EPHEMERAL=false
TROVE_SESSION_ID=
VERIFY_PLUGINS_MANIFEST=true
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
./deploy prune --keep 2
./deploy prune --keep 2 --apply
```

The script serializes changes with `.deploy.lock`. With
`VERIFY_PLUGINS_MANIFEST=true`, Compose must report both services healthy and
the management socket must list every ID and artifact from
`$PLUGIN_ROOT/plugins.json`. An absolute host manifest path can also be given.
Only then does the script advance `current` and record `previous`. A failed
activation restores the old release under the same lock. Rollback requires a
release that reads the current PG and CAS formats.

Both containers and the default network carry the labels
`io.frain.trove.nas.{managed,project,ephemeral,session}`. Ordinary projects
default to `ephemeral=false` and an empty session ID. The workspace
`just trove-nas` entry point creates a dedicated session, provisioned bind
directories, credentials and immutable releases. Its `plugin-update` copies
the active manifest and hard-links existing binaries and browser declarations
into a new release before replacing the requested plugin.
Pass `--volume-root` during `--init` to place `VOLUME_ROOT` on a disjoint data
volume while keeping PostgreSQL and release state on SSD. Use
`just trove-nas export-profile` to atomically merge a formal profile into
`~/.config/trove/remotes.toml` and optionally write a read-peer directory with
`ca.pem`, `library.token` and `peer.json`.

`prune` previews changes by default. It protects the current and previous
releases plus the newest `--keep` release files, ordered by modification time.
It checks retained release references, bind paths, containers in every state
and network endpoints before deleting historical release data or managed
images. Owner-only `/var/lib/trove-nas-project.<project>.json` records track
release references across stacks. A shared `/var/lib/trove-nas-deploy.lock`
serializes image ownership changes. Teardown removes the project record. The session receipt distinguishes imported
images from pre-existing images, including a shared PostgreSQL image.

Use `just trove-nas ephemeral-down` for a temporary project. It checks session
labels, bind identities, active and queued jobs and route leases, then removes
the project's containers, network and exclusively owned data. If every
container is already stopped, pass `--force-when-stopped`. External image or
bind references keep the corresponding resources available for a later retry.
