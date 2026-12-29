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
`/scratch` (dedicated remux scratch root), `/config` (secrets and role
configuration), `/plugins` and `/input`. `PG_ROOT` is mounted only into `pg`
and never into `nas`. The target PG data directory resides on the SSD. Give the volume root, PostgreSQL 18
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
SCRATCH_ROOT=/volume2/ssd/trove-isolated/remux-scratch
TROVE_NAS_DB_VOLUME_SHARED_PATH=/scratch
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

The script serializes changes with `.deploy.lock`. On managed installations,
the host keeps a single read-only `/plugins` bind mount. The base manifest
seeds the first launch. Later launches restore the owner's durable selections.
A replacement must report healthy services and the expected selected plugins
before `current` advances. Only use a rollback image that can read the current
PostgreSQL, CAS, manifest and binding formats.

Both containers and the default network carry the labels
`io.frain.trove.nas.{managed,project,ephemeral,session}`. Ordinary projects
default to `ephemeral=false` and an empty session ID. The workspace
`just trove-nas` entry point creates a dedicated session, provisioned bind
directories, credentials and immutable releases.

### Live changes on a managed host

Use one root and project for all the following commands. The plugin manifest
describes one uniquely identified artifact. The executor manifest is the output
of a verified NAS image build.

```sh
just trove-nas plugin-update --root "$root" --project "$project" --plugin-manifest-json "$plugin"
just trove-nas plugin-status --root "$root" --project "$project" --planned-updates 1
just trove-nas plugin-select --root "$root" --project "$project" --plugin-id "$id" --artifact "$previous"
just trove-nas executor-update --root "$root" --project "$project" --manifest "$build"
just trove-nas executor-status --root "$root" --project "$project"
just trove-nas executor-select --root "$root" --project "$project" --version builtin
```

`plugin-update` seals the executable and declared assets in a fresh version
directory. `executor-update` extracts the Linux binary by image ID and stages
it by SHA-256. The owner handshakes before switching new jobs. Existing jobs
and retries keep their original versions. The executor handles discovery and
read streams. The owner retains the lock, storage, lease checks, publication,
credentials and billing. A separate analyzer may keep its data and log mounts.
External mounts overlapping the plugin tree block these operations.

`plugin-status` reports the owner's `capacity` separately from the version
list. Each version has a state (`resident`, `stored`, `failed` or `missing`),
a resident executor replica count and a service health flag. Stored versions
remain selectable. With `--planned-updates N`, the workspace CLI reports a
read-only `process_budget` for N simultaneous updates. Free slots exclude
resident, starting, exiting and reserved slots. Replicas already count toward
occupancy. The projected budget assumes all reclaimable processes have exited.
Only the owner's reservation admits an update. The CLI budget calculation
requests no process changes and grants no permission to remove a release.

After an uncertain reply, inspect status. Keep old versions for rollback until
all leases, recoverable work and borrowed handles have drained. Use
`plugin-retire` with the same identity arguments as `plugin-select`, or
`executor-retire --version SHA256`. The host checks durable references again
and the deployment command verifies the exact receipt before deleting files.
The base manifest and built-in executor stay on disk. If the selected external
executor is unavailable at startup, select a healthy version from management.
Restoring the original artifact is required to finish jobs pinned to it.

### Owner maintenance

`deploy`, `rollback` and `stop` require a host that supports the private drain
commands. `--drain-timeout SECONDS` (1 to 900, default 30) bounds a single
lease interval. The driver renews the same host token while waiting for jobs,
routes or transfers, even after the host is idle. Each acknowledged renewal
also refreshes the SSH inactivity timeout. A lost owner cannot revive its lease.
Before handoff, expiry reopens admission. Sealing or handing off ownership
prevents a stale token from reopening the writer. Startup, ingress holds and
writer transitions retain their separate deadlines. A new image is verified
before admission pauses. A sealed owner shuts down gracefully with automatic
restart disabled. Replacement and shared
ownership changes require verified exit and exclusive access to the mounts.
Retry an expired deployment with the same release ID and identical inputs.
Keep persistent data after a failed first startup that may have accepted work.

Each host startup has one 90-second budget for Compose, health checks and
plugin verification. If Compose exits early with a running, unhealthy NAS and
a healthy PostgreSQL service, the driver records `startup_unhealthy` and polls
the same container IDs and start times for the remaining budget. It rechecks
both services after plugin verification without issuing another `up`. Expiry
reports `startup_timeout` and leaves `current` unchanged.

When switching releases, Compose recreates the drained NAS with automatic
restart disabled by a temporary stdin override. PostgreSQL, initial startup
and restoration of the original release keep their configured policies.
The driver verifies both healthy processes before and after plugin checks,
restores the configured NAS restart policy, then verifies the policy and
both process identities and health again before advancing the pointers.
An exited candidate can be replaced immediately. A running candidate requires
the usual drain, and an existing pending rollback still requires the recorded
host identity and proof of drain.

Pass `--volume-root` during `--init` to place `VOLUME_ROOT` on a disjoint data
volume while keeping PostgreSQL and release state on SSD, and optionally pass
`--scratch-root` (default `${ROOT}/remux-scratch`) to bind a dedicated `0700`
scratch directory at `/scratch` (`TROVE_NAS_SCRATCH_DIR=/scratch`). `./deploy`
verifies `SCRATCH_ROOT` identity, non-overlap with `VOLUME_ROOT`/`PG_ROOT`/control
and protected directories, private `0700` ownership for the NAS UID/GID, and at
least `64 GiB` available on the actual `SCRATCH_ROOT` filesystem, and removes it
during `--ephemeral` teardown even across volumes. `TROVE_NAS_DB_VOLUME_SHARED_PATH`
is set only when `deploy` verifies `PG_ROOT` shares the same device and filesystem
UUID as `SCRATCH_ROOT` (`/scratch`) or `VOLUME_ROOT` (`/volume`), and is otherwise
omitted. Use `just trove-nas export-profile` to atomically merge a formal profile into
`~/.config/trove/remotes.toml` and optionally write a read-peer directory with
`ca.pem`, `library.token` and `peer.json`.

### Layout upgrades for initialized stacks

Existing registered stacks created before `SCRATCH_ROOT` can upgrade their
`compose.yaml`, `deploy` script, directory identity metadata, and retained
release `.env` files atomically via `upgrade-layout` (`--dry-run` by default;
pass `--apply` to commit):

```sh
"$candidate_deploy" upgrade-layout --project "$project" \
  --scratch-root /volume2/ssd/"$project"/remux-scratch \
  --to-deploy-sha256 "$candidate_deploy_sha" \
  --to-compose-sha256 "$candidate_compose_sha" --dry-run
```

`upgrade-layout --apply` provisions and preflight-checks the actual `SCRATCH_ROOT`,
backfills `SCRATCH_ROOT` and verified `TROVE_NAS_DB_VOLUME_SHARED_PATH` atomically
into existing release `.env` files before replacing `compose.yaml`, and updates
the session manifest and project registry so that a failed subsequent activation
can roll back to the previous release cleanly.

### Add scratch to an active rolling supervisor

Both supervisor services inherit the same writable `/scratch` bind as the host
slots. Compose must use the registered `SCRATCH_ROOT` with
`create_host_path: false`. The live exception in `enable-rolling` accepts only
the pinned template pair differing by this one bind. First installation, other
template versions, and unrelated script updates still require a cold window.

Run the preview with the approved revision's deployment bundle. Check
`live_supervisor_scratch`, `active_slot`, the verified analyzer if present,
`from_rolling_compose_sha256`, `rolling_compose_sha256`, `from_deploy_sha256`
and `candidate_deploy`. After approval, use the same bundle and the original
`from_deploy_sha256` for apply and any interrupted retry.

```sh
just trove-nas enable-rolling --root "$root" --project "$project" --manifest "$bundle" --dry-run
just trove-nas enable-rolling --root "$root" --project "$project" --manifest "$bundle" \
  --from-deploy-sha256 "$original_deploy_sha" --apply
```

This updates the deployment script, template and receipts without recreating
containers or editing release env files. The active host must still hold the
writer lock and match the committed slot and supervisor. Preview and apply
both verify the registered scratch directory's identity, mode `0700` and NAS
ownership from the current release. A pending update blocks other actions
until the same operation completes.

Upgrade the supervisor separately using an approved image and a fresh socket.
Keep the image digest and socket value for retries.

```sh
just trove-nas worker-supervisor-upgrade --root "$root" --project "$project" \
  --image "$supervisor_image" --supervisor-socket "$next_socket"
```

The upgrade rechecks scratch ownership and permissions before startup and
before switching. It also verifies the installed template, directory identity,
Docker bind specification, effective mount and write access as the container
user. Check `supervisor_scratch_verified`, `old_drained` and `old_stopped`.
New transfers use the selected supervisor. In-flight work stays on the old
supervisor until it drains. A drain timeout leaves that supervisor running.

If the switch reply is lost, the restart policy update fails or the drain
times out, repeat the command with the same image and socket. Once the switch
is committed, the retry verifies the writer, running supervisor, socket and
scratch bind, restores `unless-stopped` if needed and resumes the old drain.
It never recreates either supervisor or repeats the switch. A stopped or
absent old supervisor needs no further work.

### Release pruning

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

### History adoption

An existing registered project can install the updated deployment script
while leaving its Compose template and current release in place. Run the
candidate script from the deployment directory with the registered current
digest and the candidate's Git artifact digest.

```sh
"$candidate_deploy" install-deploy --project "$project" \
  --from-deploy-sha256 "$installed_digest" --to-deploy-sha256 "$candidate_digest" --dry-run
```

Run the same command with `--apply` to install the verified script. The
installation is resumable with the same digest pair.

Use a split data volume whose Trove directory and legacy `objects` directory
are siblings. The operator directory must be private and contain the frozen
`remaining.tsv`, its `inventory.sha256`, the row-number `cursor`, and the
existing `.adoption.lock`. Use the checksum and source directory inode from
the operator handoff.

```sh
./deploy history-input --project "$project" --history-ops "$operator_dir" \
  --history-sha256 "$inventory_sha256" --history-source-inode "$legacy_inode" --dry-run
```

Review the candidate count and remaining bytes before running the same command
with `--apply`. Preparation holds the legacy lock, checks each pending
source name and size, and creates hard links for those exact objects inside
the private inventory directory on the Trove data volume. Preparation keeps the current cursor. Retrying the command
reuses links to the same source inodes.

The next activation mounts the same operator directory at `/history-ops`.
The inventory, checksum, cursor, and lock share this directory so the
application can observe file replacements. Existing `adopt-next` and
`cas_adopt` executables are mounted read-only. The prepared links and CAS
are visible through the same `/volume` mount. The legacy volume parent
stays outside the service.

Use the `operation` from the preparation report as the action of the
`history` step in a node maintenance plan. Trove verifies object content
before committing its progress. Confirm the operator cursor, run report, and
an HTTPS Range read after the first batch. Once a row's CAS content has been
verified, the maintenance worker releases its staging link before acknowledging
the row. The original legacy file remains readable and retains its own blocks.

For a running NAS container, compare the host and container lock identities
and check the current cursor and run. The status request is read-only.

```sh
stat -c '%d:%i' "$operator_dir/.adoption.lock"
docker exec "$nas" stat -c '%d:%i' /history-ops/.adoption.lock
cat "$operator_dir/cursor"
printf '{"kind":"get_run","run_id":"%s"}\n' "$run_id" |
  docker exec -i "$nas" trove --socket /volume/library/management.sock maintenance --stdin
```

### Optional hardware media variant (`nas-media`)

The default `Dockerfile` remains minimal (`debian:bookworm-slim`, zero `ffmpeg`)
and `compose.yaml` stays unchanged for nodes that do not perform host video
derivation. On NAS hardware with Intel Quick Sync / VA-API (for example 13th
Gen Raptor Lake `i3-1315U`), build the optional `Dockerfile.media` image
(`debian:trixie-slim` with `intel-media-va-driver-non-free`, `libvpl2`,
`libmfx-gen1.2`, `vainfo`, and VA-API/QSV-capable `ffmpeg`/`ffprobe`, running as non-root user
`trove` compatible with `--group-add render`):

```sh
docker build --platform linux/amd64 -f Dockerfile.media \
  --build-arg TROVE_REVISION="$revision" \
  --build-arg RENDER_GID="$(stat -c '%g' /dev/dri/renderD128)" \
  --label io.frain.trove.nas.managed=true \
  --label io.frain.trove.nas.revision="$revision" \
  --iidfile id.media .
```

Place `trove-nas`, `trove`, `weft-media-derive`, and `healthcheck` in the build
context. Before enabling hardware media derivation on a node, probe the host
render node inside a disposable read-only container without `privileged`:

```sh
docker run --rm --read-only --security-opt no-new-privileges:true \
  --device /dev/dri/renderD128:/dev/dri/renderD128 \
  --group-add "$(stat -c '%g' /dev/dri/renderD128)" \
  --entrypoint /usr/bin/vainfo "$NAS_MEDIA_IMAGE" --display drm --device /dev/dri/renderD128
```

Layer `compose.media.yaml` on top of `compose.yaml` with `NAS_MEDIA_IMAGE`,
`RENDER_GID`, `TROVE_UID`/`TROVE_GID` (defaults `10001:10001` matching
`Dockerfile.media`'s `trove` user), optional `DRI_RENDER_DEVICE` (defaults to
`/dev/dri/renderD128`), and an owner-only `VIDEO_TOOLS_CONFIG` file (see
`video_tools.media.example.json`, setting `video_hwaccel.backend` to `"vaapi"`
or `"qsv"` with `"device": "/dev/dri/renderD128"`):

```sh
docker compose --env-file releases/r1.env \
  -f compose.yaml -f compose.media.yaml up -d
```

Because `Dockerfile.media` runs `trove-nas` as non-root (`TROVE_UID:TROVE_GID`)
while keeping private modes (`0700` directories, `0600` config/secret files,
`0500` companion workers), bind-mounted NAS trees (`$VOLUME_ROOT`, `$SCRATCH_ROOT`,
`$CONFIG_ROOT` excluding `pg-password`, `$PLUGIN_ROOT`, `$INPUT_ROOT`, and
`$VIDEO_TOOLS_CONFIG`) must be owned by `TROVE_UID:TROVE_GID`, while `$PG_ROOT`
and `$CONFIG_ROOT/pg-password` remain exclusively owned by PostgreSQL's
`postgres` UID (`0700`/`0600`). When deploying via `./deploy`, non-root NAS
images are detected automatically (or overridden via `nas_uid`/`nas_gid` in the
release request), preserving private modes and separate PostgreSQL ownership.
When invoking `docker compose` manually, provision ownership explicitly before
starting:

```sh
chown -R "$TROVE_UID:$TROVE_GID" "$VOLUME_ROOT" "$SCRATCH_ROOT" "$PLUGIN_ROOT" "$INPUT_ROOT"
chown "$TROVE_UID:$TROVE_GID" "$CONFIG_ROOT" "$VIDEO_TOOLS_CONFIG" \
  "$CONFIG_ROOT"/{nas.json,database-url,library.token,management.token,tls.crt,tls.key}
chmod 0700 "$VOLUME_ROOT" "$SCRATCH_ROOT" "$CONFIG_ROOT" "$PLUGIN_ROOT" "$INPUT_ROOT"
chmod 0600 "$VIDEO_TOOLS_CONFIG" \
  "$CONFIG_ROOT"/{nas.json,database-url,library.token,management.token,tls.crt,tls.key}
# Keep PostgreSQL data and password file owned exclusively by the postgres UID:
chown "$PG_UID" "$PG_ROOT" "$CONFIG_ROOT/pg-password"
chmod 0700 "$PG_ROOT" && chmod 0600 "$CONFIG_ROOT/pg-password"
```

Hardware acceleration is strictly opt-in and fail-closed: nodes without a render
device must not mount `/dev/dri/renderD128` or configure `"vaapi"`/`"qsv"`, and
lossless remux never uses hardware decode verification.
