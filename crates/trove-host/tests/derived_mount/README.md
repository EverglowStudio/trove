# Materialized product mount tests

These macOS integration tests are ignored by default. They require a separately
built, signed, installed and enabled FSKit extension with filesystem type
`weftvq3`, and the matching prebuilt `weft.local-import` executable. The tests
do not build, sign or install anything. Run them only in the central native
validation queue with the caller's real OS mount authorization.

Each case initializes a new Trove library and a fresh mount catalog, imports two
small files through Management and the actual local-import process, and verifies
the resulting CAS bytes. Metadata fixtures use that library's existing Owner.
The mount registers the real `mount::derived::Namespace` with that same Owner.
Built-in `native` and `date_type` plans and their actual `DirectoryKey`s are
published through the product adapter. The failure case uses an explicitly named
custom plan with the existing count operation to force candidate SQL validation.
No replacement namespace or frozen member vector supplies mounted content.

The stable-list/failure Work fixture creates records and complete Artifact/File
binding facts inside one transaction on the host's existing Owner/Store. The
first bounded Item batch supplies canonical IDs; the second writes
`display_unit_ref` and presentation Work/Artifact references together with the
caller's title/delete/content changes. Both commit before observers are notified,
so 799-to-800 is still one visible transition with genuinely new Work members.
No incomplete binding or intermediate generation is published. The source-tree
fixture does not use this Work/binding helper.

Each Work fixture keeps the exact Artifact/File binding Edge ID from its mutation
receipt. Both stable-list deletions unlink that binding and tombstone the Work in
the same Item command: its live `trove:display_unit_ref` cannot reference a deleted
Work. The generation checks still require the old unvisited Work, its binding
and its original File metadata after that real deletion. Schema validation stays
enabled, and neither the Artifact nor the shared File is deleted.

The three independent cases are:

- `actual_product_stable_list_799_800_801_800_retained_and_reopen` (case
  `stable-list`): real OS listings of direct Work members at 799, 800, 801 and 800,
  with stable paths throughout; exact current lookups reject deleted/old names
  and read new/renamed members; cold native members updated/deleted after
  retention; exact old negative lookups; real
  directory leases and partial Darwin enumeration across cutovers; explicit
  cross-generation `InvalidDirectoryCookie`; an old File FD that preserves its
  inode and original bytes while current paths read replacement CAS content.
- `actual_product_native_source_hash_lookup_and_reopen`: two equal-label source
  namespaces and three distinct source occurrences, long decomposed raw
  components, cold exact OS lookup before mounted enumeration, rejection of a
  forged safe-name prefix and incorrect raw parent, and one materialized generation for
  every descendant. Source properties use the product's
  `SOURCE_REL_PATH`, `SOURCE_DIR_COMPONENTS` and
  `normalize::source_directory_components`. The indexed String/Many array and
  full path are written in one Create and remain below the 16 KiB property budget.
- `actual_product_failed_candidate_keeps_current_and_typed_failure`: a selected
  work directory in `fixture:required-date-index` forces real SQL validation.
  This custom plan wraps the date/type tree with an explicit `Operation::Adaptive`
  node whose count covers the two-member fixture. Built-in date/type lists have
  no count-dependent layout or candidate-validation requirement.
  Removing its required FirstImport index definition makes candidate preparation
  fail. The scheduler must publish `ItemError::PropertyNotIndexed` on
  `derived_failure`, keep the current saved binding and allow real OS reads and
  materialized pages. Restoring the definition must permit refresh and clear the
  typed failure.

The date/type preset always lists video bindings directly and generic other Work
directories directly, including above 800 members. Explicit date/type, native
creator and source-tree organization remain intact. The 799/800/801/800 workload
exercises paged CRUD and generation changes; it no longer expects provider/creator
directories to appear or disappear at a count boundary. Shared fixture page and
lookup helpers use each selection's saved definition for both built-in plans and
the explicit failure plan.

The failure case also exercises first publication through the product's single
owned host call: an actual authoritative directory occupies the requested name,
publication rejects before intent creation, and the durable owner count returns
to its prior value. Removing that directory permits the same boundary to publish.
An explicit v2 of the saved built-in native plan then keeps its directory key and
FileId, changes its digest/incarnation, preserves an admitted v1 enumeration and
lookup, and rejects the old cursor on a v2 call. Normal close/reopen checks both
the v2 binding and the original typed-failure boundary. The fixture adds one Work
for a real continuation; the independent 799/800/801/800 workload is unchanged.
Bounded events separately mark the proven conflict cleanup, normal collision
removal and settled retry, so a later publisher failure does not obscure the
last completed boundary.

Every successful case normally unmounts, closes the mount, joins the transport,
closes the host twice, and waits for the real provider's non-forced successful
exit. It then strictly reopens the same library/catalog, compares the exact
saved plan bytes and input version before attach, requires a new native session,
checks mounted bytes/listings, and normally closes again. No shutdown is replaced
by a process exit. An unresolved mount remains held with its service alive until
the central operator normally unmounts that exact owned path; the initial cleanup
failure still fails the test.

Business errors and cleanup errors are recorded separately. Panic unwinding also
attempts normal cleanup; process abort or an externally killed process cannot
promise that path. Native child output and resource credentials are never logged.
Run directories are retained for the central task's evidence/cleanup decisions.

Set all runtime inputs explicitly:

```sh
export WEFT_FSKIT_GATE_TYPE=weftvq3
export WEFT_LOCAL_IMPORT_EXECUTABLE=/absolute/path/to/prebuilt/weft-local-import
export WEFT_LOCAL_IMPORT_ARTIFACT=the-matching-provider-artifact
export WEFT_VQ3_PRODUCT_RUN_ROOT=/absolute/path/to/existing/evidence-directory
```

Missing inputs or any other filesystem type fail before library creation.
`WEFT_VQ3_PRODUCT_RUN_ROOT` must already exist. Each case creates an independent
UUID-named subdirectory containing its library, source files, mountpoint and
`events.jsonl`. An explicit `verdict` with `passed=true` follows both normal close
cycles; the presence of source files or an earlier successful event is not a
passing runtime result.

Build this test target with the integrated product/shared sources and the central
queue's existing Cargo configuration and target directory. The package's pinned
toolchain is used; there are no new dependencies or Cargo manifest changes.
For a prepared central environment, from the Trove repository:

```sh
CARGO_INCREMENTAL=0 cargo test --locked --offline \
  --config "$WEFT_VQ3_CARGO_CONFIG" --target-dir "$WEFT_VQ3_TARGET" \
  -j 2 -p trove-host --test derived_mount --no-run
```

Use the workspace's `just cached-cargo` frontend and run `just storage-check`
before each new build when invoking from the containing workspace. After the
central build, run its exact reported test executable without another build:

```sh
"$WEFT_VQ3_PRODUCT_TEST_BIN" --ignored --test-threads=1 --nocapture
```

An individual case can be selected with its full name and `--exact`. The three
cases intentionally isolate their libraries and failure mutations. Native
799/800/801/800 observations do not claim million-item, PostgreSQL, media playback
or other-platform coverage. Formatting/parsing and patch checks are source-only
evidence, never compilation or runtime acceptance.
