# Trove row recovery and wire cost

Run from the integrated Trove checkout with the matching Weft workspace. Set
`WW` to the absolute path of that workspace. Choose a fresh output directory.

```sh
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 just --justfile "$WW/justfile" cached-cargo test --locked -p trove-ffi --lib ui::rows::tests
python3 tools/adoption/row_cost.py /tmp/trove-rows-001 --justfile "$WW/justfile"
```

The first command checks reconstruction, identity, integer fidelity and two
readers of one real session. The ignored cost test needs environment variables
provided by the second command. To reuse a matching release unit-test binary,
pass `--binary /path/to/trove_ffi-…` instead of `--justfile`.

## Paired trials

One release build supplies both implementations. The full side reproduces the
three UniFFI fields of e229ec87 (revision, generation, JSON), retaining a full
snapshot and cloning its string for a reader. This is a reconstruction of that
wire path, not a benchmark of an old checkout. The row side uses the current
`Frame::new`, `Frame::read` and generated record codec. Both sides serialize
the same deterministic JSON values once per publication, lower to UniFFI
bytes, lift those bytes and materialize a JSON display. The independent row
consumer moves rows from the previous display and decodes inserted runs.
Every final display must match the full projection.

Run order is full/row, row/full, full/row by default. Each side, layout and
size runs in a fresh process for each pair. Each process does three warmup
passes then twenty recorded passes over four cases.

* Initial publication sends a reset.
* One row changes title or job name.
* Every list reverses.
* A reader misses the reversal and receives a reset with another edit and
  a changed pending task. The row producer still constructs the adjacent patch.

Sizes are 10, 1,000 and 10,000 rows total, split across a root and two columns
plus an empty column, or in one activity list. These are synthetic projections
using the indexed fields. Timings exclude prior snapshot construction, input
generation, domain logic, channel scheduling, foreign language bindings and
native rendering. They include parser and consumer checks during the merge,
plus disposal of the previous display. Final equality checks are untimed.

## Reading the files

`source.json` captures the checkout, toolchain and executable path. Each
pair/layout/size/side file includes ordered raw samples and per-case summaries.
`summary.json` collects those summaries with medians, nearest-rank P95,
extrema and population standard deviations. Each metric ending in `_ns` is
elapsed nanoseconds for JSON encoding, frame construction, reader delivery,
wire lowering, lifting, display merge or the full timed interval. Wire bytes
measure the binary record payload, excluding transport framing. Full JSON bytes
are checked for agreement across each pair.

Peak RSS is measured in bytes for a whole process, including fixture data,
preparation, warmup and all four cases. It is unavailable where the system
time tool supplies no matching measurement. It cannot identify per-frame
allocation counts or a single case's resident cost.
