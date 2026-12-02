# Catalog search benchmark

Run the release build on an isolated library. The shared corpus creates one million searchable Works, People, Tags, directories and Files by default, plus 35 fixed search and directory records. Its text, paths and public numbers are deterministic. A repeated preparation with the same size and corpus version retains committed batches. Use a new workspace and database when changing the size or corpus version. Record the source revision, host hardware, browser version, PostgreSQL version, network path and cache conditions with the measurements.

Build the native probe with the locked `tools/trove-bench` workspace.

```sh
cargo build --locked --release --manifest-path tools/trove-bench/Cargo.toml --bin catalog_search_probe
```

Put the disposable database's SQLite or PostgreSQL URL in an owner-only file. Prepare the workload before sampling. Keep the size at one million for target evaluation. Set `--rows 256` for a smoke run.

```sh
probe=tools/trove-bench/target/release/catalog_search_probe
"$probe" --workspace catalog-search-probe prepare --database-url-file "$fixture_url_file" > prepared.json
"$probe" --workspace catalog-search-probe measure --database-url-file "$fixture_url_file" > hot.json
"$probe" --workspace catalog-search-probe measure --database-url-file "$fixture_url_file" --cold --rounds 3 > cold.json
```

Measure the NAS through its authenticated listener with `measure --https "$endpoint" --cert-file "$cert" --token-file "$library_token"` and the native daemon through `measure --socket "$platform_socket"`. Both use the same query code and top-20 limit. The cold mode opens a fresh Owner or client for each query. For a cold NAS process, strictly reopen the provisioned test service before each `--cold --rounds 1 --case NAME` sample. Collect the samples in the same cold report and identify server and OS cache conditions in the environment JSON.

The browser probe runs in a dedicated worker and opens the actual OPFS index from a new worker for each cold sample. It uses a disposable persistent-profile directory to obtain the regular Chrome storage quota. Generate bindings with the `wasm-bindgen` version in the root lock.

```sh
cargo build --locked --release -p trove-core --target wasm32-unknown-unknown --example catalog_search_browser
wasm-bindgen --target web --out-dir "$bindings" --out-name bindings \
  target/wasm32-unknown-unknown/release/examples/catalog_search_browser.wasm
node crates/trove-core/tests/search_support/opfs.mjs "$bindings" "$playwright_index" probe > opfs.json
```

Set `TROVE_SEARCH_FIXTURE_ITEMS`, `TROVE_SEARCH_HOT_ROUNDS` and `TROVE_SEARCH_COLD_ROUNDS` for bounded browser smoke tests. The report verifies corpus size, query coverage and exact result counts across backends, and stable first pages across repeated runs on each backend. It emits overall and per-query P50 and P95, index payload sizes and preparation times. Use the first-connection fields when comparing cold end-to-end latency.

```sh
python3 tools/trove-bench/src/catalog_search/report.py --rows 1000000 \
  --sqlite sqlite-prepared.json sqlite-hot.json sqlite-cold.json \
  --postgres pg-prepared.json pg-hot.json pg-cold.json \
  --opfs opfs.json --environment environment.json
```
