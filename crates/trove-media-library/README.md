# Media sources and metadata

Use **Media → WebDAV folder** to approve an existing library. For a JSON service, start with [series](examples/series/manifest.json) or [metadata](examples/metadata/manifest.json). A source and a scraper can come from different publishers.

## Connect a JSON endpoint

1. Copy the manifest, assign a stable package ID, and change `base` to the service origin. Keep account details out of the file.
2. Set `list` or `lookup` to an origin-relative path. Trove percent-encodes `{title}` and `{cursor}`. Set `rows` and the optional next-page `cursor` to JSON pointers into the response. Each `map` value is a pointer relative to one row.
3. Serve the manifest as UTF-8 JSON. In **Media → Manifest URL**, paste the address, inspect the origin and requested capabilities, assign an instance, and try a representative search. Approve local networking separately for a private server.
4. Open a video and choose **Metadata → Library priorities**. Enter the scraper IDs in preference order for each field. Include `local.nfo` to allow that field from a chosen NFO file. An empty list excludes every provider for the field.

For example, the catalog may return the following page. Omit `next` on the last page.

```json
{"items":[{"id":"e1","work":"show","name":"First","file":"/e1.mp4","subs":"/e1.srt","comments":"/e1.xml"}],"next":"2"}
```

Keep stable IDs separate from temporary delivery URLs. A direct file needs a strong revision and correct byte ranges. A source may supply a shared `timelineKey` such as `series:1:cut1` for an exact comment match across providers. Different cuts need different keys. A title alone cannot identify the edit.

## Adapt a custom response

Copy [script](examples/script/main.js) and its manifest for a catalog, or [scraper](examples/scraper/main.js) and its manifest for metadata. Each exported function receives a request and a host context. Use `http.getJson` and, only with explicit permission, `http.postJson`. Return JSON values. Rust validates results and owns all media reads. A catalog page may contain 128 entries. Return up to eight candidates per lookup.

The default script budget is five seconds, eight requests, a 16 MiB heap, a 256 KiB stack and 1 MiB per JSON or response buffer. The host admits four runtimes at a time. Expect a fresh runtime on each call. An instance is scoped to the package ID, approved base and selected account label. The device stores approval receipts separately from account credentials.

Use a separate public label for each account. Basic sign-in also binds the username, so changing the password preserves progress. API keys and bearer tokens have no verified account endpoint. A different token requires a new approval and opens a separate scope. Only the scoped identifier is retained. Credentials stay out of the manifest, script and saved receipt.

## Publish a directory

From this crate's `examples` directory, run the index generator on the package directories you intend to distribute.

```sh
cargo run --quiet -p trove-media-library --example media_index -- series metadata script scraper > index.json
```

Serve `index.json` and those four directories under the same origin. Enter the index address under **Media → Plugin repository**. The index contains each package ID, relative manifest path and digest of the exact inputs. Regenerate after any byte change. Verify the publisher independently. Previewing the index or manifest runs no script. Each device approves each installation and update separately.

The [loopback test](tests/host.rs) serves a synthetic catalog and exercises both sources with both scrapers, including a real range read. Run `cargo test -p trove-media-library --test host authoring_examples` and `cargo test -p trove-media-library --example media_index` in a linked workspace.
