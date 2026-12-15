# trove-media-analysis

Standalone Rust media fingerprinting, perceptual visual clarity scoring,
sub-clip/re-edit matching, and NAS batch analysis crate (`trove-media-analyzer`).

## Components

- `pdq`: Pure-Rust Meta PDQ 256-bit perceptual hasher (2-pass Jarosz tent filter,
  image-domain gradient quality, 64x64 -> 16x16 DCT, Torben median, and exact
  DCT-space horizontal-mirror `flip_y`).
- `clarity`: Full-resolution grayscale perceptual visual clarity scorer (`Q00..Q99`)
  combining conservative letterbox `cropdetect`, 1D Hann-windowed FFT Nyquist
  cutoff estimation (`H_eff`), block-wise Immerkaer noise estimation, Wang-Bovik
  8x8 macroblock discontinuity & flat-block dead-zone detection, noise-compensated
  Tenengrad sharpness, codec-normalized bitrate headroom, and a Layer-2 aligned
  intra-cluster tie-breaker.
- `extract`: Single-pass VA-API / CPU FFmpeg + `ffprobe` video extractor (streaming
  raw grayscale frames over stdout with strict timeouts and zero temp files) plus
  native image decoding (`image` crate with FFmpeg fallback).
- `index` & `cluster`: Exact 16x16-bit Multi-Index Hashing (MIH) index with 100%
  recall up to Hamming distance 31, symmetric stop-frame suppression, 1D Hough
  offset voting + monotonic run alignment (`01-exact`, `02-high-similar`,
  `03-clip-overlap`, `04-edit-match`), anti-daisy-chain majority-degree pruning,
  hub-centered clip/edit grouping, and clarity-based member ranking.
- `state` & `sync`: Isolated WAL-mode SQLite state store (`media_analysis.sqlite`)
  preserving stable monotonic cluster keys (`G00001`, ...), immediate Phase 0
  byte-exact flushing, Phase 1 parallel analysis + incremental re-clustering, and
  `ChangeSummaryBatchPacker`-bounded single-flight CRDT synchronization over
  Weft `platform.sock`.

## Reference images

To run the optional PDQ parity test against Meta's reference images, set
`TROVE_PDQ_FIXTURES` to the `pdq/data/reg-test-input/dih` directory in a
ThreatExchange checkout. The test reads `bridge-1-original.jpg` and
`bridge-6-flipy.jpg` from that directory.

## State format

The catalog owns all similarity declarations. Its three durable commands together
define the current schema. Installation can resume after the first or second
command if both the live definitions and their IDs match the durable prefix.
All other partial, duplicate or incompatible declarations block publication.
Cluster identity requires a matching numeric ID,
canonical key and external ID. Display titles do not identify clusters.

The rebuildable SQLite cache uses `user_version = 3` and the exact current
table and index definitions. Only an empty database is initialized. Use a new
state path for an incompatible cache. The analyzer hydrates published clusters
before allocating keys and recomputes local fingerprints and pair matches.

## Usage

```bash
trove-media-analyzer \
  --platform-socket /volume/library/platform.sock \
  --workspace-id trove-prod \
  --cas-root /volume/library/cas/objects \
  --state-db /state/media_analysis.sqlite \
  --media-kind video \
  --workers 4 \
  --vaapi-device /dev/dri/renderD128 \
  --batch-interval-ms 1500 \
  --cluster-every 250 \
  --once
```

## Attribution & Licenses

- `src/pdq.rs` ports the Meta ThreatExchange PDQ algorithm (Copyright (c) Meta
  Platforms, Inc. and affiliates, BSD 3-Clause License; full notice retained in
  `src/pdq.rs`) and Torben Mogensen's median algorithm (public domain).

