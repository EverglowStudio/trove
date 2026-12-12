import { audioProbe, boot, closeAudio, closeVideo, expect, observeObjects, observeVideoFailures, openChannel, sameVideo, seekFrame, test, tone, videoSample, webVtt } from "./video-fixtures.ts";

for (const identity of ["video-1080p", "video-4k", "video-long-gop", "video-vfr"]) {
  test(`native ${identity}: real frames and container-PTS seeks retain one media object`, async ({ page }, info) => {
    await observeObjects(page);
    await boot(page);
    const entry = videoSample(identity);
    await page.getByLabel("Choose media files").setInputFiles(entry.path);
    await expect(page.getByTestId("media-phase")).toHaveAttribute("data-phase", "Ready");
    expect(await page.evaluate(() => window.__troveMedia.session()!.snapshot().capabilities!.backend)).toBe("html-video");
    await page.evaluate(() => {
      window.__videoContractElement = document.querySelector("video")!;
      window.__videoContractUrl = window.__videoContractElement.currentSrc;
    });
    await page.getByRole("button", { name: "Play", exact: true }).click();
    await expect.poll(() => page.evaluate(() => Number(window.__troveMedia.session()!.snapshot().presentedReports))).toBeGreaterThan(2);
    await page.getByRole("button", { name: "Pause", exact: true }).click();
    await expect(page.getByTestId("media-phase")).toHaveAttribute("data-phase", "Paused");
    const seeks = [];
    for (const target of entry.actual.seek_targets_seconds) seeks.push(await seekFrame(page, identity, target));
    await info.attach("frame-seeks.json", { body: JSON.stringify({ source: entry.sha256, seeks,
      capabilities: await page.evaluate(() => window.__troveMedia.session()!.snapshot().capabilities),
    }, (_, value) => typeof value === "bigint" ? value.toString() : value, 2), contentType: "application/json" });
    await page.screenshot({ path: info.outputPath(`${identity}-exact-frame.png`) });
    await closeVideo(page);
  });
}

test("1x/2x/4x execute on native clock and continue presenting", async ({ page }, info) => {
  await observeObjects(page);
  await boot(page);
  await page.getByLabel("Choose media files").setInputFiles(videoSample("video-1080p").path);
  await expect(page.getByTestId("media-phase")).toHaveAttribute("data-phase", "Ready");
  await page.evaluate(() => { window.__videoContractElement = document.querySelector("video")!; window.__videoContractUrl = window.__videoContractElement.currentSrc; });
  const rates = [];
  for (const rate of [1, 2, 4]) {
    await seekFrame(page, "video-1080p", 0.25);
    const before = await page.evaluate(rate => {
      const session = window.__troveMedia.session()!;
      session.command({ tag: "SetRate", rate });
      session.command({ tag: "Play" });
      return Number(session.snapshot().presentedReports);
    }, rate);
    await expect.poll(() => page.evaluate(() => window.__troveMedia.session()!.snapshot().observedRate)).toBe(rate);
    await expect.poll(() => page.evaluate(() => Number(window.__troveMedia.session()!.snapshot().presentedReports))).toBeGreaterThan(before + 2);
    rates.push(await page.evaluate(() => ({ nativeRate: window.__videoContractElement.playbackRate,
      currentTime: window.__videoContractElement.currentTime, reports: String(window.__troveMedia.session()!.snapshot().presentedReports) })));
    await page.getByRole("button", { name: "Pause", exact: true }).click();
    await expect(page.getByTestId("media-phase")).toHaveAttribute("data-phase", "Paused");
  }
  await info.attach("native-rates.json", { body: JSON.stringify(rates), contentType: "application/json" });
  await sameVideo(page);
  await closeVideo(page);
});

test("actual MKV audio packets switch through MSE; embedded SRT is not advertised", async ({ page }, info) => {
  await observeObjects(page);
  await boot(page);
  await observeVideoFailures(page);
  try {
    await page.getByLabel("Choose media files").setInputFiles(videoSample("video-tracks").path);
    await expect(page.getByTestId("media-phase")).toHaveAttribute("data-phase", "Ready");
    const tracks = await page.evaluate(() => {
      window.__videoContractElement = document.querySelector("video")!;
      window.__videoContractUrl = window.__videoContractElement.currentSrc;
      return window.__troveMedia.session()!.snapshot().capabilities!.tracks;
    });
    expect(tracks.filter(track => track.kind === "Audio")).toHaveLength(2);
    expect(tracks.filter(track => track.kind === "Subtitle")).toHaveLength(0);
    expect(await page.evaluate(() => window.__troveMedia.session()!.snapshot().capabilities!.output)).toBe("HTMLVideoElement/fMP4-remux");
    await audioProbe(page);
    await page.getByRole("button", { name: "Play", exact: true }).click();
    const originalTone = await tone(page);
    expect(Math.abs(originalTone - 440)).toBeLessThan(20);
    await page.getByRole("button", { name: "Pause", exact: true }).click();
    await expect(page.getByTestId("media-phase")).toHaveAttribute("data-phase", "Paused");
    const selection = tracks.filter(track => track.kind === "Audio")[1]!.id;
    await page.evaluate(id => window.__troveMedia.session()!.command({ tag: "SelectTrack", kind: "Audio", id }), selection);
    await expect.poll(() => page.evaluate(() => window.__troveMedia.session()!.snapshot().observedAudioTrack)).toBe(selection);
    expect(await page.evaluate(() => window.__troveMedia.inspect().surface.video?.selectedAudio)).toBe(selection);
    await page.getByRole("button", { name: "Play", exact: true }).click();
    await expect.poll(() => tone(page)).toBeGreaterThan(620);
    const selectedTone = await tone(page);
    expect(Math.abs(selectedTone - 660)).toBeLessThan(20);
    const before = await page.evaluate(() => Number(window.__troveMedia.session()!.snapshot().presentedReports));
    await expect.poll(() => page.evaluate(() => Number(window.__troveMedia.session()!.snapshot().presentedReports))).toBeGreaterThan(before + 2);
    await sameVideo(page);
    await info.attach("mkv-track-path.json", { body: JSON.stringify(await page.evaluate(() => ({ tracks: window.__troveMedia.session()!.snapshot().capabilities!.tracks,
      resources: window.__troveMedia.inspect().surface, embeddedSrt: "Unsupported", output: "original encoded packets remuxed to fMP4" }))), contentType: "application/json" });
    await info.attach("decoded-track-tones.json", { body: JSON.stringify({ originalTone, selectedTone, expected: [440, 660] }), contentType: "application/json" });
    await closeAudio(page);
    await closeVideo(page);
  } finally {
    await info.attach("mkv-failure-diagnostics.json", { body: JSON.stringify({ source: videoSample("video-tracks").sha256,
      browser: await page.evaluate(() => ({ failures: window.__videoContractFailures,
        state: window.__troveMedia.session()?.snapshot() ?? null, inspect: window.__troveMedia.inspect(),
        objects: { urls: window.__videoContractObjects.urls.size,
          media: window.__videoContractObjects.media.map(source => ({ state: source.readyState, buffers: source.sourceBuffers.length })) },
      })) }, (_, value) => typeof value === "bigint" ? value.toString() : value, 2), contentType: "application/json" });
  }
});

test("fixed WebVTT File renders cues, follows exact seek, disables and releases", async ({ page, videoServer }, info) => {
  await observeObjects(page);
  await boot(page);
  await openChannel(page, videoServer.select("video-1080p"), webVtt());
  await expect.poll(() => page.evaluate(() => window.__troveMedia.session()!.snapshot().capabilities!.tracks.filter(track => track.kind === "Subtitle").length)).toBe(1);
  const subtitle = await page.evaluate(() => window.__troveMedia.session()!.snapshot().capabilities!.tracks.find(track => track.kind === "Subtitle")!.id);
  await page.evaluate(id => window.__troveMedia.session()!.command({ tag: "SelectTrack", kind: "Subtitle", id }), subtitle);
  await expect.poll(() => page.evaluate(() => window.__troveMedia.session()!.snapshot().observedSubtitleTrack)).toBe(subtitle);
  await seekFrame(page, "video-1080p", 0.5);
  await expect.poll(() => page.evaluate(() => Array.from(window.__videoContractElement.textTracks).flatMap(track =>
    Array.from(track.activeCues ?? []).map(cue => (cue as VTTCue).text)).join(" "))).toContain("合成字幕 1");
  await page.screenshot({ path: info.outputPath("webvtt-cue-1.png") });
  await seekFrame(page, "video-1080p", 2.5);
  await expect.poll(() => page.evaluate(() => Array.from(window.__videoContractElement.textTracks).flatMap(track =>
    Array.from(track.activeCues ?? []).map(cue => (cue as VTTCue).text)).join(" "))).toContain("合成字幕 2");
  await page.screenshot({ path: info.outputPath("webvtt-cue-2.png") });
  await page.evaluate(() => window.__troveMedia.session()!.command({ tag: "SelectTrack", kind: "Subtitle", id: null }));
  await expect.poll(() => page.evaluate(() => window.__troveMedia.session()!.snapshot().observedSubtitleTrack)).toBeNull();
  expect(await page.evaluate(() => Array.from(window.__videoContractElement.textTracks).every(track => track.mode === "disabled"))).toBe(true);
  await closeVideo(page);
});

test("real HTTP expiry renews fixed identity and crosses into renewed GOP without src/session reset", async ({ page, videoServer }, info) => {
  await observeObjects(page);
  await boot(page);
  const channel = videoServer.select("video-1080p");
  await openChannel(page, channel);
  const before = await page.evaluate(() => ({ generation: window.__troveMedia.session()!.snapshot().generation.toString(),
    source: window.__troveMedia.session()!.snapshot().source }));
  const first = videoServer.rows.length;
  videoServer.expire();
  await page.getByRole("button", { name: "Play", exact: true }).click();
  await expect.poll(() => page.evaluate(() => Number(window.__troveMedia.session()!.snapshot().sourceRenewals))).toBe(1);
  await expect.poll(() => page.evaluate(() => window.__troveMedia.session()!.snapshot().capabilities!.seamlessRenewal)).toBe("Supported");
  await expect.poll(() => page.evaluate(() => window.__videoContractElement.currentTime)).toBeGreaterThan(2.5);
  await sameVideo(page);
  const after = await page.evaluate(() => ({ generation: window.__troveMedia.session()!.snapshot().generation.toString(),
    source: window.__troveMedia.session()!.snapshot().source }));
  expect(after).toEqual(before);
  const rows = videoServer.rows.slice(first);
  expect(rows.some(row => row.status === 401)).toBe(true);
  expect(rows.filter(row => row.method === "POST" && row.status === 200)).toHaveLength(1);
  expect(rows.filter(row => row.status === 206).every(row => row.ifMatch === channel.version && row.bytes <= 262_144)).toBe(true);
  await expect.poll(() => page.evaluate(() => window.__troveMedia.inspect().surface.video?.evicted ?? 0)).toBeGreaterThan(0);
  expect(await page.evaluate(() => Number(window.__troveMedia.inspect().budget!.compressed))).toBeLessThanOrEqual(33_554_432);
  await info.attach("renewal-ranges.json", { body: JSON.stringify(rows, null, 2), contentType: "application/json" });
  await closeVideo(page);
});

test("large fixed channel reads media ranges without materializing the padded source", async ({ page, videoServer }, info) => {
  await observeObjects(page);
  await boot(page);
  const channel = videoServer.padded();
  const first = videoServer.rows.length;
  await openChannel(page, channel);
  expect(channel.size).toBeGreaterThan(8_388_608);
  expect(await page.evaluate(() => window.__troveMedia.session()!.snapshot().capabilities!.backend)).toBe("mediabunny-mse");
  await page.getByRole("button", { name: "Play", exact: true }).click();
  await expect.poll(() => page.evaluate(() => Number(window.__troveMedia.session()!.snapshot().presentedReports))).toBeGreaterThan(2);
  await page.getByRole("button", { name: "Pause", exact: true }).click();
  await expect(page.getByTestId("media-phase")).toHaveAttribute("data-phase", "Paused");
  await seekFrame(page, "video-1080p", 3.25);
  const rows = videoServer.rows.slice(first);
  expect(rows.filter(row => row.status === 206).reduce((sum, row) => sum + row.bytes, 0)).toBeLessThan(channel.size);
  expect(rows.filter(row => row.status === 206).every(row => row.bytes <= 262_144 && row.ifMatch === channel.version)).toBe(true);
  await info.attach("padded-source-ranges.json", { body: JSON.stringify({ channel, originalMediaSha256: videoSample("video-1080p").sha256,
    construction: "media fixture MP4 bytes plus one valid 16 MiB free box; no longer-duration claim", rows }, null, 2), contentType: "application/json" });
  await closeVideo(page);
});

for (const fault of ["changed-renewal", "range-integrity"]) {
  test(`${fault} remains a typed failure through real close`, async ({ page, videoServer }) => {
    await observeObjects(page);
    await boot(page);
    await openChannel(page, videoServer.select("video-1080p"));
    if (fault === "changed-renewal") { videoServer.changeOnRenew(); videoServer.expire(); }
    else videoServer.corruptNextRange();
    await page.evaluate(() => window.__troveMedia.session()!.command({ tag: "Seek", positionUs: 3_200_000n }));
    await expect(page.getByTestId("media-phase")).toHaveAttribute("data-phase", "Failed");
    const expected = fault === "changed-renewal" ? "SourceChanged" : "Integrity";
    expect(await page.evaluate(() => window.__troveMedia.session()!.snapshot().error?.variant)).toBe(expected);
    await closeVideo(page);
    expect(await page.evaluate(() => window.__troveMedia.inspect().closeError)).toBe(expected);
  });
}

test("close cancels a real renewal, drains HTTP and disposes MSE objects", async ({ page, videoServer }) => {
  await observeObjects(page);
  await boot(page);
  await openChannel(page, videoServer.select("video-1080p"));
  const first = videoServer.rows.length;
  videoServer.blockRenew(); videoServer.expire();
  await page.evaluate(() => window.__troveMedia.session()!.command({ tag: "Seek", positionUs: 3_200_000n }));
  await expect.poll(() => videoServer.rows.slice(first).some(row => row.method === "POST")).toBe(true);
  await closeVideo(page);
  await expect.poll(() => videoServer.rows.slice(first).some(row => row.method === "POST" && row.disconnected)).toBe(true);
  videoServer.release();
  expect(await page.evaluate(() => window.__troveMedia.inspect().closeError)).toBeNull();
});

test("Rust budget refusal keeps a live lease charged until actual disposal", async ({ page, videoServer }) => {
  await observeObjects(page);
  await boot(page);
  await openChannel(page, videoServer.select("video-1080p"));
  await page.evaluate(() => {
    const session = window.__troveMedia.session()!;
    window.__videoContractLease = session.reserveResource(session.snapshot().generation, "Compressed", 27_262_976n, "Visible");
    window.__videoContractLease.finish();
    session.command({ tag: "Seek", positionUs: 3_000_000n });
  });
  await expect(page.getByTestId("media-phase")).toHaveAttribute("data-phase", "Failed");
  expect(await page.evaluate(() => window.__troveMedia.session()!.snapshot().error?.variant)).toBe("Busy");
  await page.evaluate(() => {
    window.__videoContractClosed = false;
    window.__videoContractCloseResult = null;
    window.__videoContractCloseWaitError = null;
    void window.__troveMedia.session()!.close().then(result => {
      window.__videoContractCloseResult = result; window.__videoContractClosed = true;
    }, error => { window.__videoContractCloseWaitError = String(error); window.__videoContractClosed = true; });
  });
  await expect(page.getByTestId("media-phase")).toHaveAttribute("data-phase", "Closing");
  await expect.poll(() => page.evaluate(() => ({ closed: window.__videoContractClosed, compressed: Number(window.__troveMedia.inspect().budget!.compressed) })))
    .toEqual({ closed: false, compressed: 27_262_976 });
  await page.evaluate(() => { window.__troveMedia.releaseReference(window.__videoContractLease!); window.__videoContractLease = null; });
  await closeVideo(page);
  expect(await page.evaluate(() => window.__troveMedia.inspect().closeError)).toBe("Busy");
  expect(await page.evaluate(() => ({ waitError: window.__videoContractCloseWaitError,
    firstError: window.__videoContractCloseResult?.firstError?.variant, cleanupErrors: window.__videoContractCloseResult?.cleanupErrors,
    omittedCleanupErrors: window.__videoContractCloseResult?.omittedCleanupErrors })))
    .toEqual({ waitError: null, firstError: "Busy", cleanupErrors: [], omittedCleanupErrors: 0 });
});
