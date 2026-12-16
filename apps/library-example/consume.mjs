// Run the same commands against the generated Electron and browser SDKs.
function check(value, step) {
  if (!value) throw new Error(step);
}

async function until(stream, matches) {
  for (;;) {
    const step = await stream.next();
    check(!step.done && !step.value.error, "Unexpected end or error in state stream");
    if (matches(step.value)) return step.value;
  }
}

async function terminal(stream, closed) {
  const state = await until(stream, closed);
  check((await stream.next()).done, "Stream continued after shutdown");
  return state;
}

function observe(scope, object) {
  const states = object.states();
  scope.defer(() => states.cancel());
  return states;
}

async function draw(image, media, canvas, release) {
  const probe = await image.probe();
  check(probe.header?.format === "Png" && probe.header.storedWidth === 2 &&
    probe.header.storedHeight === 2, "PNG header");

  // Discard the pixels and copied input before releasing their Rust reservations.
  using resources = new DisposableStack();
  const input = resources.adopt(image.reserveInput(), release);
  const read = resources.adopt(media.readAt(probe.sourceGeneration, 0n, Number(probe.source.size), "Visible"), release);
  const buffer = resources.adopt(await read.wait(), release);
  let encoded = buffer.copyBytes();
  resources.defer(() => { encoded = null; });
  check(BigInt(encoded.byteLength) === probe.source.size, "Incomplete read");
  input.finish();
  const surface = resources.adopt(image.reserveProbeSurface(), release);
  const bitmap = resources.adopt(await createImageBitmap(new Blob([encoded], { type: "image/png" })), b => b.close());
  surface.finish();
  image.configure({ width: bitmap.width, height: bitmap.height, frameCount: 1, loopCount: 1 });
  image.setView({ width: 2, height: 2, zoom: 1, centerX: 0.5, centerY: 0.5 });
  const work = image.nextFrame();
  check(work, "Missing decode pass");
  resources.adopt(work, release);
  const plan = work.request();
  check(plan.outputWidth === bitmap.width && plan.outputHeight === bitmap.height, "Unexpected decode plan");
  canvas.width = plan.outputWidth;
  canvas.height = plan.outputHeight;
  resources.defer(() => { canvas.width = canvas.height = 0; });
  const context = canvas.getContext("2d");
  const bytes = BigInt(Math.ceil(canvas.width * 4 / 64) * 64 * canvas.height);
  work.decoded(bitmap.width, bitmap.height, null, bytes);
  work.ensureCurrent();
  context.drawImage(bitmap, 0, 0);
  const receipt = work.submitted(BigInt(Math.floor(performance.now() * 1000)));
  const pixels = context.getImageData(0, 0, 2, 2).data.join();
  check(pixels === "255,0,0,255,0,255,0,255,0,0,255,255,255,255,0,255", "Decoded pixels");
  await new Promise(requestAnimationFrame);
  return { width: receipt.width, height: receipt.height, pass: receipt.pass, bytes: encoded.byteLength };
}

async function preview(api, library, entry, canvas, release) {
  await using refs = new AsyncDisposableStack();
  const facts = {};
  const handle = refs.adopt(await library.openEntry(entry), release);
  refs.defer(() => handle.close());
  const media = refs.adopt(handle.media(), release);
  const image = refs.adopt(api.TroveImageSession.open(media), release);
  const states = observe(refs, image);
  refs.defer(async () => {
    await image.close();
    const closed = await terminal(states, view => view.closeComplete && !view.closeError);
    const report = await media.close();
    const budget = media.snapshot().budget;
    check(!report.firstError && !report.cleanupErrors.length && !report.omittedCleanupErrors &&
      !budget.resources && !budget.inFlight && !budget.compressedBytes && !budget.decodedBytes, "Preview drain");
    facts.terminal = closed.phase;
    facts.resources = budget.resources;
  });
  await until(states, view => view.phase === "Probing");
  const frame = await draw(image, media, canvas, release);
  await until(states, view => view.phase === "Submitted" && view.submitted?.pass === frame.pass);
  facts.frame = frame;
  return facts;
}

async function browse(api, { releaseReference: release }, { root, canvas, native, show }, create) {
  await using refs = new AsyncDisposableStack();
  const facts = {};
  const started = performance.now();
  const library = refs.adopt(await api.TroveLibrary.openExample(root, create), release);
  const states = observe(refs, library);
  refs.defer(async () => {
    const closing = performance.now();
    const report = await library.close();
    const closed = await terminal(states, view => view.closed);
    facts.closeMs = Math.round(performance.now() - closing);
    check(!report.firstError && !report.cleanupErrors.length && report.mediaDrained &&
      report.clientLocalDrained && report.clientCleanupAcknowledged, "Library drain");
    check(native ? report.cacheClosed && report.hostClosed : !report.cacheClosed && report.hostClosed === null,
      "Backing close report");
    facts.closed = closed.closed;
    facts.mediaDrained = report.mediaDrained;
    facts.clientDrained = report.clientLocalDrained;
    show("Library closed · streams ended");
  });
  const page = parent => until(states, view => !view.loading && !view.thumbnails.validationPending &&
    view.parentItemId === parent);
  const roots = await page(null);
  facts.rootsReadyMs = Math.round(performance.now() - started);
  facts.rootCount = roots.entries.length;
  const folder = name => roots.entries.find(e => e.kind === "Folder" && e.displayName === name)?.itemId;
  const pages = folder("Pages"), pictures = folder("Pictures");
  check(roots.entries.length === 2 && pages && pictures, "Root directories");
  show(create ? "Opened · Pages and Pictures" : "Reopened · Pages and Pictures");

  const observer = observe(refs, library);
  check((await observer.next()).value?.revision === roots.revision, "Independent first frame");
  await observer.cancel();
  check((await observer.next()).done, "Observer did not end");
  await library.showDirectory(pages);
  const first = await page(pages);
  check(first.entries.length === 64 && first.hasMore && first.through, "First page");
  await library.nextPage();
  const last = await until(states, view => !view.loading && !view.thumbnails.validationPending &&
    view.parentItemId === pages && !view.hasMore);
  const ids = new Set([...first.entries, ...last.entries].map(e => e.itemId));
  check(last.entries.length === 1 && ids.size === 65, "Continuation");
  facts.observerCancelled = true;
  facts.pageSizes = [first.entries.length, last.entries.length];
  show(`Pages · ${first.entries.length} + ${last.entries.length} items`);

  await library.showDirectory(pictures);
  const files = await page(pictures);
  const [entry] = files.entries;
  check(files.entries.length === 1 && entry.displayName === "Palette.png" && entry.file?.mediaType === "image/png",
    "Pictures directory");
  const sibling = refs.adopt(await library.openEntry(entry), release);
  refs.defer(() => sibling.close());
  const media = refs.adopt(sibling.media(), release);
  facts.preview = await preview(api, library, entry, canvas, release);
  // No extension or MIME hint. Only a successful byte probe can identify the image.
  const route = await media.selectReader({ name: "sibling", mediaType: null, platformKind: null }, null);
  facts.siblingReadable = route.tag === "Image";
  check(facts.siblingReadable, "Closing one preview invalidated its sibling");
  const { frame } = facts.preview;
  show(`Pictures · ${frame.width} × ${frame.height} PNG · pixels verified`);
  return { entry, facts };
}

export async function consume(api, platform, host) {
  await using runtime = new AsyncDisposableStack();
  runtime.defer(() => platform.close());
  const first = await browse(api, platform, host, true);
  const reopened = await browse(api, platform, host, false);
  const sameFile = first.entry.itemId === reopened.entry.itemId && first.entry.entryId === reopened.entry.entryId &&
    first.entry.file.hash === reopened.entry.file.hash;
  check(sameFile, "Persistent file identity changed");
  return { first: first.facts, reopened: reopened.facts, sameFile };
}
