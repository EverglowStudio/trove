// Real Node N-API smoke test for trove-ffi: open provisioned host, observe state stream, close, and reopen.
import assert from 'node:assert/strict';
import { pathToFileURL } from 'node:url';

const [dataRoot, entryPath] = process.argv.slice(2);
assert(dataRoot && entryPath, 'usage: node tools/node-smoke.mjs <DATA_ROOT> <BINDINGS_ENTRY>');

const { trove_ffi: api, close: closeBindings, releaseReference } = await import(pathToFileURL(entryPath).href);
const workspaceId = 'trove-node-smoke';
const location = { tag: 'Local' };

async function exercise(round) {
  const library = await api.TroveLibrary.openExisting(dataRoot, workspaceId, location);
  let stream;
  try {
    const initial = library.snapshot();
    assert(initial && typeof initial === 'object', `round ${round}: missing initial snapshot`);
    stream = library.states();
    const first = await stream.next();
    assert.equal(first.done, false, `round ${round}: states stream ended prematurely`);
    await library.showDirectory(null);
    await library.refresh();
    await stream.cancel();
    stream = undefined;
    const report = await library.close();
    assert.equal(report.firstError, null, `round ${round}: unexpected close firstError`);
    assert.deepEqual(report.cleanupErrors, [], `round ${round}: unexpected cleanupErrors`);
    assert.equal(report.mediaDrained, true);
    assert.equal(report.cacheClosed, true);
    assert.equal(report.clientLocalDrained, true);
    assert.equal(report.clientCleanupAcknowledged, true);
    assert.equal(report.hostClosed, true);
    return report;
  } finally {
    if (stream) await stream.cancel().catch(() => {});
    await library.close().catch(() => {});
    releaseReference(library);
  }
}

try {
  const first = await exercise(1);
  const second = await exercise(2);
  console.log(JSON.stringify({
    status: 'passed',
    product: 'trove-ffi',
    reopened: true,
    firstHostClosed: first.hostClosed,
    secondHostClosed: second.hostClosed,
  }));
} finally {
  await closeBindings();
}
