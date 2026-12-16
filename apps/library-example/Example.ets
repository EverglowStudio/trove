import { drawing } from '@kit.ArkGraphics2D'
import { systemDateTime } from '@kit.BasicServicesKit'
import { image } from '@kit.ImageKit'
import {
  ImageReceipt, ImageState, LibraryEntry, LibraryView, TroveImageSession, TroveLibrary, TroveMediaSession,
  UniFfiStream, trove_ffi
} from 'trove-sdk'
import { releaseReference, session } from 'trove-sdk/platform'

function nowMs(): number {
  return systemDateTime.getUptime(systemDateTime.TimeType.STARTUP)
}

async function until<T>(states: UniFfiStream<T>, matches: (state: T) => boolean): Promise<T> {
  while (true) {
    const next = await states.next()
    if (next.kind !== 'item') throw new Error('Unexpected end of state stream')
    if (matches(next.value)) return next.value
  }
}

function page(states: UniFfiStream<LibraryView>, parent: string | null, last: boolean = false): Promise<LibraryView> {
  return until(states, (view: LibraryView): boolean => {
    if (view.error !== null || view.closing) throw new Error('Directory read failed')
    return view.parentItemId === parent && !view.loading && !view.thumbnails.validationPending && (!last || !view.hasMore)
  })
}

function folder(roots: LibraryView, name: string): string {
  for (const entry of roots.entries) {
    if (entry.kind.tag === 'Folder' && entry.displayName === name) return entry.itemId
  }
  throw new Error('Missing directory')
}

async function draw(preview: TroveImageSession, bitmap: image.PixelMap): Promise<ImageReceipt> {
  const size = (await bitmap.getImageInfo()).size
  preview.configure({ width: size.width, height: size.height, frameCount: 1, loopCount: 1 })
  preview.setView({ width: 2, height: 2, zoom: 1, centerX: 0.5, centerY: 0.5 })
  const work = preview.nextFrame()
  if (work === null) throw new Error('Missing decode pass')
  try {
    const plan = work.request()
    if (plan.outputWidth !== size.width || plan.outputHeight !== size.height) throw new Error('Unexpected decode plan')
    const output = image.createPixelMapSync({ size: size, editable: true, pixelFormat: image.PixelMapFormat.RGBA_8888 })
    try {
      work.decoded(size.width, size.height, null, BigInt(output.getPixelBytesNumber()))
      const canvas = new drawing.Canvas(output)
      work.ensureCurrent()
      canvas.drawImage(bitmap, 0, 0)
      const receipt = work.submitted(BigInt(nowMs()) * 1000n)
      const pixels = new ArrayBuffer(16)
      await output.readPixelsToBuffer(pixels)
      if (new Uint8Array(pixels).join(',') !== '255,0,0,255,0,255,0,255,0,0,255,255,255,255,0,255') {
        throw new Error('Unexpected decoded pixels')
      }
      return receipt
    } finally {
      await output.release()
    }
  } finally {
    releaseReference(work)
  }
}

async function read(media: TroveMediaSession, probe: ImageState): Promise<Uint8Array> {
  const task = media.readAt(probe.sourceGeneration, 0n, Number(probe.source.size), trove_ffi.WorkPriority.Visible)
  try {
    const buffer = await task.wait()
    try {
      const bytes = buffer.copyBytes()
      if (BigInt(bytes.byteLength) !== probe.source.size) throw new Error('Incomplete read')
      return bytes
    } finally {
      releaseReference(buffer)
    }
  } finally {
    releaseReference(task)
  }
}

async function decode(preview: TroveImageSession, media: TroveMediaSession): Promise<ImageReceipt> {
  const probe = await preview.probe()
  const header = probe.header
  if (header === null || header.format.tag !== 'Png' || header.storedWidth !== 2 || header.storedHeight !== 2) {
    throw new Error('Unexpected PNG header')
  }
  const input = preview.reserveInput()
  if (input === null) throw new Error('Missing image input lease')
  try {
    const bytes = await read(media, probe)
    input.finish()
    const source = image.createImageSource(bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength))
    try {
      const surface = preview.reserveProbeSurface()
      try {
        const bitmap = await source.createPixelMap({ desiredPixelFormat: image.PixelMapFormat.RGBA_8888 })
        try {
          surface.finish()
          return await draw(preview, bitmap)
        } finally {
          await bitmap.release()
        }
      } finally {
        releaseReference(surface)
      }
    } finally {
      await source.release()
    }
  } finally {
    releaseReference(input)
  }
}

async function preview(media: TroveMediaSession): Promise<number> {
  const viewer = trove_ffi.TroveImageSession.open(media)
  const states = viewer.states()
  try {
    const first = await states.next()
    if (first.kind !== 'item' || first.value.phase.tag !== 'Probing') throw new Error('Missing first image state')
    const frame = await decode(viewer, media)
    await until(states, (view: ImageState): boolean => {
      if (view.error !== null) throw new Error('Preview failed')
      return view.phase.tag === 'Submitted' && view.submitted?.pass.tag === frame.pass.tag
    })
  } finally {
    try {
      await viewer.close()
      const closed = await until(states, (view: ImageState) => view.closeComplete)
      if (closed.phase.tag !== 'Closed' || closed.closeError !== null || (await states.next()).kind !== 'done') {
        throw new Error('Image stream did not close')
      }
    } finally {
      try { await states.cancel() } finally { releaseReference(viewer) }
    }
  }
  const report = await media.close()
  const budget = media.snapshot().budget
  if (report.firstError !== null || report.cleanupErrors.length !== 0 || report.omittedCleanupErrors !== 0 ||
    budget.resources !== 0 || budget.inFlight !== 0 || budget.compressedBytes !== 0n || budget.decodedBytes !== 0n) {
    throw new Error('Preview did not drain')
  }
  return budget.resources
}

async function withMedia(library: TroveLibrary, entry: LibraryEntry,
  visit: (media: TroveMediaSession) => Promise<number>): Promise<number> {
  const handle = await library.openEntry(entry)
  try {
    const media = handle.media()
    try { return await visit(media) } finally { releaseReference(media) }
  } finally {
    try { await handle.close() } finally { releaseReference(handle) }
  }
}

async function browse(root: string, create: boolean, facts: string[]): Promise<LibraryEntry> {
  const started = nowMs()
  const library = await trove_ffi.TroveLibrary.openExample(root, create)
  const states = library.states()
  try {
    const roots = await page(states, null)
    const rootsReadyMs = nowMs() - started
    const observer = library.states()
    try {
      const initial = await observer.next()
      if (roots.entries.length !== 2 || initial.kind !== 'item' || initial.value.revision !== roots.revision) {
        throw new Error('Unexpected first frame')
      }
    } finally {
      await observer.cancel()
    }
    if ((await observer.next()).kind !== 'done') throw new Error('Observer did not end')
    const pages = folder(roots, 'Pages')
    const pictures = folder(roots, 'Pictures')
    await library.showDirectory(pages)
    const first = await page(states, pages)
    if (first.entries.length !== 64 || !first.hasMore || !first.through.length) throw new Error('First page')
    await library.nextPage()
    const last = await page(states, pages, true)
    const ids = new Set<string>()
    for (const row of first.entries.concat(last.entries)) ids.add(row.itemId)
    if (last.entries.length !== 1 || ids.size !== 65) throw new Error('Continuation')
    facts.push(`roots=${roots.entries.length} rootsReadyMs=${rootsReadyMs} observerCancelled=true pages=${first.entries.length}+${last.entries.length}`)

    await library.showDirectory(pictures)
    const files = await page(states, pictures)
    const entry = files.entries[0]
    if (files.entries.length !== 1 || entry.displayName !== 'Palette.png' || entry.file?.mediaType !== 'image/png') {
      throw new Error('Pictures directory')
    }
    const resources = await withMedia(library, entry, async (sibling: TroveMediaSession): Promise<number> => {
      const count = await withMedia(library, entry, preview)
      // No extension or MIME hint. Only a successful byte probe can identify the image.
      const route = await sibling.selectReader({ name: 'sibling', mediaType: null, platformKind: null }, null)
      if (route.tag !== 'Image') throw new Error('Sibling became unreadable')
      return count
    })
    facts.push(`PNG=2x2 pixels=4 resources=${resources} sibling=true`)
    return entry
  } finally {
    try {
      const closing = nowMs()
      const report = await library.close()
      const closed = await until(states, (view: LibraryView) => view.closed)
      if (closed.error !== null || (await states.next()).kind !== 'done' || report.firstError !== null ||
        report.cleanupErrors.length !== 0 || !report.mediaDrained || !report.cacheClosed || report.hostClosed !== true ||
        !report.clientLocalDrained || !report.clientCleanupAcknowledged) throw new Error('Library did not drain')
      facts.push(`drained=true closeMs=${nowMs() - closing}`)
    } finally {
      try { await states.cancel() } finally { releaseReference(library) }
    }
  }
}

export async function runExample(directory: string): Promise<string[]> {
  const root = directory + '/library'
  const facts: string[] = []
  try {
    const first = await browse(root, true, facts)
    const reopened = await browse(root, false, facts)
    const hash = first.file?.hash
    if (first.entryId === null || first.entryId !== reopened.entryId || first.itemId !== reopened.itemId ||
      !hash || hash !== reopened.file?.hash) throw new Error('Persistent file identity changed')
    facts.push('reopened=true sameItem=true sameHash=true')
    return facts
  } finally {
    await session.close()
  }
}
