import CoreGraphics
import Foundation
import ImageIO
import SQLite3
import Security

private enum LibraryCheck: Error {
    case stream, directory, page, file, probe, frame, pixels, sibling, drain, reopen
}

private func nowMs() -> UInt64 { DispatchTime.now().uptimeNanoseconds / 1_000_000 }

// The generated cleanup methods wait for Rust even if the observing task was cancelled.
private func withClose<T, Report>(
    _ close: () async throws -> Report, _ body: () async throws -> T
) async throws -> (T, Report) {
    let result: Result<T, Error>
    do { result = .success(try await body()) }
    catch { result = .failure(error) }
    let report = try await close()
    return (try result.get(), report)
}

private func until<View: Sendable>(
    _ states: inout UniFfiStream<View>.Iterator, _ matches: (View) throws -> Bool
) async throws -> View {
    while let view = try await states.next() {
        if try matches(view) { return view }
    }
    throw LibraryCheck.stream
}

private func page(
    _ states: inout UniFfiStream<LibraryView>.Iterator, _ parent: String?, last: Bool = false
) async throws -> LibraryView {
    try await until(&states) { view in
        guard view.error == nil, !view.closing else { throw LibraryCheck.directory }
        return view.parentItemId == parent && !view.loading && !view.thumbnails.validationPending
            && (!last || !view.hasMore)
    }
}

private func draw(_ image: TroveImageSession, bitmap: CGImage) throws -> ImageReceipt {
    guard bitmap.width == 2, bitmap.height == 2, let color = CGColorSpace(name: CGColorSpace.sRGB)
    else { throw LibraryCheck.frame }
    try image.configure(metadata: ImageMetadata(width: 2, height: 2, frameCount: 1, loopCount: 1))
    _ = try image.setView(view: ImageViewport(width: 2, height: 2, zoom: 1, centerX: 0.5, centerY: 0.5))
    guard let work = try image.nextFrame() else { throw LibraryCheck.frame }
    let plan = try work.request()
    guard plan.outputWidth == 2, plan.outputHeight == 2 else { throw LibraryCheck.frame }

    // Destroy the pixel storage before returning its accounting handle to Rust.
    return try withExtendedLifetime(work) {
        var rgba = [UInt8](repeating: 0, count: 16)
        let receipt = try rgba.withUnsafeMutableBytes { bytes in
            let format = CGImageAlphaInfo.premultipliedLast.rawValue | CGBitmapInfo.byteOrder32Big.rawValue
            guard let canvas = CGContext(data: bytes.baseAddress, width: 2, height: 2,
                bitsPerComponent: 8, bytesPerRow: 8, space: color, bitmapInfo: format)
            else { throw LibraryCheck.frame }
            try work.decoded(width: plan.outputWidth, height: plan.outputHeight,
                             durationUs: nil, retainedBytes: UInt64(bytes.count))
            try work.ensureCurrent()
            canvas.draw(bitmap, in: CGRect(x: 0, y: 0, width: 2, height: 2))
            return try work.submitted(nowUs: DispatchTime.now().uptimeNanoseconds / 1_000)
        }
        guard rgba == [255, 0, 0, 255, 0, 255, 0, 255, 0, 0, 255, 255, 255, 255, 0, 255]
        else { throw LibraryCheck.pixels }
        return receipt
    }
}

private func decode(_ image: TroveImageSession, _ media: TroveMediaSession) async throws -> ImageReceipt {
    let probe = try await image.probe()
    guard let header = probe.header, header.format == .png, header.storedWidth == 2, header.storedHeight == 2,
          let length = UInt32(exactly: probe.source.size), let input = try image.reserveInput()
    else { throw LibraryCheck.probe }
    let read = try media.readAt(generation: probe.sourceGeneration, offset: 0, length: length, priority: .visible)
    let buffer = try await read.wait()
    return try withExtendedLifetime(input) {
        let data = try buffer.copyBytes()
        guard data.count == Int(length) else { throw LibraryCheck.file }
        try input.finish()
        let surface = try image.reserveProbeSurface()
        return try withExtendedLifetime(surface) {
            try autoreleasepool {
                let options = [kCGImageSourceShouldCacheImmediately: true] as CFDictionary
                guard let source = CGImageSourceCreateWithData(data as CFData, nil),
                      let bitmap = CGImageSourceCreateImageAtIndex(source, 0, options)
                else { throw LibraryCheck.probe }
                try surface.finish()
                return try draw(image, bitmap: bitmap)
            }
        }
    }
}

private func preview(_ media: TroveMediaSession) async throws -> UInt32 {
    let image = try TroveImageSession.open(media: media)
    try await image.states().use { stream in
        var states = stream.makeAsyncIterator()
        _ = try await withClose(image.close) {
            guard try await states.next()?.phase == .probing else { throw LibraryCheck.probe }
            let receipt = try await decode(image, media)
            let submitted = try await until(&states) { view in
                guard view.error == nil else { throw LibraryCheck.frame }
                return view.phase == .submitted
            }
            guard submitted.submitted == receipt else { throw LibraryCheck.frame }
        }
        let closed = try await until(&states) { $0.closeComplete }
        guard closed.phase == .closed, closed.closeError == nil, try await states.next() == nil
        else { throw LibraryCheck.drain }
    }
    let report = try await media.close()
    let budget = media.snapshot().budget
    guard report.firstError == nil, report.cleanupErrors.isEmpty, report.omittedCleanupErrors == 0,
          budget.resources == 0, budget.inFlight == 0, budget.compressedBytes == 0, budget.decodedBytes == 0
    else { throw LibraryCheck.drain }
    return budget.resources
}

private func withMedia<T>(
    _ library: TroveLibrary, _ entry: LibraryEntry, _ visit: (TroveMediaSession) async throws -> T
) async throws -> T {
    let handle = try await library.openEntry(entry: entry)
    let (value, _) = try await withClose(handle.close) { try await visit(handle.media()) }
    return value
}

private func browse(_ root: String, create: Bool, facts: inout [String]) async throws -> LibraryEntry {
    let started = nowMs()
    let library = try await TroveLibrary.openExample(root: root, create: create)
    return try await library.states().use { stream in
        var states = stream.makeAsyncIterator()
        let ((entry, closing), report) = try await withClose(library.close) {
            let roots = try await page(&states, nil)
            let rootsReadyMs = nowMs() - started
            guard roots.entries.count == 2 else { throw LibraryCheck.directory }
            try await library.states().use { observer in
                var extra = observer.makeAsyncIterator()
                let current = try await extra.next()
                observer.cancel()
                guard current?.revision == roots.revision, try await extra.next() == nil
                else { throw LibraryCheck.stream }
            }
            func folder(_ name: String) throws -> String {
                guard let row = roots.entries.first(where: { $0.kind == .folder && $0.displayName == name })
                else { throw LibraryCheck.directory }
                return row.itemId
            }
            let pages = try folder("Pages")
            try await library.showDirectory(parentItemId: pages)
            let first = try await page(&states, pages)
            guard first.entries.count == 64, first.hasMore, !first.through.isEmpty else { throw LibraryCheck.page }
            try await library.nextPage()
            let last = try await page(&states, pages, last: true)
            guard last.entries.count == 1, Set((first.entries + last.entries).map(\.itemId)).count == 65
            else { throw LibraryCheck.page }
            facts.append("roots=\(roots.entries.count) rootsReadyMs=\(rootsReadyMs) observerCancelled=true pages=\(first.entries.count)+\(last.entries.count)")

            let pictures = try folder("Pictures")
            try await library.showDirectory(parentItemId: pictures)
            let files = try await page(&states, pictures)
            guard files.entries.count == 1, let entry = files.entries.first,
                  entry.displayName == "Palette.png", entry.file?.mediaType == "image/png"
            else { throw LibraryCheck.file }
            let resources = try await withMedia(library, entry) { sibling in
                let count = try await withMedia(library, entry, preview)
                // No extension or MIME hint. Only a successful byte probe can identify the image.
                let hint = MediaFileHint(name: "sibling", mediaType: nil, platformKind: nil)
                guard try await sibling.selectReader(hint: hint, explicitVideo: nil) == .image
                else { throw LibraryCheck.sibling }
                return count
            }
            facts.append("PNG=2x2 pixels=4 resources=\(resources) sibling=true")
            return (entry, nowMs())
        }
        let closed = try await until(&states) { $0.closed }
        guard closed.error == nil, try await states.next() == nil, report.firstError == nil,
              report.cleanupErrors.isEmpty, report.mediaDrained, report.clientLocalDrained,
              report.clientCleanupAcknowledged, report.cacheClosed, report.hostClosed == true
        else { throw LibraryCheck.drain }
        facts.append("drained=true closeMs=\(nowMs() - closing)")
        return entry
    }
}

func runExample(in directory: URL) async throws -> [String] {
    let root = directory.appending(path: "library").path(percentEncoded: false)
    var facts = [String]()
    let first = try await browse(root, create: true, facts: &facts)
    let reopened = try await browse(root, create: false, facts: &facts)
    guard first.entryId != nil, first.entryId == reopened.entryId, first.itemId == reopened.itemId,
          let hash = first.file?.hash, !hash.isEmpty, hash == reopened.file?.hash
    else { throw LibraryCheck.reopen }
    return facts + ["reopened=true sameItem=true sameHash=true"]
}
