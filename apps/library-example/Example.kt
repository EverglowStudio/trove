package uniffi.example

import android.graphics.Bitmap
import android.graphics.BitmapFactory
import android.graphics.Canvas
import android.graphics.Color
import android.os.SystemClock
import java.io.File
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.channels.ReceiveChannel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.produceIn
import kotlinx.coroutines.withContext
import uniffi.trove_ffi.*
import uniffi.trove_ffi.use as withReference

private suspend fun <T> ReceiveChannel<T>.until(matches: (T) -> Boolean): T {
    for (view in this) if (matches(view)) return view
    error("Unexpected end of state stream")
}

private suspend fun ReceiveChannel<*>.expectEnd() {
    val end = receiveCatching()
    check(end.isClosed && end.exceptionOrNull() == null)
}

private suspend fun ReceiveChannel<LibraryView>.page(parent: String?, last: Boolean = false) =
    until {
        check(it.error == null && !it.closing)
        it.parentItemId == parent && !it.loading && !it.thumbnails.validationPending && (!last || !it.hasMore)
    }

private fun draw(image: TroveImageSession, source: Bitmap): ImageReceipt {
    val width = source.width.toUInt()
    val height = source.height.toUInt()
    image.configure(ImageMetadata(width, height, 1u, 1u))
    image.setView(ImageViewport(2u, 2u, 1.0, 0.5, 0.5))
    return checkNotNull(image.nextFrame()).withReference { work ->
        val plan = work.request()
        check(plan.outputWidth == width && plan.outputHeight == height)
        val output = Bitmap.createBitmap(source.width, source.height, Bitmap.Config.ARGB_8888)
        try {
            work.decoded(width, height, null, output.allocationByteCount.toULong())
            val canvas = Canvas(output)
            work.ensureCurrent()
            canvas.drawBitmap(source, 0f, 0f, null)
            val receipt = work.submitted(SystemClock.elapsedRealtimeNanos().toULong() / 1000uL)
            val pixels = IntArray(4)
            output.getPixels(pixels, 0, 2, 0, 0, 2, 2)
            check(pixels.contentEquals(intArrayOf(Color.RED, Color.GREEN, Color.BLUE, Color.YELLOW)))
            receipt
        } finally {
            output.recycle()
        }
    }
}

private suspend fun decode(image: TroveImageSession, media: TroveMediaSession): ImageReceipt {
    val probe = image.probe()
    val header = checkNotNull(probe.header)
    check(header.format == ImageFormat.PNG && header.storedWidth == 2u && header.storedHeight == 2u)
    return checkNotNull(image.reserveInput()).withReference { input ->
        val bytes = media.readAt(probe.sourceGeneration, 0uL, probe.source.size.toUInt(), WorkPriority.VISIBLE)
            .withReference { read -> read.wait().withReference { it.copyBytes() } }
        check(bytes.size.toULong() == probe.source.size)
        input.finish()
        image.reserveProbeSurface().withReference { surface ->
            val bitmap = checkNotNull(BitmapFactory.decodeByteArray(bytes, 0, bytes.size))
            try {
                surface.finish()
                draw(image, bitmap)
            } finally {
                bitmap.recycle()
            }
        }
    }
}

private suspend fun preview(media: TroveMediaSession) = coroutineScope {
    TroveImageSession.open(media).withReference { image ->
        val states = image.states().produceIn(this)
        try {
            check(states.receive().phase == ImagePhase.PROBING)
            val frame = decode(image, media)
            states.until {
                check(it.error == null)
                it.phase == ImagePhase.SUBMITTED && it.submitted == frame
            }
        } finally {
            withContext(NonCancellable) { image.close() }
            val closed = states.until { it.closeComplete }
            check(closed.phase == ImagePhase.CLOSED && closed.closeError == null)
            states.expectEnd()
        }
    }
    val report = media.close()
    check(report.firstError == null && report.cleanupErrors.isEmpty() && report.omittedCleanupErrors == 0u)
    val budget = media.snapshot().budget
    check(budget.resources == 0u && budget.inFlight == 0u && budget.compressedBytes == 0uL && budget.decodedBytes == 0uL)
    budget.resources
}

private suspend fun <T> TroveLibrary.withMedia(entry: LibraryEntry, visit: suspend (TroveMediaSession) -> T) =
    openEntry(entry).withReference { handle ->
        try {
            handle.media().withReference { visit(it) }
        } finally {
            withContext(NonCancellable) { handle.close() }
        }
    }

private suspend fun browse(root: String, create: Boolean, facts: MutableList<String>): LibraryEntry = coroutineScope {
    val started = SystemClock.elapsedRealtime()
    TroveLibrary.openExample(root, create).withReference { library ->
        val states = library.states().produceIn(this)
        try {
            val roots = states.page(null)
            val rootsReadyMs = SystemClock.elapsedRealtime() - started
            val current = library.states().use { it.first() }
            check(roots.entries.size == 2 && current.revision == roots.revision)
            fun folder(name: String) = roots.entries.single {
                it.kind == LibraryItemKind.FOLDER && it.displayName == name
            }.itemId
            val pages = folder("Pages")
            val pictures = folder("Pictures")
            library.showDirectory(pages)
            val first = states.page(pages)
            check(first.entries.size == 64 && first.hasMore && first.through.isNotEmpty())
            library.nextPage()
            val last = states.page(pages, last = true)
            check(last.entries.size == 1 && (first.entries + last.entries).map { it.itemId }.toSet().size == 65)
            facts += "roots=${roots.entries.size} rootsReadyMs=$rootsReadyMs observerCancelled=true pages=${first.entries.size}+${last.entries.size}"

            library.showDirectory(pictures)
            val entry = states.page(pictures).entries.single()
            check(entry.displayName == "Palette.png" && entry.file?.mediaType == "image/png")
            library.withMedia(entry) { sibling ->
                val resources = library.withMedia(entry, ::preview)
                // No extension or MIME hint. Only a successful byte probe can identify the image.
                check(sibling.selectReader(MediaFileHint("sibling", null, null), null) == MediaSelectionKind.Image)
                facts += "PNG=2x2 pixels=4 resources=$resources sibling=true"
            }
            entry
        } finally {
            val closing = SystemClock.elapsedRealtime()
            val report = withContext(NonCancellable) { library.close() }
            check(states.until { it.closed }.error == null)
            states.expectEnd()
            check(report.firstError == null && report.cleanupErrors.isEmpty() && report.mediaDrained &&
                report.clientLocalDrained && report.clientCleanupAcknowledged && report.cacheClosed && report.hostClosed == true)
            facts += "drained=true closeMs=${SystemClock.elapsedRealtime() - closing}"
        }
    }
}

suspend fun runExample(directory: File): List<String> {
    val root = File(directory, "library").absolutePath
    val facts = mutableListOf<String>()
    val first = browse(root, true, facts)
    val reopened = browse(root, false, facts)
    check(first.entryId != null && first.entryId == reopened.entryId && first.itemId == reopened.itemId)
    val hash = checkNotNull(first.file).hash
    check(hash.isNotEmpty() && hash == reopened.file?.hash)
    return facts + "reopened=true sameItem=true sameHash=true"
}
