import Combine
import CryptoKit
import Foundation
import QuartzCore
import TroveFfiApple
import UIKit
import XCTest
@testable import Trove

// Private XCTest caller for the existing product model and renderers. No fake Ready.
private struct MediaMeasurementInput: Decodable {
    let identity: String
    let absolute_path: String
    let bytes: UInt64
    let sha256: String
    let manifest_path: String
    let manifest_sha256: String
}
private struct MediaMeasurementReceipt: Decodable { let path: String; let sha256: String }
private struct MediaMeasurementLibrary: Decodable {
    let location: String
    let root: String
    let workspaceId: String
    let pairingId: String?
    let parentItemId: String?
    let itemId: String
    let original: MediaMeasurementOriginal
}
private struct MediaMeasurementOriginal: Decodable { let hash: String; let size: String }
private struct MediaMeasurementStep: Codable {
    let id: String
    let kind: String
    let until: String
    let observeMs: Double
    let seekUs: String?
    let zoom: Double?
    let panX: Double?
    let panY: Double?
    let rank: UInt32?
    let indices: [UInt32]?
    let rate: Double?
    let seekPositionsUs: [String]?
    let ranks: [UInt32]?
    let mode: String?
    let direction: String?
}
private struct MediaMeasurementManifest: Decodable {
    let schema: Int
    let runId: String
    let platform: String
    let rustProfile: String
    let input: MediaMeasurementInput
    let closure: MediaMeasurementReceipt
    let library: MediaMeasurementLibrary?
    let steps: [MediaMeasurementStep]
    let outputPath: String
}

@MainActor
private final class MediaMeasurementProductSurfaceViewController: UIViewController {
    private let model: MediaStageTestDriver
    private var cancellables: Set<AnyCancellable> = []
    private let stack = UIStackView()
    private let imageSlot = UIView()
    private let comicSlot = UIView()
    private let videoControls: VideoControlsView

    private var mountedLibraryImage: LibraryImagePresentation?
    private var mountedImage: ImagePresentation?
    private var mountedComic: ComicPresentation?

    init(model: MediaStageTestDriver) {
        self.model = model
        self.videoControls = VideoControlsView(session: model)
        super.init(nibName: nil, bundle: nil)
    }

    required init?(coder: NSCoder) { fatalError("init(coder:) is unavailable") }

    override func viewDidLoad() {
        super.viewDidLoad()
        view.backgroundColor = .systemBackground
        stack.axis = .vertical
        stack.spacing = 8
        stack.translatesAutoresizingMaskIntoConstraints = false
        view.addSubview(stack)
        stack.addArrangedSubview(imageSlot)
        stack.addArrangedSubview(comicSlot)
        stack.addArrangedSubview(videoControls)
        NSLayoutConstraint.activate([
            stack.topAnchor.constraint(equalTo: view.safeAreaLayoutGuide.topAnchor),
            stack.leadingAnchor.constraint(equalTo: view.leadingAnchor),
            stack.trailingAnchor.constraint(equalTo: view.trailingAnchor),
            stack.bottomAnchor.constraint(lessThanOrEqualTo: view.bottomAnchor),
        ])
        model.objectWillChange
            .receive(on: RunLoop.main)
            .sink { [weak self] _ in
                Task { @MainActor [weak self] in self?.refresh() }
            }
            .store(in: &cancellables)
        refresh()
    }

    private func refresh() {
        if let image = model.libraryImage {
            if mountedLibraryImage !== image {
                imageSlot.subviews.forEach { $0.removeFromSuperview() }
                mountFill(LibraryImageReaderView(presentation: image), in: imageSlot)
                mountedLibraryImage = image
                mountedImage = nil
            }
            imageSlot.isHidden = false
        } else if let image = model.image {
            if mountedImage !== image {
                imageSlot.subviews.forEach { $0.removeFromSuperview() }
                mountFill(ImageReaderView(presentation: image), in: imageSlot)
                mountedImage = image
                mountedLibraryImage = nil
            }
            imageSlot.isHidden = false
        } else {
            imageSlot.subviews.forEach { $0.removeFromSuperview() }
            imageSlot.isHidden = true
            mountedLibraryImage = nil
            mountedImage = nil
        }

        if let comic = model.comic {
            if mountedComic !== comic {
                comicSlot.subviews.forEach { $0.removeFromSuperview() }
                mountFill(ComicReaderView(presentation: comic), in: comicSlot)
                mountedComic = comic
            }
            comicSlot.isHidden = false
        } else {
            comicSlot.subviews.forEach { $0.removeFromSuperview() }
            comicSlot.isHidden = true
            mountedComic = nil
        }
    }

    private func mountFill(_ child: UIView, in container: UIView) {
        child.translatesAutoresizingMaskIntoConstraints = false
        container.addSubview(child)
        NSLayoutConstraint.activate([
            child.topAnchor.constraint(equalTo: container.topAnchor),
            child.leadingAnchor.constraint(equalTo: container.leadingAnchor),
            child.trailingAnchor.constraint(equalTo: container.trailingAnchor),
            child.bottomAnchor.constraint(equalTo: container.bottomAnchor),
        ])
    }
}

@MainActor
final class MediaMeasurementCaller: XCTestCase {
    private var model: MediaStageTestDriver?
    private var window: UIWindow?
    private var report: [String: Any] = [:]
    private var records: [[String: Any]] = []
    private var output: URL?
    private var entry: LibraryEntry?
    private var closeSettled = false
    private var firstError: String?
    private var cleanupErrors: [String] = []
    private let missing = NSNull()
    private func now() -> Double { CACurrentMediaTime() * 1000 }
    private func require(_ value: Bool, _ message: String) throws {
        if !value { throw NSError(domain: "MediaMeasurementCaller", code: 1, userInfo: [NSLocalizedDescriptionKey: message]) }
    }
    private func hash(_ url: URL) throws -> (UInt64, String) {
        let file = try FileHandle(forReadingFrom: url)
        defer { try? file.close() }
        var hash = SHA256(); var count: UInt64 = 0
        while let block = try file.read(upToCount: 1_048_576), !block.isEmpty {
            count += UInt64(block.count); hash.update(data: block)
        }
        return (count, hash.finalize().map { String(format: "%02x", $0) }.joined())
    }
    private func verified(_ receipt: MediaMeasurementReceipt) throws {
        try require(try hash(URL(fileURLWithPath: receipt.path)).1 == receipt.sha256, "Receipt changed")
    }
    private func image(_ image: ImagePresentation) -> [String: Any] {
        let p = image.pipeline
        return ["phase": String(describing: image.state.phase), "generation": String(image.state.generation),
            "source_generation": String(image.state.sourceGeneration),
            "submitted_generation": image.state.submitted.map { String($0.generation) } as Any? ?? missing,
            "derivative_required": image.state.derivative != nil, "cpu_image_present": p.imageView.image?.cgImage != nil,
            "error": image.state.error.map { String(describing: $0) } as Any? ?? missing,
            "real_decodes": p.realDecodes, "submissions": p.drawSubmissions,
            "firstDecodeLatencyMs": p.firstDecodeLatencyMs.map { $0 as Any } ?? missing,
            "firstSubmissionLatencyMs": p.firstSubmissionLatencyMs.map { $0 as Any } ?? missing,
            "frame_index": image.state.submitted.map { $0.frameIndex as Any } ?? missing,
            "surface_attached": p.imageView.superview != nil, "surface_hidden": p.imageView.isHidden,
            "maximum_read_bytes": p.maximumRead, "budget": String(describing: p.budget())]
    }
    private func snapshot(_ model: MediaStageTestDriver) -> [String: Any] {
        var value: [String: Any] = ["transitioning": model.transitioning, "is_open": model.isOpen,
            "route": model.selectionKind.rawValue, "host_error": model.hostError as Any? ?? missing,
            "image": model.image.map { image($0) } as Any? ?? missing,
            "library_info": model.libraryInfo.map { String(describing: $0) } as Any? ?? missing,
            "remux_pending": model.remuxPending, "remux_output_received": model.remuxOutputReceived,
            "remux_streams": model.remuxStreams.map { String(describing: $0) },
            "remux_error": model.remuxError.map { String(describing: $0) } as Any? ?? missing,
            "remux_cleanup": model.remuxCleanupErrors.map { String(describing: $0) }]
        if let state = model.state {
            value["media"] = ["phase": String(describing: state.phase), "generation": String(state.generation),
                "position_us": state.observedPositionUs.map(String.init) as Any? ?? missing,
                "error": state.error.map { String(describing: $0) } as Any? ?? missing,
                "observed_rate": state.observedRate as Any? ?? missing,
                "observed_audio": state.observedAudioTrack as Any? ?? missing,
                "observed_subtitle": state.observedSubtitleTrack as Any? ?? missing,
                "capabilities": state.capabilities.map { String(describing: $0) } as Any? ?? missing,
                "decoded_frame_samples": String(state.presentedReports), "source": String(describing: state.source),
                "budget": String(describing: state.budget), "close_result": state.closeResult.map { String(describing: $0) } as Any? ?? missing]
        }
        if let comic = model.comic {
            let readerGeneration = comic.state.map { String($0.generation) } as Any? ?? missing
            let pages: [[String: Any]] = comic.pages.map { page in
                let info = page.page.info()
                let cost = page.page.cost()
                let generation = page.page.generation()
                return ["rank": page.id, "page_generation": String(generation),
                    "reader_generation": readerGeneration, "page_media_generation": String(page.media.snapshot().generation),
                    "page": ["archive_key": info.archiveKey, "entry": info.entry, "rank": page.id,
                        "encoded_bytes": String(info.encodedSize), "name": info.name],
                    "image": image(page.image),
                    "current_submission": generation == comic.state?.generation
                        && page.image.state.phase == .submitted
                        && page.image.state.submitted?.generation == page.image.state.generation
                        && page.image.state.derivative == nil,
                    "read_cost": ["access": String(describing: cost.access), "cache_hit": cost.cacheHit,
                        "source_bytes": String(cost.sourceBytes), "discarded_bytes": String(cost.discardedBytes),
                        "entries_visited": cost.entriesVisited]]
            }
            value["comic"] = ["state": comic.state.map { String(describing: $0) } as Any? ?? missing,
                "info": comic.info.map { String(describing: $0) } as Any? ?? missing,
                "reader_generation": readerGeneration,
                "archive": comic.info.map { info -> [String: Any] in
                    ["archive_key": info.archiveKey, "format": String(describing: info.format),
                        "access": String(describing: info.access), "backend": info.backend, "page_count": info.pageCount,
                        "decoder_scratch_bytes": info.decoderScratchBytes.map(String.init) as Any? ?? missing,
                        "index_source_bytes": missing, "entry_count": missing,
                        "index_source_bytes_reason": "not_exposed_by_current_apple_ffi",
                        "entry_count_reason": "not_exposed_by_current_apple_ffi"]
                } as Any? ?? missing,
                "pages": pages,
                "page_errors": comic.pageErrors.map { "\($0.key): \($0.value)" }]
        }
        if let selection = model.libraryImage {
            var images: [[String: Any]] = []
            for surface in [selection.preview, selection.detail].compactMap({ $0 }) {
                images.append(["info": String(describing: surface.info), "prepared": surface.prepared,
                    "renderer": image(surface.image)])
            }
            value["library_image"] = ["snapshot": String(describing: selection.selection.snapshot()), "outputs": images,
                "close_report": selection.closeReport.map { String(describing: $0) } as Any? ?? missing]
        }
        return value
    }
    private func rarCorrelation(_ manifest: MediaMeasurementManifest, _ step: MediaMeasurementStep, events: [[String: Any]], actionMs: Double, status: String) -> [String: Any]? {
        guard manifest.library == nil, manifest.input.identity == "comic-rar5-solid",
            manifest.input.bytes == 3360,
            manifest.input.sha256 == "86d2d9caa117704c4592e53b2b467462d01da480582790df9756abda5d74e468",
            manifest.input.manifest_sha256 == "bed9f022c952b12f6853297a80b83a985042fcf86b5699ee10a39d81d710d5d8",
            manifest.steps.count == 1, step.kind == "open", step.until == "comic", step.observeMs == 20_000,
            step.rank == 0, step.mode == "paged", step.direction == "leftToRight" else { return nil }
        var row: [String: Any] = ["run_id": manifest.runId, "action_id": step.id, "action_ms": actionMs,
            "action_status": status, "archive_key": missing, "entry": missing, "page_generation": missing,
            "archive": missing, "page": missing, "read_cost": missing,
            "read_exact_ms": missing, "decode_exact_ms": missing, "physical_screen_paint_ms": missing,
            "observation_meaning": "Poll bounds only; pipeline lifetime decode has no per-decode generation stamp; CPU image is not paint",
            "read_cost_meaning": "Immutable cost of this page open; repeated polls are not summed"]
        let stages = ["encoded_page", "decode", "current_submission"]
        for stage in stages {
            row["\(stage)_first_observed_ms"] = missing
            row["\(stage)_observed_interval_ms"] = missing
            row["\(stage)_observation"] = missing
        }
        var identity: (archive: String, entry: UInt32, generation: String)?
        // Only scalar JSON from the bounded event log is retained, never a page/media/image owner.
        for event in events {
            guard let at = event["at_ms"] as? Double, let previous = event["previous_poll_ms"] as? Double,
                let state = event["state"] as? [String: Any], let comic = state["comic"] as? [String: Any],
                let pages = comic["pages"] as? [[String: Any]],
                let page = pages.first(where: { $0["rank"] as? UInt32 == 0 }),
                let info = page["page"] as? [String: Any], let archive = info["archive_key"] as? String,
                let entry = info["entry"] as? UInt32, let generation = page["page_generation"] as? String,
                let cost = page["read_cost"] as? [String: Any], let image = page["image"] as? [String: Any] else { continue }
            if identity == nil {
                identity = (archive, entry, generation)
                row["archive_key"] = archive; row["entry"] = entry; row["page_generation"] = generation
                row["archive"] = comic["archive"] ?? missing; row["page"] = info; row["read_cost"] = cost
            }
            guard let identity, identity.archive == archive, identity.entry == entry, identity.generation == generation else { continue }
            let decoded = (image["real_decodes"] as? Int ?? 0) > 0 && image["firstDecodeLatencyMs"] is Double
            let submitted = page["current_submission"] as? Bool == true
            for (stage, observed) in [("encoded_page", true), ("decode", decoded), ("current_submission", submitted)] {
                guard observed, row["\(stage)_first_observed_ms"] is NSNull else { continue }
                row["\(stage)_first_observed_ms"] = at
                row["\(stage)_observed_interval_ms"] = [previous, at]
                row["\(stage)_observation"] = [
                    "reader_generation": page["reader_generation"] ?? missing,
                    "page_media_generation": page["page_media_generation"] ?? missing,
                    "image_source_generation": image["source_generation"] ?? missing,
                    "image_generation": image["generation"] ?? missing,
                    "submitted_generation": image["submitted_generation"] ?? missing,
                    "cpu_image_present": image["cpu_image_present"] ?? missing,
                    "derivative_required": image["derivative_required"] ?? missing,
                    "real_decodes": image["real_decodes"] ?? missing, "submissions": image["submissions"] ?? missing,
                    "firstDecodeLatencyMs": image["firstDecodeLatencyMs"] ?? missing,
                    "firstSubmissionLatencyMs": image["firstSubmissionLatencyMs"] ?? missing]
            }
        }
        return row
    }
    private func settled(_ step: MediaMeasurementStep, _ model: MediaStageTestDriver, generation: UInt64, samples: UInt64, imageGeneration: UInt64, libraryEpoch: UInt64, comicGeneration: UInt64) -> Bool {
        switch step.until {
        case "image":
            guard !model.transitioning, let image = model.image else { return false }
            if step.kind == "zoom" && image.state.generation <= imageGeneration { return false }
            return (image.state.phase == .submitted && image.state.submitted?.generation == image.state.generation) || image.state.derivative != nil
        case "comic", "comic_changed":
            guard !model.transitioning, let comic = model.comic, !comic.pages.isEmpty, let state = comic.state else { return false }
            if step.until == "comic_changed" && state.generation <= comicGeneration { return false }
            if let rank = step.rank, !state.visible.contains(rank) { return false }
            if let mode = step.mode, String(describing: state.mode) != mode { return false }
            if let direction = step.direction, String(describing: state.direction) != direction { return false }
            return Set(comic.pages.map(\.id)) == Set(state.visible)
                && comic.pages.allSatisfy {
                    $0.page.generation() == state.generation
                        && (($0.image.state.phase == .submitted && $0.image.state.submitted?.generation == $0.image.state.generation)
                            || $0.image.state.derivative != nil)
                }
        case "video_ready": return model.canControlVideo && !model.transitioning
        case "playing": return model.state?.phase == .playing && (model.state?.presentedReports ?? 0) > samples
        case "paused": return model.state?.phase == .paused
        case "rate":
            guard let rate = step.rate, let state = model.state, let observed = state.observedRate else { return false }
            return state.phase == .playing && state.desired.rate == rate && abs(observed - rate) < 0.001 && state.presentedReports > samples
        case "seek":
            guard let state = model.state, let actual = state.observedPositionUs, let text = step.seekUs, let target = UInt64(text) else { return false }
            let distance = actual >= target ? actual - target : target - actual
            return state.generation > generation && state.phase != .seeking && distance < 100_000
        case "view_changed": return (model.libraryImage?.selection.snapshot().viewEpoch ?? 0) > libraryEpoch
        case "preview": return !model.transitioning && model.libraryImage?.preview?.prepared == true
            && model.libraryImage?.preview?.image.pipeline.imageView.isHidden == false
        case "detail":
            guard let image = model.libraryImage else { return false }
            return image.detail?.prepared == true && image.detail?.image.pipeline.imageView.isHidden == false
                && image.detail?.info.detailEpoch == image.selection.snapshot().viewEpoch && !image.selection.snapshot().sourceValidationPending
        case "probe": return !model.transitioning && !model.remuxPending && !model.remuxStreams.isEmpty
        case "remux_output": return model.remuxOutputReceived
        case "closed": return !model.transitioning && !model.isOpen && model.library == nil
        default: return false
        }
    }
    private func invoke(_ step: MediaMeasurementStep, _ model: MediaStageTestDriver, _ manifest: MediaMeasurementManifest) throws {
        switch step.kind {
        case "open":
            if manifest.library != nil { model.chooseLibraryEntry(try XCTUnwrap(entry)) }
            else { model.choose(URL(fileURLWithPath: manifest.input.absolute_path)) }
        case "preview": try require(model.canRequestLibraryPreview, "Preview is not admitted"); model.requestLibraryPreview()
        case "detail": try XCTUnwrap(model.libraryImage).requestDetail()
        case "original":
            if model.remuxOutputReceived {
                try require(model.canOpenRemuxOriginal, "Remux Original is not admitted"); model.openRemuxOriginal()
            } else {
                try require(model.canOpenLibraryOriginal, "Image Original is not admitted"); model.openLibraryOriginal()
            }
        case "probe": model.probeLibraryVideo(try XCTUnwrap(entry))
        case "remux":
            let indices = try XCTUnwrap(step.indices)
            try require(!indices.isEmpty && indices.count <= 8 && indices == Array(Set(indices)).sorted(), "Explicit ascending unique stream indices required")
            for index in indices {
                try require(model.remuxStreams.contains { $0.index == index && $0.kind != .other }, "Selected index is absent from actual Probe")
                model.selectRemuxStream(index, selected: true)
            }
            try require(model.remuxSelection == indices, "Actual selected streams differ")
            try require(model.canSubmitLibraryRemux, "Actual Probe is not ready for Remux")
            model.submitLibraryRemux()
        case "play": model.videoCommand(.play)
        case "pause": model.videoCommand(.pause)
        case "seek": model.videoCommand(.seek(positionUs: try XCTUnwrap(UInt64(try XCTUnwrap(step.seekUs)))))
        case "seek_burst":
            let positions = try XCTUnwrap(step.seekPositionsUs)
            try require((2...16).contains(positions.count) && positions.last == step.seekUs, "Finite seek burst must end at its observed target")
            for position in positions { model.videoCommand(.seek(positionUs: try XCTUnwrap(UInt64(position)))) }
        case "rate":
            let rate = try XCTUnwrap(step.rate)
            try require([1.0, 2.0, 4.0].contains(rate), "Only existing product rate presets are measured")
            model.videoCommand(.setRate(rate: rate))
        case "zoom":
            let zoom = try XCTUnwrap(step.zoom)
            if let image = model.libraryImage { image.zoom(zoom) }
            else { try XCTUnwrap(model.image).zoom(zoom) }
        case "pan":
            try XCTUnwrap(model.libraryImage).pan(CGSize(width: try XCTUnwrap(step.panX), height: try XCTUnwrap(step.panY)))
        case "comic_page": try XCTUnwrap(model.comic).goTo(try XCTUnwrap(step.rank))
        case "comic_burst":
            let ranks = try XCTUnwrap(step.ranks)
            let comic = try XCTUnwrap(model.comic)
            let count = try XCTUnwrap(comic.state).pageCount
            try require((2...16).contains(ranks.count) && ranks.last == step.rank && ranks.allSatisfy { $0 < count }, "Finite page burst must end at an actual page")
            for rank in ranks { comic.goTo(rank) }
        case "comic_layout":
            let mode: ComicMode
            switch step.mode {
            case "paged": mode = .paged
            case "doublePage": mode = .doublePage
            case "verticalStrip": mode = .verticalStrip
            default: throw NSError(domain: "MediaMeasurementCaller", code: 3)
            }
            let direction: ComicDirection
            switch step.direction {
            case "leftToRight": direction = .leftToRight
            case "rightToLeft": direction = .rightToLeft
            default: throw NSError(domain: "MediaMeasurementCaller", code: 4)
            }
            try XCTUnwrap(model.comic).layout(mode, direction: direction)
        case "observe": break // Continue observing a prior owned action; not another user action.
        case "close": model.closeLibrary()
        default: throw NSError(domain: "MediaMeasurementCaller", code: 2)
        }
    }
    private func wait(_ milliseconds: Double, _ condition: @MainActor () -> Bool) async throws {
        let deadline = now() + milliseconds
        while !condition() {
            try require(now() <= deadline, "Observation window ended; completion is not inferred")
            try await Task.sleep(for: .milliseconds(50))
        }
    }
    private func actualFailure(_ model: MediaStageTestDriver) -> String? {
        if let error = model.remuxError { return String(describing: error) }
        if let error = model.hostError { return error }
        if let error = model.state?.error { return String(describing: error) }
        if let error = model.image?.state.error { return String(describing: error) }
        if let error = model.comic?.pageErrors.sorted(by: { $0.key < $1.key }).first { return "\(error.key): \(error.value)" }
        return nil
    }
    private func save() throws {
        report["actions"] = records
        report["first_error"] = firstError as Any? ?? missing
        report["cleanup_errors"] = cleanupErrors
        let data = try JSONSerialization.data(withJSONObject: report, options: [.prettyPrinted, .sortedKeys])
        try data.write(to: XCTUnwrap(output), options: .atomic)
    }
    func testSelectedMeasurement() async throws {
        executionTimeAllowance = 600
        let path = try XCTUnwrap(ProcessInfo.processInfo.environment["TROVE_M14_MEASUREMENT_MANIFEST"])
        let data = try Data(contentsOf: URL(fileURLWithPath: path))
        let manifest = try JSONDecoder().decode(MediaMeasurementManifest.self, from: data)
        try require(manifest.schema == 1 && ["catalyst", "simulator"].contains(manifest.platform) && manifest.rustProfile == "release", "Freeze actual platform and Rust release provenance first")
        try require((1...16).contains(manifest.steps.count) && Set(manifest.steps.map(\.id)).count == manifest.steps.count, "Bounded unique action IDs required")
        for step in manifest.steps { try require(step.observeMs.isFinite && step.observeMs > 0 && step.observeMs <= 260_000, "Explicit bounded observation window required") }
        try require(manifest.steps.reduce(0) { $0 + $1.observeMs } + 300_000 <= 600_000,
            "Select a smaller measurement unit; preserve setup and owned-close room in the existing enclosing watchdog")
        try verified(manifest.closure)
        try verified(MediaMeasurementReceipt(path: manifest.input.manifest_path, sha256: manifest.input.manifest_sha256))
        let inputDocument = try XCTUnwrap(JSONSerialization.jsonObject(with: Data(contentsOf: URL(fileURLWithPath: manifest.input.manifest_path))) as? [String: Any])
        let inputRows = try XCTUnwrap(inputDocument["samples"] as? [[String: Any]])
        let inputRow = try XCTUnwrap(inputRows.first { $0["identity"] as? String == manifest.input.identity })
        try require(inputRow["sha256"] as? String == manifest.input.sha256 && (inputRow["bytes"] as? NSNumber)?.uint64Value == manifest.input.bytes, "Input is not the frozen manifest row")
        let output = URL(fileURLWithPath: manifest.outputPath)
        try require(!FileManager.default.fileExists(atPath: output.path), "Output must be a new report")
        self.output = output
        let object = try XCTUnwrap(JSONSerialization.jsonObject(with: data) as? [String: Any])
        report = ["schema": 1, "platform": manifest.platform, "run_id": manifest.runId,
            "manifest_sha256": SHA256.hash(data: data).map { String(format: "%02x", $0) }.joined(),
            "input": try XCTUnwrap(object["input"]), "cache": try XCTUnwrap(object["cache"]), "closure": try XCTUnwrap(object["closure"]),
            "rust_profile": "release_coordinator_receipt_required", "physical_screen_paint": "unknown",
            "clock": "app_CACurrentMediaTime", "result": "incomplete",
            "scope": "Private XCTest / MediaStageTestDriver and controls; not ordinary Release UI or physical-device performance"]
        try save()
        do {
            let hashStart = now()
            if manifest.library == nil {
                let result = try hash(URL(fileURLWithPath: manifest.input.absolute_path))
                try require(result.0 == manifest.input.bytes && result.1 == manifest.input.sha256, "Actual input changed")
            }
            report["preparation"] = ["input_check_ms": now() - hashStart, "excluded_from_actions": true,
                "os_cache": "unknown; prehash/import/prior validation may warm caches"]
            let model = MediaStageTestDriver(); self.model = model
            report["actual_consumer"] = ["pid": ProcessInfo.processInfo.processIdentifier,
                "new_model": true, "new_app_process": "not inferred; coordinator invocation required"]
            let scene = try XCTUnwrap(UIApplication.shared.connectedScenes.compactMap { $0 as? UIWindowScene }.first)
            let window = UIWindow(windowScene: scene)
            window.rootViewController = MediaMeasurementProductSurfaceViewController(model: model)
            window.makeKeyAndVisible(); self.window = window
            report["viewport"] = ["width": window.bounds.width, "height": window.bounds.height, "scale": window.screen.scale]
            if let configuration = manifest.library {
                let location: LibraryLocation
                switch configuration.location {
                case "local": location = .local
                case "pair": location = .pair(pairingId: try XCTUnwrap(configuration.pairingId))
                default: throw NSError(domain: "MediaMeasurementCallerLocation", code: 1)
                }
                model.openLibrary(LibraryConfiguration(root: URL(fileURLWithPath: configuration.root, isDirectory: true), workspaceID: configuration.workspaceId, location: location))
                try await wait(20_000) { !model.transitioning && model.library != nil }
                let library = try XCTUnwrap(model.library)
                library.showDirectory(configuration.parentItemId)
                try await wait(20_000) { !library.state.loading && library.state.parentItemId == configuration.parentItemId }
                let entry = try XCTUnwrap(library.state.entries.first { $0.itemId == configuration.itemId })
                let file = try XCTUnwrap(entry.file)
                try require(file.hash == configuration.original.hash && String(file.size) == configuration.original.size, "Actual ItemFile differs from provisioning receipt")
                self.entry = entry
            }
            for step in manifest.steps {
                let before = snapshot(model)
                let generation = model.state?.generation ?? 0
                let samples = UInt64(model.state?.presentedReports ?? 0)
                let imageGeneration = model.image?.state.generation ?? 0
                let libraryEpoch = model.libraryImage?.selection.snapshot().viewEpoch ?? 0
                let comicGeneration = model.comic?.state?.generation ?? 0
                let already = settled(step, model, generation: generation, samples: samples, imageGeneration: imageGeneration, libraryEpoch: libraryEpoch, comicGeneration: comicGeneration)
                let started = now()
                do { try invoke(step, model, manifest) }
                catch {
                    firstError = firstError ?? String(describing: error)
                    records.append(["id": step.id, "operation": step.kind, "endpoint": step.until,
                        "status": "caller_action_failed", "action_ms": started, "after": snapshot(model)])
                    try save(); break
                }
                var previous = started
                var events: [[String: Any]] = []
                var lastSignature = ""
                var status = "observation_timeout"
                while now() - started <= step.observeMs {
                    let current = snapshot(model)
                    let observedAt = now()
                    let signature = String(decoding: try JSONSerialization.data(withJSONObject: current, options: .sortedKeys), as: UTF8.self)
                    if signature != lastSignature {
                        if events.count == 512 { status = "event_capacity_exceeded"; break }
                        events.append(["kind": "state_observed", "previous_poll_ms": previous, "at_ms": observedAt, "state": current]); lastSignature = signature
                    }
                    if model.state?.phase == .unsupported || model.image?.state.phase == .unsupported { status = "unsupported"; break }
                    if model.state?.phase == .failed || model.image?.state.phase == .failed
                        || model.hostError != nil || model.remuxError != nil || model.comic?.pageErrors.isEmpty == false { status = "failed"; break }
                    if settled(step, model, generation: generation, samples: samples, imageGeneration: imageGeneration, libraryEpoch: libraryEpoch, comicGeneration: comicGeneration) {
                        let derivativeRequired = step.until == "image" && model.image?.state.derivative != nil
                            || ["comic", "comic_changed"].contains(step.until) && model.comic?.pages.contains { $0.image.state.derivative != nil } == true
                        status = derivativeRequired ? "derivative_required"
                            : already && step.kind != "open" && step.kind != "original" ? "already_satisfied_no_new_endpoint" : "observed"
                        break
                    }
                    previous = now()
                    try await Task.sleep(for: .milliseconds(50))
                }
                let ended = now()
                records.append(["id": step.id, "operation": step.kind, "endpoint": step.until, "status": status,
                    "definition": try JSONSerialization.jsonObject(with: JSONEncoder().encode(step)),
                    "action_ms": started, "action_kind": step.kind == "observe" ? "observation_continuation" : "same_MainActor_before_existing_model_method",
                    "observation_ended_ms": ended, "first_observed_endpoint_ms": status == "observed" ? ended as Any : missing,
                    "observed_interval_ms": status == "observed" ? [previous, ended] as Any : missing,
                    "action_to_observed_ms": status == "observed" ? (ended - started) as Any : missing,
                    "before": before, "after": snapshot(model), "events": events,
                    "preparation_exact_ms": missing, "decode_exact_ms": missing, "physical_screen_paint_ms": missing,
                    "pipeline_latency_meaning": "Pipeline-construction-relative endpoints, not pure decode; Apple video reports decoded availability samples"])
                if let correlation = rarCorrelation(manifest, step, events: events, actionMs: started, status: status) {
                    records[records.count - 1]["rar_page_correlation"] = correlation
                }
                // CPU readbacks and instantaneous App RSS are outside the action interval.
                var readbacks: [[String: Any]] = []
                var images: [(String, ImagePresentation)] = []
                if let image = model.image { images.append(("original", image)) }
                if let image = model.libraryImage?.preview?.image { images.append(("preview", image)) }
                if let image = model.libraryImage?.detail?.image { images.append(("detail", image)) }
                for page in model.comic?.pages ?? [] { images.append(("page_\(page.id)", page.image)) }
                for (name, image) in images.prefix(5) {
                    do {
                        let evidence = try JSONSerialization.jsonObject(with: AppleImageEvidence.capture(image.pipeline))
                        readbacks.append(["surface": name, "evidence": evidence])
                    } catch { readbacks.append(["surface": name, "error": String(describing: error)]) }
                }
                records[records.count - 1]["readbacks_outside_action"] = readbacks
                try save()
                if !["observed", "already_satisfied_no_new_endpoint", "derivative_required"].contains(status) {
                    firstError = firstError ?? actualFailure(model) ?? "\(step.id): \(status)"; break
                }
            }
        } catch { firstError = firstError ?? model.flatMap { actualFailure($0) } ?? String(describing: error) }
        await closeOwned()
        report["result"] = firstError == nil && cleanupErrors.isEmpty && closeSettled ? "observed_not_acceptance" : "recorded_failure"
        try save()
        let attachment = XCTAttachment(data: try Data(contentsOf: output), uniformTypeIdentifier: "public.json")
        attachment.name = "M14-measurement.json"; attachment.lifetime = .keepAlways; add(attachment)
        if let firstError { XCTFail(firstError) }
        if !cleanupErrors.isEmpty { XCTFail(cleanupErrors.joined(separator: "; ")) }
    }
    private func closeOwned() async {
        guard !closeSettled else { return }
        guard let model else { closeSettled = true; return }
        let needsLibrary = model.library != nil
        let needsImage = model.libraryImage != nil
        let started = now()
        model.closeLibrary()
        do {
            try await wait(260_000) { !model.transitioning && !model.isOpen && model.library == nil }
            closeSettled = true
        } catch { cleanupErrors.append("Owned close remains unresolved; no completion ACK inferred") }
        if let state = model.state {
            closeSettled = closeSettled && state.phase == .closed && state.closeResult != nil
                && state.budget.resources == 0 && state.budget.inFlight == 0
                && state.budget.compressedBytes == 0 && state.budget.decodedBytes == 0
        }
        if let report = model.libraryCloseReport {
            closeSettled = closeSettled && report.mediaDrained && report.cacheClosed
                && report.clientLocalDrained && report.hostClosed != false
            if let error = report.firstError { firstError = firstError ?? String(describing: error) }
            cleanupErrors += report.cleanupErrors.map { String(describing: $0) }
        }
        if let report = model.libraryImageCloseReport {
            closeSettled = closeSettled && report.operationSettled && report.mediaDrained
            if let error = report.firstError { firstError = firstError ?? String(describing: error) }
            cleanupErrors += report.cleanupErrors.map { String(describing: $0) }
        }
        if let error = model.hostError { firstError = firstError ?? error }
        if let mediaClose = model.state?.closeResult {
            if let error = mediaClose.firstError { cleanupErrors.append(String(describing: error)) }
            cleanupErrors += mediaClose.cleanupErrors.map { String(describing: $0) }
            if mediaClose.omittedCleanupErrors != 0 {
                cleanupErrors.append("Media close omitted cleanup errors: \(mediaClose.omittedCleanupErrors) (saturating count; incomplete error list)")
            }
        }
        if needsLibrary && model.libraryCloseReport == nil { closeSettled = false }
        if needsImage && model.libraryImageCloseReport == nil { closeSettled = false }
        if !closeSettled { cleanupErrors.append("Typed drain evidence incomplete; no process-death or disconnect substitution") }
        cleanupErrors += model.libraryImagePlatformErrors.map { String(describing: $0) }
        cleanupErrors += model.remuxCleanupErrors.map { String(describing: $0) }
        if let error = model.libraryImageCloseError { cleanupErrors.append(String(describing: error)) }
        report["owned_close"] = ["drain_confirmed": closeSettled, "elapsed_ms": now() - started,
            "client_cleanup_acknowledged": model.libraryCloseReport.map { $0.clientCleanupAcknowledged } as Any? ?? missing,
            "after": snapshot(model), "library_report": model.libraryCloseReport.map { String(describing: $0) } as Any? ?? missing,
            "image_report": model.libraryImageCloseReport.map { String(describing: $0) } as Any? ?? missing,
            "image_cleanup": model.libraryImagePlatformErrors.map { String(describing: $0) },
            "image_close_error": model.libraryImageCloseError.map { String(describing: $0) } as Any? ?? missing,
            "external_host_exit": "coordinator receipt required"]
        if closeSettled { window?.isHidden = true; window?.rootViewController = nil; window = nil }
    }
    override func tearDown() async throws {
        // Keep a failed/unknown drain visible; never replace it with process death.
        if !closeSettled && output != nil { try save() }
    }
}
