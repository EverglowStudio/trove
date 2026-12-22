#if targetEnvironment(macCatalyst)
import Darwin
import TroveFfiApple
import UIKit
import XCTest
@testable import Trove

/// Run job_display_fixture --serve, then launch this method alone with its printed
/// TROVE_JOB_DISPLAY_ROOT (R) in a fresh Catalyst test profile. Before app launch set
/// -trove-workspace job-display -trove-library-root R/client -trove-store-dir R/store
/// -trove-cache-root R/cache -trove-management-sock R/management.sock
/// -trove-management-token "" -trove-platform-sock "" -trove-remote-sync-node ""
/// Use actual empty arguments to bypass saved credentials and external targets.
/// For the separate cancellation probe, pass --cancel-after-samples to Rust
/// and TROVE_JOB_DISPLAY_EXPECT_CANCEL=1 to XCTest. Never count it as full ingestion.
@MainActor
final class JobDisplayPerformanceContracts: XCTestCase {
    private enum Failure: Error { case isolation, transport, deadline(String), invalidSample }

    private struct Event: Decodable {
        enum Kind: String, Decodable { case ready, sample, expand, countdown, cut, restore, leave, done }
        let kind: Kind
        let ids: [String]?
        let node_id: String?
        let id: String?
        let at_ms: Int64?
        let watermark: ObservationWatermark?
        let completed: UInt64?
        let target_key: String?
        let target_watermark: ObservationWatermark?
        let target_completed: UInt64?
        let child: Bool?
        let expanded: Bool?
        let files: UInt64?
        let bytes: UInt64?
        let cancelled: Bool?
    }

    private var pending: CheckedContinuation<Void, Error>?

    @objc private func tick(_ sender: CADisplayLink) {
        let waiting = pending
        pending = nil
        waiting?.resume()
    }

    @objc private func expired() {
        let waiting = pending
        pending = nil
        waiting?.resume(throwing: Failure.deadline("display callback"))
    }

    private func until(_ label: String, _ ready: () -> Bool) async throws {
        let deadline = ContinuousClock.now + .seconds(12)
        let timer = Timer(timeInterval: 12, target: self, selector: #selector(expired), userInfo: nil, repeats: false)
        RunLoop.main.add(timer, forMode: .common)
        defer { timer.invalidate() }
        repeat {
            try Task.checkCancellation()
            try await withCheckedThrowingContinuation { pending = $0 }
            if ready() { return }
        } while ContinuousClock.now < deadline
        throw Failure.deadline(label)
    }

    private func connectControl(_ path: String) throws -> FileHandle {
        var address = sockaddr_un()
        address.sun_family = sa_family_t(AF_UNIX)
        address.sun_len = UInt8(MemoryLayout<sockaddr_un>.size)
        let name = path.utf8CString
        guard name.count <= MemoryLayout.size(ofValue: address.sun_path) else { throw Failure.isolation }
        withUnsafeMutableBytes(of: &address.sun_path) { buffer in
            name.withUnsafeBytes { buffer.copyMemory(from: $0) }
        }
        let fd = Darwin.socket(AF_UNIX, SOCK_STREAM, 0)
        guard fd >= 0 else { throw Failure.transport }
        let file = FileHandle(fileDescriptor: fd, closeOnDealloc: true)
        var noSignal: Int32 = 1
        guard setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &noSignal, socklen_t(MemoryLayout<Int32>.size)) == 0
        else { throw Failure.transport }
        let status = withUnsafePointer(to: &address) { addr in
            addr.withMemoryRebound(to: sockaddr.self, capacity: 1) {
                Darwin.connect(fd, $0, socklen_t(MemoryLayout<sockaddr_un>.size))
            }
        }
        guard status == 0 else { throw Failure.transport }
        return file
    }

    // The fixture sends one length-prefixed observation at a time. The management
    // stream is independent and continues to pump on the main thread during reads.
    private func next(_ control: FileHandle) async throws -> Event {
        let payload = try await Task.detached {
            func read(_ count: Int) throws -> Data {
                var bytes = Data()
                while bytes.count < count {
                    guard let part = try control.read(upToCount: count - bytes.count), !part.isEmpty
                    else { throw Failure.transport }
                    bytes.append(part)
                }
                return bytes
            }
            let count = try read(4).reduce(0) { $0 * 256 + Int($1) }
            guard (1...65536).contains(count) else { throw Failure.transport }
            return try read(count)
        }.value
        return try JSONDecoder().decode(Event.self, from: payload)
    }

    func testE07JobDisplayPerformance() async throws {
        let process = ProcessInfo.processInfo
        guard let path = process.environment["TROVE_JOB_DISPLAY_ROOT"] else {
            throw XCTSkip("Requires job_display_fixture --serve in an isolated Catalyst profile")
        }
        let root = URL(fileURLWithPath: path).resolvingSymlinksInPath()
        guard root.path == path, root.lastPathComponent.hasPrefix("e07-"),
              root.deletingLastPathComponent().lastPathComponent == ".artifacts"
        else { throw Failure.isolation }
        let scene = try XCTUnwrap(UIApplication.shared.connectedScenes.compactMap { $0 as? UIWindowScene }.first)
        let delegate = try XCTUnwrap(scene.delegate as? TroveSceneDelegate)
        let link = try XCTUnwrap(scene.screen.displayLink(withTarget: self, selector: #selector(tick(_:))))
        link.add(to: .main, forMode: .common)
        defer { link.invalidate() }
        try await until("isolated workspace") {
            scene.activationState == .foregroundActive && delegate.workspaceRootController?.viewIfLoaded?.window?.isKeyWindow == true
        }
        let host = try XCTUnwrap(delegate.hostController)
        let workspace = try XCTUnwrap(delegate.workspaceRootController)
        guard let cfg = host.launchConfiguration, host.uiApp != nil, cfg.workspaceId == "job-display",
              cfg.libraryRoot == path + "/client", cfg.storeDir == path + "/store",
              cfg.mediaCacheRoot == path + "/cache", cfg.managementSock == path + "/management.sock",
              cfg.managementToken == "", cfg.platformSock == nil, cfg.remoteSyncNodeId == "",
              cfg.fileGrantToken == nil, cfg.pairingId == nil, cfg.managementPairingId == nil
        else { throw Failure.isolation }

        let control = try connectControl(path + "/control.sock")
        defer { try? control.close() }
        do {
            _ = await host.setManagementAuthorization(localManagement: true, remoteManagement: false, managementNodeId: nil)
            _ = try host.ensureManagementSession()
            let first = try await next(control)
            let ids = try XCTUnwrap(first.ids)
            guard first.kind == .ready, Set(ids).count == 2 else { throw Failure.invalidSample }
            let executor = try XCTUnwrap(first.node_id)
            try await until("executor identity") { host.managementSnapshot?.activity.nodeId == executor }
            _ = await host.dispatchWorkspace(.selectFixedBottom(entry: .jobs))
            workspace.showManagementSection(.jobs)
            let jobs = workspace.jobsController
            try await until("two live jobs") {
                Set(jobs.currentSnapshot?.jobs.map(\.runCommandId) ?? []) == Set(ids)
                    && jobs.acquiredObservationKeys.count == 2 && self.live(jobs)
            }
            try await exercise(jobs, ids, control)
        } catch {
            _ = await delegate.cooperativeCloseAll()
            throw error
        }
        let report = await delegate.cooperativeCloseAll()
        XCTAssertTrue(report.clean)
        try control.write(contentsOf: Data([1]))
    }

    private func live(_ jobs: JobsViewController) -> Bool {
        guard let rows = jobs.currentSnapshot?.jobs, rows.count == 2 else { return false }
        return rows.allSatisfy { !$0.progress.observationStale && $0.progress.watermark.sequence > 0 }
    }

    private func row(_ jobs: JobsViewController, _ id: String) -> JobRowState? {
        jobs.currentSnapshot?.jobs.first { $0.runCommandId == id }
    }

    private func visible(_ jobs: JobsViewController, _ identifier: String) -> UICollectionViewCell? {
        guard let window = jobs.view.window, window.isKeyWindow, !window.isHidden,
              window.windowScene?.activationState == .foregroundActive else { return nil }
        return jobs.collectionView.visibleCells.first { cell in
            guard cell.accessibilityIdentifier == identifier, !cell.isHidden, cell.alpha > 0,
                  cell.window === window else { return false }
            let center = cell.convert(CGPoint(x: cell.bounds.midX, y: cell.bounds.midY), to: window)
            return window.hitTest(center, with: nil)?.isDescendant(of: cell) == true
        }
    }

    private func expand(_ jobs: JobsViewController, _ event: Event, _ key: String) async throws {
        let id = try XCTUnwrap(event.id)
        let expanded = try XCTUnwrap(event.expanded)
        _ = await jobs.host.dispatchActivity(.setJobExpanded(runCommandId: id, expanded: expanded))
        try await until("expand or collapse") {
            guard let job = self.row(jobs, id) else { return false }
            return job.expanded == expanded && (!expanded || job.nextTargetCursor != nil)
        }
        let source = try XCTUnwrap(jobs.collectionView.dataSource as? UICollectionViewDiffableDataSource<Int, JobsViewController.Item>)
        if expanded {
            var cursors = Set<String>()
            while let cursor = row(jobs, id)?.nextTargetCursor {
                guard cursors.insert(cursor).inserted, cursors.count <= 5 else { throw Failure.invalidSample }
                let old = try XCTUnwrap(row(jobs, id))
                _ = await jobs.host.dispatchActivity(.loadMoreTargets(runCommandId: id))
                try await until("target page") { self.row(jobs, id)?.nextTargetCursor != cursor }
                let page = try XCTUnwrap(row(jobs, id))
                XCTAssertTrue(Set(old.targets.keys).isSubset(of: Set(page.targets.keys)))
                XCTAssertEqual(page.progress.completed, event.completed)
            }
            let loaded = try XCTUnwrap(row(jobs, id))
            XCTAssertEqual(loaded.targets.values.filter { !$0.directory }.count, 256)
            XCTAssertFalse(loaded.hasMoreTargets)
            let path = try XCTUnwrap(source.indexPath(for: .target(runCommandId: id, targetKey: key)))
            jobs.collectionView.scrollToItem(at: path, at: .centeredVertically, animated: false)
            try await until("visible active child") { self.visible(jobs, "trove.jobs.target.\(id).\(key)") != nil }
            print("E07 pages=\(cursors.count + 1) rows=\(loaded.targets.count) id=\(id)")
        } else {
            let path = try XCTUnwrap(source.indexPath(for: .job(runCommandId: id)))
            jobs.collectionView.scrollToItem(at: path, at: .top, animated: false)
            try await until("collapsed jobs") { self.visible(jobs, "trove.jobs.row.\(id)") != nil }
        }
        XCTAssertEqual(row(jobs, id)?.progress.completed, event.completed)
    }

    private func measure(_ jobs: JobsViewController, _ event: Event) async throws -> Int64 {
        let id = try XCTUnwrap(event.id)
        let key = try XCTUnwrap(event.target_key)
        let child = try XCTUnwrap(event.child)
        let start = try XCTUnwrap(event.at_ms)
        let parentMark = try XCTUnwrap(event.watermark)
        let targetMark = try XCTUnwrap(event.target_watermark)
        guard parentMark.sequence > 0, targetMark.sequence > 0 else { throw Failure.invalidSample }
        try await until("same sequence on visible row \(parentMark.sequence)/\(targetMark.sequence)") {
            guard let job = self.row(jobs, id), !job.progress.observationStale,
                  child || job.progress.watermark == parentMark, job.progress.completed == event.completed,
                  let target = job.targets[key], target.watermark == targetMark,
                  target.completed == event.target_completed, !target.observationStale
            else { return false }
            if child {
                let text = ProgressMeterFormatter.formatQuantity(target.completed, unit: target.unit)
                let cell = self.visible(jobs, "trove.jobs.target.\(id).\(key)") as? JobTargetRowCell
                return cell?.metricsLabel.text?.contains("· \(text) / ") == true
            }
            let text = ProgressMeterFormatter.formatQuantity(job.progress.completed, unit: job.progress.stageMeters.first?.unit ?? "bytes")
            let cell = self.visible(jobs, "trove.jobs.row.\(id)") as? JobRowCell
            return cell?.staleBadgeLabel.isHidden == true && cell?.metricsLabel.text?.contains("· \(text) / ") == true
        }
        let end = Int64(Date().timeIntervalSince1970 * 1000)
        guard end >= start else { throw Failure.invalidSample }
        print("E07 id=\(id) child=\(child) sequence=\(parentMark.sequence) target_sequence=\(targetMark.sequence) sampled_ms=\(start) visible_ms=\(end) latency_ms=\(end-start)")
        return end - start
    }

    private func exercise(_ jobs: JobsViewController, _ ids: [String], _ control: FileHandle) async throws {
        var samples = [String: [Int64]]()
        var keys = [String: String]()
        var totals = [String: UInt64]()
        var cuts = 0
        var restores = 0
        var isolatedRefreshes = [String: Int]()
        while true {
            let before = jobs.totalReconfiguredItemCount
            let previous = jobs.currentSnapshot?.jobs ?? []
            try control.write(contentsOf: Data([1]))
            let event = try await next(control)
            switch event.kind {
            case .ready:
                throw Failure.invalidSample
            case .sample:
                let id = try XCTUnwrap(event.id)
                let key = try XCTUnwrap(event.target_key)
                let child = try XCTUnwrap(event.child)
                let completed = try XCTUnwrap(event.completed)
                guard ids.contains(id), completed > totals[id, default: 0] else { throw Failure.invalidSample }
                let delay = try await measure(jobs, event)
                keys[id] = key
                totals[id] = completed
                samples["\(id)-\(child)", default: []].append(delay)
                XCTAssertEqual(jobs.fullReloadCount, 0)
                let changes = jobs.lastReconfiguredItems
                let configured = jobs.totalReconfiguredItemCount - before
                XCTAssertGreaterThan(configured, 0)
                // A heartbeat can update a second job between callbacks. Check every
                // item in the last diff and count single-update windows separately.
                for item in changes {
                    switch item {
                    case let .job(run):
                        XCTAssertNotEqual(previous.first { $0.runCommandId == run }?.progress, row(jobs, run)?.progress)
                    case let .target(run, target):
                        XCTAssertNotEqual(previous.first { $0.runCommandId == run }?.targets[target], row(jobs, run)?.targets[target])
                    default:
                        XCTFail("A progress sample refreshed an unrelated control")
                    }
                }
                if changes.count == configured {
                    var expected: Set<JobsViewController.Item> = [.job(runCommandId: id)]
                    if child { expected.insert(.target(runCommandId: id, targetKey: key)) }
                    XCTAssertEqual(Set(changes), expected)
                    isolatedRefreshes["\(id)-\(child)", default: 0] += 1
                }
            case .expand:
                let id = try XCTUnwrap(event.id)
                try await expand(jobs, event, XCTUnwrap(keys[id]))
            case .countdown:
                try await until("both live ETAs") {
                    ids.allSatisfy { id in
                        guard let job = self.row(jobs, id), !job.progress.observationStale,
                              job.progress.targetsKnown == 256, job.progress.targetsFinal,
                              let eta = job.progress.etaSeconds, eta > 0,
                              let cell = self.visible(jobs, "trove.jobs.row.\(id)") as? JobRowCell else { return false }
                        return cell.staleBadgeLabel.isHidden && cell.etaLabel.text?.hasPrefix("ETA ") == true
                    }
                }
                print("E07 live_countdowns=2")
            case .cut:
                let start = try XCTUnwrap(event.at_ms)
                try await until("both stale badges and suppressed ETA") {
                    ids.allSatisfy { id in
                        guard let job = self.row(jobs, id), job.progress.observationStale,
                              job.progress.etaSeconds == nil, job.progress.completed == totals[id],
                              let cell = self.visible(jobs, "trove.jobs.row.\(id)") as? JobRowCell else { return false }
                        return !cell.staleBadgeLabel.isHidden && cell.etaLabel.text == "Stale — Disconnected"
                    }
                }
                let elapsed = Int64(Date().timeIntervalSince1970 * 1000) - start
                print("E07 disconnect_to_visible_stale_ms=\(elapsed)")
                XCTAssertTrue((0...1000).contains(elapsed))
                jobs.releaseAllObservations()
                try await until("observer release") { jobs.currentSnapshot?.activeObservationCounts.values.allSatisfy { $0 == 0 } == true }
                cuts += 1
            case .restore:
                jobs.beginObservation()
                try await until("live after reconnect") {
                    self.live(jobs) && ids.allSatisfy { self.row(jobs, $0)?.progress.completed == totals[$0] }
                }
                print("E07 reconnected=true error_banner_visible=\(!jobs.errorBannerView.isHidden)")
                restores += 1
            case .leave:
                XCTAssertEqual(cuts, 1)
                XCTAssertEqual(restores, 1)
                XCTAssertEqual(samples.count, 4)
                XCTAssertEqual(Set(isolatedRefreshes.keys), Set(samples.keys))
                for (group, values) in samples {
                    XCTAssertEqual(values.count, group.hasSuffix("-true") ? 10 : 11)
                    let p95 = values.sorted()[(values.count * 95 + 99) / 100 - 1]
                    let single = isolatedRefreshes[group, default: 0]
                    print("E07 group=\(group) n=\(values.count) p95_ms=\(p95) isolated_diffs=\(single) full_reloads=\(jobs.fullReloadCount)")
                    XCTAssertLessThanOrEqual(p95, 2000)
                }
                jobs.releaseAllObservations()
                try await until("leave Jobs") { jobs.currentSnapshot?.activeObservationCounts.isEmpty == true }
            case .done:
                _ = await jobs.host.dispatchActivity(.loadJobs(statusFilter: nil, providerFilter: nil, reset: true))
                XCTAssertEqual(event.files, 256)
                let cancelled = try XCTUnwrap(event.cancelled)
                XCTAssertEqual(cancelled, ProcessInfo.processInfo.environment["TROVE_JOB_DISPLAY_EXPECT_CANCEL"] == "1")
                print("E07 cancelled_after_sampling=\(cancelled)")
                try await until("settled progress") {
                    ids.allSatisfy { id in
                        guard let job = self.row(jobs, id) else { return false }
                        if cancelled { return job.progress.state == .cancelled }
                        return job.progress.state == .succeeded && job.progress.completed == event.bytes
                    }
                }
                return
            }
        }
    }
}
#endif
