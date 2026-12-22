#if targetEnvironment(macCatalyst)
import TroveFfiApple
import UIKit
import XCTest
@testable import Trove

/// E06 runs alone in a fresh, isolated Catalyst test host. Configure the xctestrun
/// CommandLineArguments BEFORE launch (the app starts before XCTest):
/// -trove-platform-sock <platform.sock> -trove-management-sock <management.sock>
/// -trove-workspace <id> -trove-read-only -trove-management-token=
/// -trove-store-dir <fresh dir> -trove-cache-root <fresh dir>
/// The explicit empty management token avoids a saved keychain lookup.
/// Set EnvironmentVariables TROVE_E06_PLATFORM_SOCK to that same socket and
/// TROVE_E06_SECONDS to 3...59 for diagnostics or 60 for the threshold run.
/// TROVE_E06_COLUMN_TAB defaults to imported-file. TROVE_E06_COLUMN_PATH is
/// an optional JSON array of exact child titles relative to that tab's root.
@MainActor
final class DisplayPerformanceContracts: XCTestCase {
    func testE06DisplayPerformance() async throws {
        let process = ProcessInfo.processInfo
        let env = process.environment
        guard let duration = env["TROVE_E06_SECONDS"] else {
            throw XCTSkip("Requires an isolated E06 host")
        }
        let seconds = try XCTUnwrap(Int(duration).flatMap { (3...60).contains($0) ? $0 : nil })
        let socket = try XCTUnwrap(env["TROVE_E06_PLATFORM_SOCK"])
        let tab = env["TROVE_E06_COLUMN_TAB"] ?? "imported-file"
        guard ["imported-file", "native", "stash"].contains(tab) else {
            throw ProbeError("Choose a directory tab")
        }
        let path = try JSONDecoder().decode([String].self, from: Data((env["TROVE_E06_COLUMN_PATH"] ?? "[]").utf8))
        func argument(_ flag: String) -> String? {
            guard let i = process.arguments.firstIndex(of: flag), i + 1 < process.arguments.count else { return nil }
            return process.arguments[i + 1]
        }
        guard socket.hasPrefix("/"), argument("-trove-platform-sock") == socket,
              argument("-trove-management-sock")?.hasPrefix("/") == true,
              argument("-trove-store-dir")?.hasPrefix("/") == true,
              argument("-trove-cache-root")?.hasPrefix("/") == true,
              argument("-trove-workspace") != nil, process.arguments.contains("-trove-read-only")
        else { throw ProbeError("Missing explicit isolated, read-only test host arguments") }

        let scene = try XCTUnwrap(UIApplication.shared.connectedScenes.compactMap { $0 as? UIWindowScene }.first)
        let delegate = try XCTUnwrap(scene.delegate as? TroveSceneDelegate)
        let clock = DisplayClock()
        try clock.start(scene)
        defer { clock.stop() }
        try await clock.until("isolated Rust workspace", timeout: 30) {
            delegate.workspaceRootController?.viewIfLoaded?.window?.isKeyWindow == true
                && scene.activationState == .foregroundActive
        }
        let host = try XCTUnwrap(delegate.hostController)
        let root = try XCTUnwrap(delegate.workspaceRootController)
        guard host.uiApp != nil, let config = host.launchConfiguration,
              config.platformSock == socket, config.managementSock == argument("-trove-management-sock"),
              config.workspaceId == argument("-trove-workspace"),
              config.storeDir == argument("-trove-store-dir"), config.mediaCacheRoot == argument("-trove-cache-root"),
              config.readOnlyCeiling, config.fileGrantToken == nil, config.pairingId == nil,
              config.remoteSyncNodeId == nil, config.managementPairingId == nil
        else { throw ProbeError("Unexpected test host target") }

        do {
            try await runSamples(host, root, clock, seconds, tab, path)
        } catch {
            let report = await delegate.cooperativeCloseAll()
            XCTAssertTrue(report.clean, "E06 host drain failed")
            throw error
        }
        let report = await delegate.cooperativeCloseAll()
        XCTAssertTrue(report.clean, "E06 host drain failed")
    }

    private func runSamples(
        _ host: UiHostController, _ root: WorkspaceRootViewController, _ clock: DisplayClock,
        _ seconds: Int, _ tab: String, _ path: [String]
    ) async throws {
        func pane(_ id: String) throws -> ViewPaneViewController {
            guard case let .leaf(leaf)? = host.workspaceSnapshot?.tabs[id]?.root,
                  let controller = root.paneTreeController.viewPaneController(for: leaf.paneId)
            else { throw ProbeError("Expected fresh default workspace tabs") }
            return controller
        }
        let recent = try pane("recent_imports")
        let directory = try pane(tab)
        print("E06 seconds=\(seconds) formal=\(seconds == 60) columnTab=\(tab) depth=\(path.count) "
            + "unverified=physicalPresentation,hardwareInput,concurrentImport,dividerDrag,thumbnailCompletion")
        _ = await host.dispatchWorkspace(.selectTab(tabId: recent.tabId))
        try await clock.until("recent_imports list with visible works") { visibleRows(recent, .list) }
        func reportPage(_ point: String) {
            guard let state = recent.currentSnapshot else { return }
            let code: String
            if case let .error(error) = state.phase { code = String(describing: error.code) }
            else { code = "none" }
            print("E06 point=\(point) generation=\(state.generation) head=\(state.readVersion?.changeHead ?? 0) "
                + "ready=\(state.phase == .ready) stale=\(state.phase == .stale) loading=\(state.phase == .loading) "
                + "disconnected=\(state.phase == .disconnected) notice=\(state.refreshNotice != nil) error=\(code)")
        }
        reportPage("beforeList")
        try await scroll(recent, .list, clock, seconds)
        reportPage("afterList")

        _ = await host.dispatchView(sessionId: recent.sessionId, .setLayout(layout: .gallery))
        do {
            try await clock.until("gallery") { visibleRows(recent, .gallery) }
        } catch {
            reportPage("galleryTimeout")
            let grid = recent.galleryGridCollectionView
            let state = recent.currentSnapshot
            print("E06 gallery active=\(host.workspaceSnapshot?.activeTabId == recent.tabId) "
                + "ready=\(state?.phase == .ready) layout=\(state?.layout == .gallery) "
                + "visible=\(onScreen(grid)) rows=\(state?.rows.count ?? 0) "
                + "cells=\(grid.visibleCells.count) stale=\(recent.staleCollectionRequestCount) "
                + "modal=\(grid.window?.rootViewController?.presentedViewController != nil)")
            throw error
        }
        try verifyCollectionSwitch(recent, .gallery)
        try await scroll(recent, .gallery, clock, seconds)

        _ = await host.dispatchWorkspace(.selectTab(tabId: tab))
        for (depth, title) in path.enumerated() {
            try await clock.until("directory ancestor at depth \(depth)") {
                directory.currentSnapshot?.columnNavigator?.columns.last?.columnIndex == depth
                    && directory.currentSnapshot?.columnNavigator?.columns.last?.loading == false
                    && visibleRows(directory, .column)
            }
            let column = try XCTUnwrap(directory.currentSnapshot?.columnNavigator?.columns.last)
            let matches = column.rows.filter { $0.binding?.isDirectory == true && $0.title == title }
            guard matches.count == 1 else { throw ProbeError("Need one matching directory on page 1 at depth \(depth)") }
            _ = await host.dispatchView(sessionId: directory.sessionId,
                .columnSelectEntry(columnIndex: column.columnIndex, rowId: matches[0].rowId))
        }
        try await clock.until("directory table with real siblings") {
            directory.currentSnapshot?.columnNavigator?.columns.last?.columnIndex == path.count
                && visibleRows(directory, .column)
        }
        try await scroll(directory, .column, clock, seconds)

        _ = await host.dispatchView(sessionId: recent.sessionId, .setLayout(layout: .list))
        _ = await host.dispatchWorkspace(.selectTab(tabId: recent.tabId))
        try await clock.until("cached list") { visibleRows(recent, .list) }
        try verifyCollectionSwitch(recent, .list)
        try await interactions(recent, directory, clock, seconds)
        XCTAssertEqual(recent.staleCollectionRequestCount, 0)
    }

    private func verifyCollectionSwitch(_ pane: ViewPaneViewController, _ layout: ViewLayout) throws {
        let active = try XCTUnwrap(surface(pane, layout) as? UICollectionView)
        let hidden = layout == .gallery ? pane.compactListCollectionView : pane.galleryGridCollectionView
        // Exercise the transaction that used to request old paths after scrolling a full window.
        hidden.collectionViewLayout.invalidateLayout()
        hidden.layoutIfNeeded()
        XCTAssertEqual(hidden.numberOfSections, 0)
        XCTAssertEqual(pane.numberOfSections(in: hidden), 0)
        XCTAssertTrue(hidden.visibleCells.isEmpty)
        active.layoutIfNeeded()
        let sections = pane.renderedSections
        XCTAssertEqual(active.numberOfSections, sections.count)
        let snapshot = try XCTUnwrap(pane.currentSnapshot)
        XCTAssertTrue(sections.flatMap(\.rows).map(\.rowId) == snapshot.rows.map(\.rowId))
        XCTAssertEqual(pane.staleCollectionRequestCount, 0)
        for (index, section) in sections.enumerated() {
            XCTAssertEqual(active.numberOfItems(inSection: index), section.rows.count)
        }
        let prefix = layout == .gallery ? "trove.view.gallery.tile." : "trove.view.list.row."
        XCTAssertFalse(active.visibleCells.isEmpty)
        for cell in active.visibleCells {
            let path = try XCTUnwrap(active.indexPath(for: cell))
            guard sections.indices.contains(path.section), sections[path.section].rows.indices.contains(path.item)
            else { throw ProbeError("Stale collection index after layout switch") }
            XCTAssertNotNil(cell.reuseIdentifier)
            XCTAssertTrue(cell.accessibilityIdentifier == prefix + sections[path.section].rows[path.item].rowId)
        }
        for header in active.visibleSupplementaryViews(ofKind: UICollectionView.elementKindSectionHeader) {
            XCTAssertNotNil(header.reuseIdentifier)
            XCTAssertNotEqual(header.accessibilityIdentifier, "trove.view.invalid-section")
        }
    }

    private func scroll(
        _ pane: ViewPaneViewController, _ layout: ViewLayout, _ clock: DisplayClock, _ seconds: Int
    ) async throws {
        let view = try XCTUnwrap(surface(pane, layout))
        try await clock.until("scrollable \(layout.rawValue) with a presentation layer") {
            view.contentSize.height > view.bounds.height + 100 && view.layer.presentation() != nil
        }
        let screen = try XCTUnwrap(view.window?.windowScene?.screen)
        let name = layout.rawValue
        print("E06 epoch=\(Date().timeIntervalSince1970) begin=\(name) maxHz=\(screen.maximumFramesPerSecond) "
            + "viewport=\(view.bounds.size) initialRows=\(pane.currentSnapshot?.rows.count ?? 0)")
        let start = try await clock.next()
        var previous = start
        var direction: CGFloat = 1
        var previousY = view.layer.presentation()?.bounds.minY ?? view.bounds.minY
        var lastMovement = start.time
        var longestStill = 0.0
        var previousID: String?
        var ids: [String: Int] = [:]
        var leadingRows = [Double]()
        var changes = 0
        var empty = 0
        var distance: CGFloat = 0
        var intervals = [Double]()
        var callbacks = [Double]()
        var offsets = [CGFloat]()
        repeat {
            guard pane.host.workspaceSnapshot?.activeTabId == pane.tabId, onScreen(view),
                  surface(pane, layout) === view, let layer = view.layer.presentation() else {
                throw ProbeError("Lost active \(name) scroll surface")
            }
            let low = -view.adjustedContentInset.top
            let high = view.contentSize.height - view.bounds.height + view.adjustedContentInset.bottom
            guard high > low else { throw ProbeError("Lost scrollable content in \(name)") }
            let y = view.contentOffset.y
            if y >= high - 0.5 { direction = -1 }
            if y <= low + 0.5 { direction = 1 }
            // One viewport per second at the requested cadence. Observe the
            // prior transaction before issuing the next UIKit scroll step.
            let delta = abs(layer.bounds.minY - previousY)
            if delta > 0.5 {
                distance += delta
                lastMovement = previous.time
            }
            previousY = layer.bounds.minY
            if let id = firstRowID(pane, view) {
                if let previousID, previousID != id { changes += 1 }
                previousID = id
                // Stable run-local ordinals keep row identities out of the result bundle.
                let ordinal = ids[id] ?? ids.count
                ids[id] = ordinal
                leadingRows.append(Double(ordinal))
            } else {
                leadingRows.append(-1)
                empty += 1
            }
            view.setContentOffset(CGPoint(x: view.contentOffset.x,
                y: min(high, max(low, y + direction * view.bounds.height / 60))), animated: false)
            let frame = try await clock.next()
            intervals.append((frame.stamp - previous.stamp) * 1000)
            callbacks.append((frame.time - previous.time) * 1000)
            offsets.append(previousY)
            longestStill = max(longestStill, frame.time - lastMovement)
            previous = frame
        } while previous.time - start.time < Double(seconds)

        let elapsed = previous.time - start.time
        print("E06 end=\(name) startUptime=\(start.time) endUptime=\(previous.time) elapsed=\(elapsed) distinctLeadingRows=\(ids.count) "
            + "rowChanges=\(changes) emptyFrames=\(empty) travelPt=\(distance) maxStillMs=\(longestStill * 1000)")
        try record(name, [
            "displayMs": intervals, "callbackMs": callbacks,
            "presentedY": offsets.map { Double($0) }, "leadingRowOrdinal": leadingRows,
        ])
        let display = summary(name + ".display", intervals)
        let callback = summary(name + ".callback", callbacks)
        XCTAssertGreaterThanOrEqual(ids.count, 3, name)
        XCTAssertGreaterThanOrEqual(changes, seconds, name)
        XCTAssertGreaterThan(distance, view.bounds.height * CGFloat(seconds) / 2, name)
        XCTAssertEqual(empty, 0, name)
        if seconds == 60 {
            XCTAssertEqual(display.cadence, 60, name)
            XCTAssertLessThanOrEqual(longestStill * 1000, 100, name)
            for metric in [display, callback] {
                XCTAssertLessThanOrEqual(metric.p95, 20, name)
                XCTAssertLessThanOrEqual(metric.max, 100, name)
            }
        }
    }

    private func interactions(
        _ list: ViewPaneViewController, _ column: ViewPaneViewController, _ clock: DisplayClock, _ seconds: Int
    ) async throws {
        let collection = list.compactListCollectionView
        var selection = [Double]()
        var cached = [Double]()
        print("E06 interactions begin epoch=\(Date().timeIntervalSince1970) uptime=\(CACurrentMediaTime())")
        for _ in 0..<(seconds == 60 ? 100 : 3) {
            let paths = collection.indexPathsForVisibleItems.sorted()
            let prior = "trove.view.list.row." + (list.currentSnapshot?.selection ?? "")
            let candidates = paths.dropFirst().dropLast().filter {
                collection.cellForItem(at: $0)?.accessibilityIdentifier != prior
            }
            let index = try XCTUnwrap(candidates.first)
            guard list.renderedSections.indices.contains(index.section),
                  list.renderedSections[index.section].rows.indices.contains(index.item)
            else { throw ProbeError("Visible list item has no rendered row") }
            let target = list.renderedSections[index.section].rows[index.item]
            let identifier = "trove.view.list.row." + target.rowId
            guard identifier != prior else { throw ProbeError("Expected a different list row") }
            let start = CACurrentMediaTime()
            guard let hit = listTitleHit(list, at: index, row: target),
                  list.beginListTap(on: hit.target, count: 1)
            else { throw ProbeError("Visible list title did not accept a single tap") }
            list.finishListTap(at: hit.point)
            try await clock.until("Rust selection and visible list highlight") {
                guard let row = list.currentSnapshot?.selection, "trove.view.list.row." + row == identifier,
                      let cell = collection.visibleCells.first(where: { $0.accessibilityIdentifier == identifier }),
                      let alpha = cell.contentView.layer.presentation()?.backgroundColor?.alpha
                else { return false }
                return onScreen(cell) && alpha > 0 && alpha < 1
            }
            selection.append((CACurrentMediaTime() - start) * 1000)
            for (target, layout) in [(column, ViewLayout.column), (list, .list)] {
                guard let old = surface(target, layout), !onScreen(old) else {
                    throw ProbeError("Expected a hidden cached pane")
                }
                let began = CACurrentMediaTime()
                _ = await target.host.dispatchWorkspace(.selectTab(tabId: target.tabId))
                try await clock.until("same cached surface with visible rows") {
                    surface(target, layout) === old && visibleRows(target, layout)
                }
                cached.append((CACurrentMediaTime() - began) * 1000)
            }
        }
        print("E06 interactions end epoch=\(Date().timeIntervalSince1970) uptime=\(CACurrentMediaTime())")
        try record("interactions", ["selectionMs": selection, "cachedMs": cached])
        for (name, values) in [("selection", selection), ("cached", cached)] {
            let result = summary(name, values)
            if seconds == 60 { XCTAssertLessThanOrEqual(result.p95, 100, name) }
        }
    }

    private func record(_ name: String, _ values: [String: [Double]]) throws {
        let attachment = XCTAttachment(data: try JSONEncoder().encode(values), uniformTypeIdentifier: "public.json")
        attachment.name = "E06-\(name).json"
        attachment.lifetime = .keepAlways
        add(attachment)
    }

    private func summary(_ name: String, _ values: [Double]) -> (cadence: Int, p95: Double, max: Double) {
        let sorted = values.sorted()
        let median = sorted[(sorted.count - 1) / 2]
        let p95 = sorted[(sorted.count * 95 + 99) / 100 - 1]
        let peak = sorted[sorted.count - 1]
        print("E06 metric=\(name) n=\(values.count) p50Ms=\(median) p95Ms=\(p95) maxMs=\(peak) "
            + "over20=\(values.filter { $0 > 20 }.count) over100=\(values.filter { $0 > 100 }.count)")
        return (median > 0 ? Int((1000 / median).rounded()) : 0, p95, peak)
    }
}

@MainActor
private func surface(_ pane: ViewPaneViewController, _ layout: ViewLayout) -> UIScrollView? {
    guard pane.currentSnapshot?.layout == layout else { return nil }
    switch layout {
    case .list: return pane.compactListCollectionView
    case .gallery: return pane.galleryGridCollectionView
    case .column: return pane.columnTableView(at: pane.renderedColumnCount - 1)
    }
}

@MainActor
private func onScreen(_ view: UIView) -> Bool {
    guard let window = view.window, window.isKeyWindow, window.windowScene?.activationState == .foregroundActive,
          window.rootViewController?.presentedViewController == nil else { return false }
    var rect = view.convert(view.bounds, to: window)
    var current: UIView? = view
    while let node = current {
        guard !node.isHidden, node.alpha > 0, let layer = node.layer.presentation(),
              !layer.isHidden, layer.opacity > 0 else { return false }
        if node.clipsToBounds { rect = rect.intersection(node.convert(node.bounds, to: window)) }
        current = node.superview
    }
    return !rect.intersection(window.bounds).isEmpty
}

@MainActor
private func visibleRows(_ pane: ViewPaneViewController, _ layout: ViewLayout) -> Bool {
    guard let view = surface(pane, layout), pane.host.workspaceSnapshot?.activeTabId == pane.tabId,
          pane.currentSnapshot?.phase == .ready, onScreen(view) else { return false }
    return firstRowID(pane, view) != nil
}

@MainActor
private func firstRowID(_ pane: ViewPaneViewController, _ view: UIScrollView) -> String? {
    if let collection = view as? UICollectionView {
        guard let path = collection.indexPathsForVisibleItems.min(),
              let cell = collection.cellForItem(at: path), !cell.isHidden,
              cell.accessibilityIdentifier != "trove.view.invalid-row" else { return nil }
        return cell.accessibilityIdentifier
    }
    guard let table = view as? UITableView, let path = table.indexPathsForVisibleRows?.first,
          let cell = table.cellForRow(at: path), !cell.isHidden,
          let column = pane.currentSnapshot?.columnNavigator?.columns.last,
          pane.columnView(at: pane.renderedColumnCount - 1)?.accessibilityIdentifier == "trove.view.column.\(column.columnIndex)",
          column.rows.indices.contains(path.row),
          (cell.contentConfiguration as? UIListContentConfiguration)?.text == column.rows[path.row].title
    else { return nil }
    return column.rows[path.row].rowId
}

private struct ProbeError: Error, CustomStringConvertible {
    let description: String
    init(_ description: String) { self.description = description }
}

@MainActor
private final class DisplayClock: NSObject {
    struct Frame {
        let stamp: Double
        let time: Double
    }

    private var link: CADisplayLink?
    private var pending: CheckedContinuation<Frame, any Error>?
    private var requested = 0.0
    private var watchdog: Timer?

    func start(_ scene: UIWindowScene) throws {
        let display = try XCTUnwrap(scene.screen.displayLink(withTarget: self, selector: #selector(tick(_:))))
        display.preferredFrameRateRange = CAFrameRateRange(minimum: 60, maximum: 60, preferred: 60)
        display.add(to: .main, forMode: .common)
        link = display
        watchdog = Timer.scheduledTimer(timeInterval: 1, target: self, selector: #selector(checkTimeout), userInfo: nil, repeats: true)
    }

    func stop() {
        link?.invalidate()
        watchdog?.invalidate()
    }

    @objc private func checkTimeout() {
        guard let pending, CACurrentMediaTime() - requested > 5 else { return }
        self.pending = nil
        pending.resume(throwing: ProbeError("No display callbacks for five seconds"))
    }

    @objc private func tick(_ sender: CADisplayLink) {
        guard let pending else { return }
        self.pending = nil
        pending.resume(returning: Frame(stamp: sender.timestamp, time: CACurrentMediaTime()))
    }

    func next() async throws -> Frame {
        try Task.checkCancellation()
        requested = CACurrentMediaTime()
        return try await withCheckedThrowingContinuation { pending = $0 }
    }

    func until(_ label: String, timeout: Double = 10, _ ready: () -> Bool) async throws {
        let deadline = CACurrentMediaTime() + timeout
        while try await next().time < deadline {
            if ready() { return }
        }
        throw ProbeError("Timed out waiting for \(label)")
    }
}
#endif
