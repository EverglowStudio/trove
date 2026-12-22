#if targetEnvironment(macCatalyst)
import TroveFfiApple
import UIKit
import XCTest
@testable import Trove

/// Select this method alone in a fresh E06-style, read-only Catalyst host.
/// Run workspace_fixture check first, then keep that daemon idle (no imports).
/// Before launch set -trove-platform-sock ROOT/platform.sock -trove-management-sock ROOT/management.sock
/// -trove-workspace macgui22-p5 -trove-read-only -trove-management-token=
/// -trove-store-dir FRESH_DIR -trove-cache-root FRESH_CACHE.
/// Set TROVE_E03_PLATFORM_SOCK to the same absolute platform socket and pass
/// TROVE_E03_EPOCH and TROVE_E03_LAKE_FILE from ROOT/macgui22-p5.json.
/// TROVE_E03_SAMPLES=3 diagnoses the path. Use >=100 for the P95 gate.
@MainActor
final class InteractiveQueryContracts: XCTestCase {
    func testE03InteractiveQueries() async throws {
        let process = ProcessInfo.processInfo
        let env = process.environment
        guard let raw = env["TROVE_E03_SAMPLES"] else { throw XCTSkip("Requires an isolated E03 host") }
        guard let count = Int(raw), count == 3 || count >= 100,
              let file = env["TROVE_E03_LAKE_FILE"], !file.isEmpty
        else { throw Failure("Invalid E03 query arguments") }
        try await Self.withIsolatedHost { host, root, clock, epoch in
            try await self.measureQueries(host, root, clock, epoch, file, count)
        }
    }

    static func withIsolatedHost(
        _ body: @MainActor (UiHostController, WorkspaceRootViewController, QueryClock, String) async throws -> Void
    ) async throws {
        let process = ProcessInfo.processInfo
        let env = process.environment
        func argument(_ flag: String) -> String? {
            guard let i = process.arguments.firstIndex(of: flag), i + 1 < process.arguments.count else { return nil }
            return process.arguments[i + 1]
        }
        guard let epoch = env["TROVE_E03_EPOCH"], !epoch.isEmpty,
              let socket = env["TROVE_E03_PLATFORM_SOCK"], socket.hasPrefix("/"), socket.hasSuffix("/platform.sock"),
              argument("-trove-platform-sock") == socket,
              argument("-trove-management-sock") == String(socket.dropLast("platform.sock".count)) + "management.sock",
              process.arguments.contains("-trove-management-token="), argument("-trove-workspace") == "macgui22-p5",
              argument("-trove-store-dir")?.hasPrefix("/") == true, argument("-trove-cache-root")?.hasPrefix("/") == true,
              process.arguments.contains("-trove-read-only")
        else { throw Failure("Invalid E03 fixture arguments") }

        let scene = try XCTUnwrap(UIApplication.shared.connectedScenes.compactMap { $0 as? UIWindowScene }.first)
        let delegate = try XCTUnwrap(scene.delegate as? TroveSceneDelegate)
        let clock = QueryClock()
        try clock.start(scene)
        defer { clock.stop() }
        try await clock.until("isolated workspace", timeout: 30) {
            delegate.workspaceRootController?.viewIfLoaded?.window?.isKeyWindow == true
                && scene.activationState == .foregroundActive
        }
        let host = try XCTUnwrap(delegate.hostController)
        let root = try XCTUnwrap(delegate.workspaceRootController)
        guard host.uiApp != nil, host.isReadOnlyEnforced, let config = host.launchConfiguration,
              config.workspaceId == "macgui22-p5", config.platformSock == socket,
              config.managementSock == argument("-trove-management-sock"), config.managementToken == "",
              config.storeDir == argument("-trove-store-dir"), config.mediaCacheRoot == argument("-trove-cache-root"),
              config.libraryRoot == nil, config.fixturePath == nil, config.readOnlyCeiling,
              config.fileGrantToken == nil, config.pairingId == nil, config.managementPairingId == nil,
              config.remoteSyncNodeId == nil, config.remoteSyncPlatformSock == nil, config.remoteSyncPairingId == nil
        else { throw Failure("Unexpected E03 target") }

        do {
            try await body(host, root, clock, epoch)
        } catch {
            let report = await delegate.cooperativeCloseAll()
            XCTAssertTrue(report.clean, "E03 host drain failed")
            throw error
        }
        let report = await delegate.cooperativeCloseAll()
        XCTAssertTrue(report.clean, "E03 host drain failed")
    }

    private func measureQueries(
        _ host: UiHostController, _ root: WorkspaceRootViewController, _ clock: QueryClock,
        _ epoch: String, _ file: String, _ count: Int
    ) async throws {
        var pinned: ItemReadVersion?
        for tab in ["recent_imports", "rated", "imported-file"] {
            _ = await host.dispatchWorkspace(.selectTab(tabId: tab))
            guard case let .leaf(leaf)? = host.workspaceSnapshot?.tabs[tab]?.root,
                  let pane = root.paneTreeController.viewPaneController(for: leaf.paneId),
                  pane.tabId == tab, pane.viewId == tab
            else { throw Failure("Expected default \(tab) pane") }

            func current(search: Bool) -> ViewSnapshot? {
                guard host.workspaceSnapshot?.activeTabId == tab,
                      host.workspaceSnapshot?.focusedPaneId == pane.paneId,
                      root.paneTreeController.viewPaneController(for: pane.paneId) === pane,
                      let snapshot = pane.currentSnapshot, snapshot.sessionId == pane.sessionId,
                      let latest = host.viewSnapshot(for: pane.sessionId),
                      latest.generation == snapshot.generation, latest.revision == snapshot.revision,
                      snapshot.phase == .ready, snapshot.lastRefreshError == nil, !snapshot.hasPrevious,
                      snapshot.search.isActive == search, snapshot.search.readiness == .ready,
                      snapshot.search.queryText == (search ? "Mountain" : ""),
                      snapshot.layout == (tab == "imported-file" ? .column : .list),
                      snapshot.sourceKind == (search ? .search : (tab == "imported-file" ? .directory : .works)),
                      let version = snapshot.readVersion, version.epoch == epoch,
                      pinned == nil || pinned == version, !snapshot.rows.isEmpty
                else { return nil }
                return snapshot
            }

            // No titles, IDs, query strings or raw errors in timeout reports.
            func fixtureDiagnostic() -> String {
                let latest = host.viewSnapshot(for: pane.sessionId)
                let context = "active=\(host.workspaceSnapshot?.activeTabId == tab) "
                    + "focused=\(host.workspaceSnapshot?.focusedPaneId == pane.paneId) "
                    + "mounted=\(root.paneTreeController.viewPaneController(for: pane.paneId) === pane) "
                    + "hostSnapshot=\(latest != nil)"
                guard let page = pane.currentSnapshot else { return context + " snapshot=false" }
                let phase: String
                if case let .error(error) = page.phase { phase = error.code.rawValue }
                else { phase = String(describing: page.phase) }
                let matches = page.rows.filter { self.matchesFixture($0, page, file) }.count
                let visible = page.layout == .column
                    ? pane.columnTableView(at: 0)?.visibleCells.count ?? 0
                    : pane.compactListCollectionView.visibleCells.count
                return context + " session=\(page.sessionId == pane.sessionId) generation=\(page.generation) "
                    + "latest=\(latest?.generation == page.generation && latest?.revision == page.revision) "
                    + "phase=\(phase) refreshError=\(page.lastRefreshError != nil) previous=\(page.hasPrevious) "
                    + "layout=\(page.layout.rawValue) source=\(page.sourceKind.rawValue) "
                    + "search=\(page.search.isActive) emptyQuery=\(page.search.queryText.isEmpty) "
                    + "readiness=\(page.search.readiness.rawValue) epochMatch=\(page.readVersion?.epoch == epoch) "
                    + "pinnedMatch=\(pinned == nil || pinned == page.readVersion) rows=\(page.rows.count) "
                    + "matchingRows=\(matches) visibleCells=\(visible) clickable=\(self.clickable(pane, page, file))"
            }

            try await clock.until("\(tab) fixture page", timeout: 30, diagnostic: fixtureDiagnostic()) {
                guard let page = current(search: false), self.clickable(pane, page, file) else { return false }
                if tab == "recent_imports" {
                    guard page.rows.contains(where: {
                        $0.mediaRef?.fileId == file && $0.title == "Mountain Lake" && $0.currentRating100 == 32
                    }) else { return false }
                }
                return true
            }
            let baseline = try XCTUnwrap(current(search: false))
            let version = try XCTUnwrap(baseline.readVersion)
            pinned = version
            let ids = baseline.rows.map(\.rowId)
            var searches = [Double]()
            var returns = [Double]()
            for round in 0...count {
                pane.focusSearchBar()
                let field = pane.inlineSearchTextField
                try await clock.until("\(tab) search field") {
                    current(search: false)?.search.inputExpanded == true && field.isFirstResponder
                        && field.isEnabled && self.hit(field)
                }
                let before = try XCTUnwrap(current(search: false))
                field.text = "Mountain"
                let start = CACurrentMediaTime()
                guard field.delegate === pane, field.delegate?.textFieldShouldReturn?(field) == true
                else { throw Failure("Search submission rejected") }
                // A single committed update starts one Rust query, even for an explicit retry.
                try await clock.until("\(tab) submitted search") {
                    guard let page = current(search: true), page.generation == before.generation + 1,
                          page.revision > before.revision, page.viewId == baseline.viewId
                    else { return false }
                    return self.clickable(pane, page, file)
                }
                let searchMs = (CACurrentMediaTime() - start) * 1000
                let search = try XCTUnwrap(current(search: true))
                let exit = try XCTUnwrap(descendant(pane.view) { view in
                    view.accessibilityIdentifier == "trove.view.search-exit"
                } as? UIButton)
                guard exit.isEnabled, hit(exit) else { throw Failure("Search exit is inaccessible") }
                // ExitSearch dispatches a fresh primary query, including a fresh directory mount page.
                let submitted = CACurrentMediaTime()
                exit.sendActions(for: .touchUpInside)
                try await clock.until("\(tab) requery") {
                    guard let page = current(search: false), page.generation == search.generation + 1,
                          page.revision > search.revision, page.viewId == baseline.viewId,
                          page.rows.map(\.rowId) == ids
                    else { return false }
                    return self.clickable(pane, page, file)
                }
                let returnMs = (CACurrentMediaTime() - submitted) * 1000
                print("E03 tab=\(tab) round=\(round) warmup=\(round == 0) head=\(version.changeHead) "
                    + "searchGeneration=\(search.generation) returnGeneration=\(search.generation + 1) "
                    + "searchMs=\(searchMs) exitSearchMs=\(returnMs)")
                if tab == "recent_imports" { searches.append(searchMs) }
                returns.append(returnMs)
            }
            if tab == "recent_imports" { try record("search", searches) }
            try record(tab, returns)
        }
    }

    private func record(_ name: String, _ rounds: [Double]) throws {
        let samples = Array(rounds.dropFirst())
        let p95 = samples.sorted()[(samples.count * 95 + 99) / 100 - 1]
        let values = ["warmupMs": [rounds[0]], "samplesMs": samples, "p95Ms": [p95]]
        let attachment = XCTAttachment(data: try JSONEncoder().encode(values), uniformTypeIdentifier: "public.json")
        attachment.name = "E03-\(name).json"
        attachment.lifetime = .keepAlways
        add(attachment)
        print("E03 metric=\(name) n=\(samples.count) formal=\(samples.count >= 100) p95Ms=\(p95)")
        if samples.count >= 100 { XCTAssertLessThanOrEqual(p95, 300, name) }
    }

    // Require a fixture row distinct from the opposite state, even if UIKit reused a cell.
    private func matchesFixture(_ row: ViewRow, _ page: ViewSnapshot, _ file: String) -> Bool {
        if page.search.isActive {
            return row.rowId.hasPrefix("search:Work:") && row.title == "Mountain Lake"
                && row.mediaRef?.fileId == file && row.currentRating100 == 32
        }
        guard row.title.contains("山湖 Lake "), let media = row.mediaRef, media.fileId != file else { return false }
        if page.layout == .column {
            return row.binding?.isDirectory == false && row.binding?.fileId == media.fileId
        }
        return row.workId != nil && row.currentRating100 != nil
    }

    private func clickable(_ pane: ViewPaneViewController, _ page: ViewSnapshot, _ file: String) -> Bool {
        if page.layout == .column {
            guard pane.renderedColumnCount == 1, let column = page.columnNavigator?.columns.first,
                  column.columnIndex == 0, !column.loading, column.rows == page.rows,
                  pane.columnView(at: 0)?.accessibilityIdentifier == "trove.view.column.0",
                  let table = pane.columnTableView(at: 0), table.allowsSelection, table.delegate != nil
            else { return false }
            for path in table.indexPathsForVisibleRows ?? [] where column.rows.indices.contains(path.row) {
                let row = column.rows[path.row]
                guard matchesFixture(row, page, file), let cell = table.cellForRow(at: path),
                      (cell.contentConfiguration as? UIListContentConfiguration)?.text == row.title,
                      hit(cell)
                else { continue }
                return true
            }
            return false
        }

        let list = pane.compactListCollectionView
        guard list.allowsSelection, list.delegate === pane else { return false }
        for path in list.indexPathsForVisibleItems where pane.renderedSections.indices.contains(path.section) {
            let section = pane.renderedSections[path.section]
            guard section.rows.indices.contains(path.item) else { continue }
            let row = section.rows[path.item]
            guard matchesFixture(row, page, file), page.rows.contains(row), let cell = list.cellForItem(at: path),
                  cell.accessibilityIdentifier == "trove.view.list.row.\(row.rowId)",
                  let label = descendant(cell.contentView, where: {
                      ($0 as? UILabel)?.text?.trimmingCharacters(in: .whitespaces) == row.title
                  }), hit(label, in: cell)
            else { continue }
            return true
        }
        return false
    }

    private func descendant(_ parent: UIView, where matches: (UIView) -> Bool) -> UIView? {
        for child in parent.subviews {
            if matches(child) { return child }
            if let nested = descendant(child, where: matches) { return nested }
        }
        return nil
    }

    // Inspect presentation layers at a display callback, then route the same point
    // through the foreground window. This does not measure physical scanout or HID.
    private func hit(_ view: UIView, in cell: UICollectionViewCell? = nil) -> Bool {
        guard let window = view.window, window.isKeyWindow, window.windowScene?.activationState == .foregroundActive,
              window.rootViewController?.presentedViewController == nil,
              let screen = window.layer.presentation(), let layer = view.layer.presentation()
        else { return false }
        let point = layer.convert(CGPoint(x: layer.bounds.midX, y: layer.bounds.midY), to: screen)
        var node: UIView? = view
        while let current = node {
            guard !current.isHidden, current.alpha > 0.01, let rendered = current.layer.presentation(),
                  !rendered.isHidden, rendered.opacity > 0.01, !rendered.bounds.isEmpty,
                  !current.clipsToBounds || rendered.bounds.contains(rendered.convert(point, from: screen))
            else { return false }
            node = current.superview
        }
        guard let target = window.hitTest(point, with: nil) else { return false }
        // UILabel itself ignores input. Its enclosing cell must receive the click.
        if let cell {
            return !(target is UIControl) && target.isDescendant(of: cell)
        }
        return target.isDescendant(of: view)
    }
}

private struct Failure: Error, CustomStringConvertible {
    let description: String
    init(_ description: String) { self.description = description }
}

@MainActor
final class QueryClock: NSObject {
    private var link: CADisplayLink?
    private var pending: CheckedContinuation<Void, Never>?
    private var watchdog: Timer?

    func start(_ scene: UIWindowScene) throws {
        let display = try XCTUnwrap(scene.screen.displayLink(withTarget: self, selector: #selector(tick(_:))))
        display.add(to: .main, forMode: .common)
        link = display
    }

    func stop() {
        link?.invalidate()
        watchdog?.invalidate()
    }

    @objc private func tick(_ sender: Any) {
        let next = pending
        pending = nil
        next?.resume()
    }

    private func scheduleTimeout(_ timeout: Double) {
        let timer = Timer(timeInterval: timeout, target: self, selector: #selector(tick(_:)), userInfo: nil, repeats: false)
        RunLoop.main.add(timer, forMode: .common)
        watchdog = timer
    }

    func until(
        _ label: String, timeout: Double = 10, diagnostic: @autoclosure () -> String = "", _ ready: () -> Bool
    ) async throws {
        let deadline = CACurrentMediaTime() + timeout
        scheduleTimeout(timeout)
        defer { watchdog?.invalidate() }
        while CACurrentMediaTime() < deadline {
            try Task.checkCancellation()
            await withCheckedContinuation { pending = $0 }
            if CACurrentMediaTime() < deadline, ready() { return }
        }
        throw Failure("E03 timed out waiting for \(label) \(diagnostic())")
    }
}
#endif
