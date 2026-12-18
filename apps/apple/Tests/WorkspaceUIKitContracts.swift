import Foundation
import TroveFfiApple
import UIKit
import WeftMediaApple
import XCTest
@testable import Trove

// MARK: - Deterministic Rust-Contract In-Memory Drivers (Exact Serde JSON Schema)

private final class LockedBox<Value>: @unchecked Sendable {
    private let lock = NSLock()
    private var value: Value
    init(_ value: Value) { self.value = value }
    func withLock<R>(_ body: (inout Value) throws -> R) rethrows -> R {
        lock.lock()
        defer { lock.unlock() }
        return try body(&value)
    }
}

private final class StreamChannel<Element: Sendable>: @unchecked Sendable {
    private let lock = NSLock()
    private var continuations: [UUID: AsyncStream<Element>.Continuation] = [:]

    func stream() -> UniFfiStream<Element> {
        let id = UUID()
        let asyncStream = AsyncStream<Element> { continuation in
            self.lock.lock()
            self.continuations[id] = continuation
            self.lock.unlock()
            continuation.onTermination = { [weak self] _ in
                self?.lock.lock()
                self?.continuations.removeValue(forKey: id)
                self?.lock.unlock()
            }
        }
        return UniFfiStream(asyncStream)
    }

    func yield(_ element: Element) {
        lock.lock()
        let active = Array(continuations.values)
        lock.unlock()
        for c in active { c.yield(element) }
    }

    func finish() {
        lock.lock()
        let active = Array(continuations.values)
        continuations.removeAll()
        lock.unlock()
        for c in active { c.finish() }
    }
}

/// Deterministic `UiWorkspaceDriver` reproducing Rust `trove_ui::workspace` layout solver math,
/// split/merge pane preservation, and ordered audio ownership work facts (`mute_audio_pane` strictly before `apply_audio_state`).
private final class ContractWorkspaceDriver: UiWorkspaceDriver, @unchecked Sendable {
    struct State {
        var revision: UInt64 = 1
        var snapshot: WorkspaceSnapshot
    }

    private let box: LockedBox<State>
    private let stateChannel = StreamChannel<UiSnapshotEnvelope>()
    private let factChannel = StreamChannel<UiFactEvent>()

    init(initial: WorkspaceSnapshot) {
        self.box = LockedBox(State(revision: 1, snapshot: initial))
    }

    func snapshot() throws -> UiSnapshotEnvelope {
        try box.withLock { s in
            UiSnapshotEnvelope(revision: s.revision, generation: 1, json: try UiJson.encode(s.snapshot))
        }
    }

    func states() -> UniFfiStream<UiSnapshotEnvelope> { stateChannel.stream() }
    func facts() -> UniFfiStream<UiFactEvent> { factChannel.stream() }

    func dispatchJson(intentJson: String) async throws -> UiSnapshotEnvelope {
        let obj = try JSONSerialization.jsonObject(with: Data(intentJson.utf8)) as? [String: Any] ?? [:]
        let kind = obj["kind"] as? String ?? ""

        var emittedFacts: [UiFactEvent] = []
        let envelope: UiSnapshotEnvelope = try box.withLock { s in
            var ws = s.snapshot
            var tabs = ws.tabs
            var activeTabId = ws.activeTabId
            var activeFixed = ws.activeFixedEntry
            var focusedPaneId = ws.focusedPaneId
            var activeAudioPaneId = ws.activeAudioPaneId
            let iconOnly = ws.iconOnlyTabs
            var normal = ws.normalTabs
            let unpinned = ws.unpinnedTabs
            var closed = ws.closed

            switch kind {
            case "select_tab":
                if let tabId = obj["tab_id"] as? String, tabs[tabId] != nil {
                    activeTabId = tabId
                    activeFixed = nil
                }

            case "select_fixed_bottom":
                if let entry = obj["entry"] as? String {
                    activeFixed = FixedBottomEntryKind(rawValue: entry)
                }

            case "focus_pane":
                if let paneId = obj["pane_id"] as? String {
                    focusedPaneId = paneId
                    // Clicking a View pane NEVER transfers audio ownership (B04).
                }

            case "activate_audio_pane":
                if let tabId = obj["tab_id"] as? String,
                   let paneId = obj["pane_id"] as? String,
                   let tab = tabs[tabId],
                   let pane = tab.root.findPane(paneId),
                   let media = pane.mediaState
                {
                    let previous = activeAudioPaneId
                    if let prev = previous, prev != paneId {
                        // STRICT ordering: mute old audio owner BEFORE unmuting/applying new owner!
                        emittedFacts.append(UiFactEvent(
                            kind: "work.mute_audio_pane",
                            json: #"{"kind":"mute_audio_pane","pane_id":"\#(prev)"}"#
                        ))
                    }
                    activeAudioPaneId = paneId
                    let effectiveMuted = media.userMuted
                    emittedFacts.append(UiFactEvent(
                        kind: "work.apply_audio_state",
                        json: #"{"kind":"apply_audio_state","pane_id":"\#(paneId)","volume":\#(media.volume),"effective_muted":\#(effectiveMuted ? "true" : "false")}"#
                    ))
                }

            case "set_media_user_muted":
                if let tabId = obj["tab_id"] as? String,
                   let paneId = obj["pane_id"] as? String,
                   let muted = obj["muted"] as? Bool,
                   let tab = tabs[tabId]
                {
                    let updatedRoot = Self.updateMediaPane(in: tab.root, paneId: paneId) { media in
                        MediaPaneState(
                            binding: media.binding,
                            positionMs: media.positionMs,
                            isPlaying: media.isPlaying,
                            wasPlayingBeforeLeave: media.wasPlayingBeforeLeave,
                            playerPinned: media.playerPinned,
                            volume: media.volume,
                            userMuted: muted
                        )
                    }
                    tabs[tabId] = WorkspaceTab(
                        tabId: tab.tabId, title: tab.title, pinState: tab.pinState, kind: tab.kind,
                        root: updatedRoot, maximizedPaneId: tab.maximizedPaneId, stackedSelections: tab.stackedSelections
                    )
                    if activeAudioPaneId == paneId {
                        let vol = updatedRoot.findPane(paneId)?.mediaState?.volume ?? 1.0
                        emittedFacts.append(UiFactEvent(
                            kind: "work.apply_audio_state",
                            json: #"{"kind":"apply_audio_state","pane_id":"\#(paneId)","volume":\#(vol),"effective_muted":\#(muted ? "true" : "false")}"#
                        ))
                    }
                }

            case "split_pane_at_edge":
                if let sourceTabId = obj["source_tab_id"] as? String,
                   let sourcePaneId = obj["source_pane_id"] as? String,
                   let targetTabId = obj["target_tab_id"] as? String,
                   let targetPaneId = obj["target_pane_id"] as? String,
                   let edgeRaw = obj["edge"] as? String,
                   let edge = DropEdge(rawValue: edgeRaw),
                   let sourceTab = tabs[sourceTabId],
                   let sourcePane = sourceTab.root.findPane(sourcePaneId),
                   let targetTab = tabs[targetTabId],
                   sourcePaneId != targetPaneId
                {
                    let axis: SplitAxis = (edge == .left || edge == .right) ? .horizontal : .vertical
                    let insertFirst = (edge == .left || edge == .top)
                    if sourceTabId == targetTabId {
                        let stripped = Self.removingPane(from: targetTab.root, paneId: sourcePaneId) ?? targetTab.root
                        let newRoot = Self.wrappingPane(
                            in: stripped,
                            targetPaneId: targetPaneId,
                            movedPane: sourcePane,
                            axis: axis,
                            insertFirst: insertFirst
                        )
                        tabs[targetTabId] = WorkspaceTab(
                            tabId: targetTab.tabId, title: targetTab.title, pinState: targetTab.pinState,
                            kind: targetTab.kind, root: newRoot,
                            maximizedPaneId: targetTab.maximizedPaneId, stackedSelections: targetTab.stackedSelections
                        )
                    }
                }

            case "merge_pane_to_center":
                if let sourceTabId = obj["source_tab_id"] as? String,
                   let sourcePaneId = obj["source_pane_id"] as? String,
                   let targetTabId = obj["target_tab_id"] as? String,
                   let targetPaneId = obj["target_pane_id"] as? String,
                   let sourceTab = tabs[sourceTabId],
                   let sourcePane = sourceTab.root.findPane(sourcePaneId),
                   let targetTab = tabs[targetTabId],
                   sourcePaneId != targetPaneId
                {
                    if sourceTabId == targetTabId {
                        let stripped = Self.removingPane(from: targetTab.root, paneId: sourcePaneId) ?? targetTab.root
                        let newRoot = Self.wrappingPane(
                            in: stripped,
                            targetPaneId: targetPaneId,
                            movedPane: sourcePane,
                            axis: .horizontal,
                            insertFirst: false
                        )
                        tabs[targetTabId] = WorkspaceTab(
                            tabId: targetTab.tabId, title: targetTab.title, pinState: targetTab.pinState,
                            kind: targetTab.kind, root: newRoot,
                            maximizedPaneId: targetTab.maximizedPaneId, stackedSelections: targetTab.stackedSelections
                        )
                    }
                }

            case "reorder_tab_in_section":
                if let tabId = obj["tab_id"] as? String, let targetIdx = obj["target_index"] as? Int {
                    if let idx = normal.firstIndex(of: tabId) {
                        normal.remove(at: idx)
                        normal.insert(tabId, at: max(0, min(normal.count, targetIdx)))
                    }
                }

            case "select_stacked_pane":
                if let tabId = obj["tab_id"] as? String,
                   let splitId = obj["split_id"] as? String,
                   let paneId = obj["pane_id"] as? String,
                   let tab = tabs[tabId]
                {
                    var sel = tab.stackedSelections
                    sel[splitId] = paneId
                    tabs[tabId] = WorkspaceTab(
                        tabId: tab.tabId, title: tab.title, pinState: tab.pinState, kind: tab.kind,
                        root: tab.root, maximizedPaneId: tab.maximizedPaneId, stackedSelections: sel
                    )
                }

            case "close_workspace":
                closed = true

            default:
                break
            }

            ws = WorkspaceSnapshot(
                workspaceId: ws.workspaceId,
                activeTabId: activeTabId,
                activeFixedEntry: activeFixed,
                focusedPaneId: focusedPaneId,
                activeAudioPaneId: activeAudioPaneId,
                iconOnlyTabs: iconOnly,
                normalTabs: normal,
                unpinnedTabs: unpinned,
                fixedBottom: ws.fixedBottom,
                tabs: tabs,
                closed: closed
            )
            s.revision += 1
            s.snapshot = ws
            return UiSnapshotEnvelope(revision: s.revision, generation: 1, json: try UiJson.encode(ws))
        }

        for fact in emittedFacts {
            factChannel.yield(fact)
        }
        stateChannel.yield(envelope)
        return envelope
    }

    func computeLayoutJson(width: Double, height: Double, chromeJson: String?) throws -> String {
        let chrome: LayoutChrome
        if let chromeJson {
            chrome = try UiJson.decode(LayoutChrome.self, from: chromeJson)
        } else {
            chrome = .net
        }
        let ws = box.withLock { $0.snapshot }
        guard let activeTab = ws.activeTab else {
            let empty = ComputedLayout(
                contentBounds: LayoutRect(x: 0, y: 0, width: width, height: height),
                panes: [:],
                dividers: [],
                degradation: DegradationState()
            )
            return try UiJson.encode(empty)
        }

        let bounds = LayoutRect(x: 0, y: 0, width: max(0, width - chrome.sidebarWidth), height: height)
        var panes: [String: ComputedPaneLayout] = [:]
        var dividers: [ComputedDivider] = []
        var stacked: [StackedSubtree] = []

        Self.solve(
            node: activeTab.root,
            rect: bounds,
            chrome: chrome,
            stackedSelections: activeTab.stackedSelections,
            panes: &panes,
            dividers: &dividers,
            stacked: &stacked
        )

        let degradation = DegradationState(
            anySearchCollapsed: panes.values.contains { $0.degradation.collapsedSearchAndSecondaryTools },
            anyListColumnsCollapsed: panes.values.contains { $0.degradation.collapsedSecondaryListColumns },
            anyAncestorColumnsCollapsed: panes.values.contains { $0.degradation.collapsedDistantAncestorColumns },
            stackedSubtrees: stacked
        )
        let layout = ComputedLayout(contentBounds: bounds, panes: panes, dividers: dividers, degradation: degradation)
        return try UiJson.encode(layout)
    }

    func persistJson() throws -> String { "{}" }
    func lastPersistError() -> String? { nil }
    func close() async throws -> UiCloseReport {
        stateChannel.finish()
        factChannel.finish()
        return UiCloseReport(clean: true, errors: [])
    }

    // Exact Rust layout solver rules (B02): min_view=300, min_media=360, non-destructive stacked degradation!
    private static func minWidth(for node: PaneNode, chrome: LayoutChrome) -> Double {
        switch node {
        case let .leaf(pane):
            switch pane.kind {
            case .view: return chrome.minViewWidth
            case .media: return chrome.minMediaWidth
            }
        case let .split(_, axis, _, first, second):
            let a = minWidth(for: first, chrome: chrome)
            let b = minWidth(for: second, chrome: chrome)
            return axis == .horizontal ? (a + b + chrome.dividerThickness) : max(a, b)
        }
    }

    private static func solve(
        node: PaneNode,
        rect: LayoutRect,
        chrome: LayoutChrome,
        stackedSelections: [String: String],
        panes: inout [String: ComputedPaneLayout],
        dividers: inout [ComputedDivider],
        stacked: inout [StackedSubtree]
    ) {
        switch node {
        case let .leaf(pane):
            let deg = PaneDegradation(
                collapsedSearchAndSecondaryTools: rect.width < chrome.searchCollapseWidth,
                collapsedSecondaryListColumns: rect.width < 494,
                collapsedDistantAncestorColumns: rect.width < chrome.columnAncestorCollapseWidth,
                stackedHidden: false
            )
            panes[pane.paneId] = ComputedPaneLayout(paneId: pane.paneId, frame: rect, contentFrame: rect, degradation: deg)

        case let .split(id, axis, ratio, first, second):
            if axis == .horizontal {
                let minA = minWidth(for: first, chrome: chrome)
                let minB = minWidth(for: second, chrome: chrome)
                let available = rect.width - chrome.dividerThickness
                if available < minA + minB {
                    // Non-destructive narrow stacked degradation (persisted ratio untouched!).
                    let allPanes = first.collectPanes() + second.collectPanes()
                    let ids = allPanes.map(\.paneId)
                    let activeId = stackedSelections[id] ?? ids.first ?? ""
                    stacked.append(StackedSubtree(splitId: id, paneIds: ids, activePaneId: activeId))
                    for p in allPanes {
                        let isHidden = p.paneId != activeId
                        let deg = PaneDegradation(
                            collapsedSearchAndSecondaryTools: rect.width < chrome.searchCollapseWidth,
                            collapsedSecondaryListColumns: rect.width < 494,
                            collapsedDistantAncestorColumns: rect.width < chrome.columnAncestorCollapseWidth,
                            stackedHidden: isHidden
                        )
                        panes[p.paneId] = ComputedPaneLayout(paneId: p.paneId, frame: rect, contentFrame: rect, degradation: deg)
                    }
                    return
                }
                let idealA = (available * ratio).rounded()
                let clampedA = min(available - minB, max(minA, idealA))
                let widthB = available - clampedA
                let rectA = LayoutRect(x: rect.x, y: rect.y, width: clampedA, height: rect.height)
                let divRect = LayoutRect(x: rect.x + clampedA, y: rect.y, width: chrome.dividerThickness, height: rect.height)
                let rectB = LayoutRect(x: rect.x + clampedA + chrome.dividerThickness, y: rect.y, width: widthB, height: rect.height)
                dividers.append(ComputedDivider(splitId: id, axis: .horizontal, frame: divRect))
                solve(node: first, rect: rectA, chrome: chrome, stackedSelections: stackedSelections, panes: &panes, dividers: &dividers, stacked: &stacked)
                solve(node: second, rect: rectB, chrome: chrome, stackedSelections: stackedSelections, panes: &panes, dividers: &dividers, stacked: &stacked)
            } else {
                let available = rect.height - chrome.dividerThickness
                let hA = max(chrome.minPaneHeight, (available * ratio).rounded())
                let hB = max(1, available - hA)
                let rectA = LayoutRect(x: rect.x, y: rect.y, width: rect.width, height: hA)
                let divRect = LayoutRect(x: rect.x, y: rect.y + hA, width: rect.width, height: chrome.dividerThickness)
                let rectB = LayoutRect(x: rect.x, y: rect.y + hA + chrome.dividerThickness, width: rect.width, height: hB)
                dividers.append(ComputedDivider(splitId: id, axis: .vertical, frame: divRect))
                solve(node: first, rect: rectA, chrome: chrome, stackedSelections: stackedSelections, panes: &panes, dividers: &dividers, stacked: &stacked)
                solve(node: second, rect: rectB, chrome: chrome, stackedSelections: stackedSelections, panes: &panes, dividers: &dividers, stacked: &stacked)
            }
        }
    }

    private static func updateMediaPane(in node: PaneNode, paneId: String, mutate: (MediaPaneState) -> MediaPaneState) -> PaneNode {
        switch node {
        case let .leaf(pane):
            if pane.paneId == paneId, case let .media(m) = pane.kind {
                return .leaf(Pane(paneId: pane.paneId, kind: .media(mutate(m))))
            }
            return node
        case let .split(id, axis, ratio, first, second):
            return .split(
                id: id, axis: axis, ratio: ratio,
                first: updateMediaPane(in: first, paneId: paneId, mutate: mutate),
                second: updateMediaPane(in: second, paneId: paneId, mutate: mutate)
            )
        }
    }

    private static func removingPane(from node: PaneNode, paneId: String) -> PaneNode? {
        switch node {
        case let .leaf(pane):
            return pane.paneId == paneId ? nil : node
        case let .split(id, axis, ratio, first, second):
            let l = removingPane(from: first, paneId: paneId)
            let r = removingPane(from: second, paneId: paneId)
            switch (l, r) {
            case let (.some(a), .some(b)): return .split(id: id, axis: axis, ratio: ratio, first: a, second: b)
            case let (.some(a), nil): return a
            case let (nil, .some(b)): return b
            case (nil, nil): return nil
            }
        }
    }

    private static func wrappingPane(
        in node: PaneNode,
        targetPaneId: String,
        movedPane: Pane,
        axis: SplitAxis,
        insertFirst: Bool
    ) -> PaneNode {
        switch node {
        case let .leaf(pane):
            if pane.paneId == targetPaneId {
                let moved = PaneNode.leaf(movedPane)
                return .split(
                    id: "split-drag-\(movedPane.paneId)",
                    axis: axis,
                    ratio: 0.5,
                    first: insertFirst ? moved : node,
                    second: insertFirst ? node : moved
                )
            }
            return node
        case let .split(id, a, ratio, first, second):
            return .split(
                id: id, axis: a, ratio: ratio,
                first: wrappingPane(in: first, targetPaneId: targetPaneId, movedPane: movedPane, axis: axis, insertFirst: insertFirst),
                second: wrappingPane(in: second, targetPaneId: targetPaneId, movedPane: movedPane, axis: axis, insertFirst: insertFirst)
            )
        }
    }
}

/// Deterministic `UiViewDriver` implementing list columns, narrow compact auto-collapse preserving wide prefs,
/// column drilldown + ancestor collapse, and inline search + Esc restore.
private final class ContractViewDriver: UiViewDriver, @unchecked Sendable {
    struct State {
        var revision: UInt64 = 1
        var snapshot: ViewSnapshot
        var persistedWideColumns: [ListColumnSpec]
        var preSearchSelection: String?
        var preSearchAnchor: ViewAnchor?
        var preSearchLayout: ViewLayout = .list
        var receivedIntents: [String] = []
    }

    private let box: LockedBox<State>
    private let stateChannel = StreamChannel<UiSnapshotEnvelope>()
    private let factChannel = StreamChannel<UiFactEvent>()

    init(initial: ViewSnapshot) {
        self.box = LockedBox(State(
            revision: 1,
            snapshot: initial,
            persistedWideColumns: initial.listColumns.visibleColumns
        ))
    }

    var persistedWideColumns: [ListColumnSpec] {
        box.withLock { $0.persistedWideColumns }
    }

    var receivedIntents: [String] {
        box.withLock { $0.receivedIntents }
    }

    func pushCustomSnapshot(_ transform: (ViewSnapshot) -> ViewSnapshot) throws {
        let env: UiSnapshotEnvelope = try box.withLock { s in
            s.revision += 1
            s.snapshot = transform(s.snapshot)
            return UiSnapshotEnvelope(revision: s.revision, generation: s.snapshot.generation, json: try UiJson.encode(s.snapshot))
        }
        stateChannel.yield(env)
    }

    func snapshot() throws -> UiSnapshotEnvelope {
        try box.withLock { s in
            UiSnapshotEnvelope(revision: s.revision, generation: s.snapshot.generation, json: try UiJson.encode(s.snapshot))
        }
    }

    func states() -> UniFfiStream<UiSnapshotEnvelope> { stateChannel.stream() }
    func facts() -> UniFfiStream<UiFactEvent> { factChannel.stream() }

    func dispatchJson(intentJson: String) async throws -> UiSnapshotEnvelope {
        let obj = try JSONSerialization.jsonObject(with: Data(intentJson.utf8)) as? [String: Any] ?? [:]
        let kind = obj["kind"] as? String ?? ""

        let env: UiSnapshotEnvelope = try box.withLock { s in
            s.receivedIntents.append(kind)
            var snap = s.snapshot
            var cols = snap.listColumns
            var search = snap.search
            var layout = snap.layout
            var selection = snap.selection
            var anchor = snap.anchor
            var phase = snap.phase
            var colNav = snap.columnNavigator

            switch kind {
            case "set_available_width":
                if let width = obj["width"] as? Double {
                    let isCompact = width < cols.minWideWidth
                    cols = ListColumnsLayoutSnapshot(
                        isCompact: isCompact,
                        showStickyHeader: !isCompact,
                        availableWidth: width,
                        minWideWidth: cols.minWideWidth,
                        visibleColumns: isCompact ? Array(s.persistedWideColumns.prefix(1)) : s.persistedWideColumns,
                        overflowToInspector: isCompact ? Array(s.persistedWideColumns.dropFirst().map(\.fieldKey)) : []
                    )
                    if let nav = colNav {
                        let collapsed = width < 560 && nav.columns.count > 2
                            ? Array(nav.columns.dropLast(2).map(\.title))
                            : []
                        let visibleIdx = width < 560 && nav.columns.count > 2
                            ? Array(nav.columns.suffix(2).map(\.columnIndex))
                            : nav.columns.map(\.columnIndex)
                        colNav = ColumnNavigatorSnapshot(
                            breadcrumbCollapsedAncestors: collapsed,
                            visibleColumnIndices: visibleIdx,
                            columns: nav.columns,
                            inspectorFile: nav.inspectorFile
                        )
                    }
                }

            case "resize_list_column":
                if let key = obj["field_key"] as? String, let w = obj["width"] as? Double {
                    s.persistedWideColumns = s.persistedWideColumns.map { c in
                        c.fieldKey == key
                            ? ListColumnSpec(fieldKey: c.fieldKey, label: c.label, width: max(c.minWidth, w), minWidth: c.minWidth, sortable: c.sortable, compactPriority: c.compactPriority)
                            : c
                    }
                    if !cols.isCompact {
                        cols = ListColumnsLayoutSnapshot(
                            isCompact: false, showStickyHeader: true,
                            availableWidth: cols.availableWidth, minWideWidth: cols.minWideWidth,
                            visibleColumns: s.persistedWideColumns, overflowToInspector: []
                        )
                    }
                }

            case "reorder_list_column":
                if let from = obj["from_index"] as? Int, let to = obj["to_index"] as? Int,
                   s.persistedWideColumns.indices.contains(from), s.persistedWideColumns.indices.contains(to)
                {
                    let moved = s.persistedWideColumns.remove(at: from)
                    s.persistedWideColumns.insert(moved, at: to)
                    if !cols.isCompact {
                        cols = ListColumnsLayoutSnapshot(
                            isCompact: false, showStickyHeader: true,
                            availableWidth: cols.availableWidth, minWideWidth: cols.minWideWidth,
                            visibleColumns: s.persistedWideColumns, overflowToInspector: []
                        )
                    }
                }

            case "set_layout":
                if let raw = obj["layout"] as? String, let next = ViewLayout(rawValue: raw) {
                    layout = next
                }

            case "select":
                selection = obj["row_id"] as? String
                if let sel = selection {
                    anchor = ViewAnchor(rowId: sel, lastKnownKeys: nil)
                }

            case "enter_search":
                if !search.isActive && !search.inputExpanded {
                    s.preSearchSelection = selection
                    s.preSearchAnchor = anchor
                    s.preSearchLayout = layout
                }
                search = SearchUiState(isActive: search.isActive, inputExpanded: true, queryText: search.queryText, readiness: search.readiness, restoreContext: nil)

            case "update_search_text":
                let text = obj["text"] as? String ?? ""
                search = SearchUiState(isActive: !text.isEmpty, inputExpanded: true, queryText: text, readiness: search.readiness, restoreContext: nil)
                if text == "__no_hits__" {
                    phase = .empty
                }

            case "exit_search":
                search = SearchUiState(isActive: false, inputExpanded: false, queryText: "", readiness: .ready, restoreContext: nil)
                selection = s.preSearchSelection
                anchor = s.preSearchAnchor
                layout = s.preSearchLayout
                phase = .ready

            case "column_select_entry":
                if let colIdx = obj["column_index"] as? Int, let rowId = obj["row_id"] as? String, let nav = colNav {
                    var colsArr = Array(nav.columns.prefix(colIdx + 1))
                    if let last = colsArr.last {
                        colsArr[colIdx] = ColumnState(
                            columnIndex: last.columnIndex, title: last.title, path: last.path,
                            rows: last.rows, selection: rowId
                        )
                    }
                    let nextIdx = colIdx + 1
                    colsArr.append(ColumnState(
                        columnIndex: nextIdx,
                        title: "Folder-\(rowId)",
                        path: (colsArr.last?.path ?? []) + [rowId],
                        rows: [ViewRow(rowId: "child-\(nextIdx)", binding: RowBinding(isDirectory: true), title: "Child \(nextIdx)")]
                    ))
                    let narrow = cols.availableWidth < 560 && colsArr.count > 2
                    colNav = ColumnNavigatorSnapshot(
                        breadcrumbCollapsedAncestors: narrow ? Array(colsArr.dropLast(2).map(\.title)) : [],
                        visibleColumnIndices: narrow ? Array(colsArr.suffix(2).map(\.columnIndex)) : colsArr.map(\.columnIndex),
                        columns: colsArr,
                        inspectorFile: nil
                    )
                }

            case "column_back":
                if let nav = colNav, nav.columns.count > 1 {
                    let colsArr = Array(nav.columns.dropLast())
                    colNav = ColumnNavigatorSnapshot(
                        breadcrumbCollapsedAncestors: [],
                        visibleColumnIndices: colsArr.map(\.columnIndex),
                        columns: colsArr,
                        inspectorFile: nil
                    )
                }

            default:
                break
            }

            snap = ViewSnapshot(
                sessionId: snap.sessionId, viewId: snap.viewId, title: snap.title, sourceKind: snap.sourceKind,
                generation: snap.generation, revision: s.revision + 1, readVersion: snap.readVersion,
                phase: phase, capabilities: snap.capabilities, layout: layout,
                sections: snap.sections, rows: snap.rows, selection: selection, anchor: anchor,
                hasPrevious: snap.hasPrevious, hasNext: snap.hasNext,
                residentPageCount: snap.residentPageCount, totalRows: snap.totalRows,
                pendingActions: snap.pendingActions, refreshNotice: snap.refreshNotice,
                search: search, columnNavigator: colNav, listColumns: cols,
                resolvedMedia: snap.resolvedMedia, mediaError: snap.mediaError
            )
            s.revision += 1
            s.snapshot = snap
            return UiSnapshotEnvelope(revision: s.revision, generation: snap.generation, json: try UiJson.encode(snap))
        }
        stateChannel.yield(env)
        return env
    }

    func close() async throws -> UiCloseReport {
        stateChannel.finish()
        factChannel.finish()
        return UiCloseReport(clean: true, errors: [])
    }
}

private final class ContractInspectorDriver: UiInspectorDriver, @unchecked Sendable {
    private let box: LockedBox<(UInt64, InspectorSnapshot)>
    private let stateChannel = StreamChannel<UiSnapshotEnvelope>()
    private let factChannel = StreamChannel<UiFactEvent>()

    init(initial: InspectorSnapshot = .init()) {
        self.box = LockedBox((1, initial))
    }

    func setSnapshot(_ next: InspectorSnapshot) throws {
        let env: UiSnapshotEnvelope = try box.withLock { pair in
            pair.0 += 1
            pair.1 = next
            return UiSnapshotEnvelope(revision: pair.0, generation: next.generation, json: try UiJson.encode(next))
        }
        stateChannel.yield(env)
    }

    func snapshot() throws -> UiSnapshotEnvelope {
        try box.withLock { pair in
            UiSnapshotEnvelope(revision: pair.0, generation: pair.1.generation, json: try UiJson.encode(pair.1))
        }
    }

    func states() -> UniFfiStream<UiSnapshotEnvelope> { stateChannel.stream() }
    func facts() -> UniFfiStream<UiFactEvent> { factChannel.stream() }

    func dispatchJson(intentJson: String) async throws -> UiSnapshotEnvelope {
        let obj = try JSONSerialization.jsonObject(with: Data(intentJson.utf8)) as? [String: Any] ?? [:]
        let kind = obj["kind"] as? String ?? ""

        let env: UiSnapshotEnvelope = try box.withLock { pair in
            var cur = pair.1
            switch kind {
            case "select_disambiguated_work":
                if let workId = obj["work_id"] as? String,
                   let detail = cur.detail,
                   case let .ambiguousMultiWork(fileId, candidates, _) = detail.disambiguation,
                   let matched = candidates.first(where: { $0.workId == workId })
                {
                    let newDetail = InspectorDetail(
                        title: detail.title, sourceProvider: detail.sourceProvider, mediaCount: detail.mediaCount,
                        rating100: matched.rating100, lockedFields: detail.lockedFields, fields: detail.fields,
                        relations: detail.relations, members: detail.members,
                        disambiguation: .ambiguousMultiWork(fileId: fileId, candidates: candidates, chosenWorkId: workId),
                        expectedVersion: detail.expectedVersion
                    )
                    cur = InspectorSnapshot(
                        generation: cur.generation + 1, phase: .ready, target: cur.target, detail: newDetail,
                        canPreview: cur.canPreview, canRate: true, ratingDisabledReason: nil
                    )
                }

            case "work_rating_updated":
                if let workId = obj["work_id"] as? String, let detail = cur.detail {
                    let newRating = obj["new_rating100"] as? Int64
                    let newVerData = obj["new_version"].flatMap { try? JSONSerialization.data(withJSONObject: $0) }
                    let newVer = newVerData.flatMap { try? JSONDecoder().decode(ItemVersion.self, from: $0) }
                    if detail.disambiguation.resolvedWorkId == workId || cur.target?.workId == workId {
                        let updated = InspectorDetail(
                            title: detail.title, sourceProvider: detail.sourceProvider, mediaCount: detail.mediaCount,
                            rating100: newRating, lockedFields: detail.lockedFields, fields: detail.fields,
                            relations: detail.relations, members: detail.members,
                            disambiguation: detail.disambiguation,
                            expectedVersion: newVer ?? detail.expectedVersion
                        )
                        cur = InspectorSnapshot(
                            generation: cur.generation + 1, phase: cur.phase, target: cur.target, detail: updated,
                            canPreview: cur.canPreview, canRate: cur.canRate, ratingDisabledReason: cur.ratingDisabledReason
                        )
                    }
                }

            default:
                break
            }
            pair.0 += 1
            pair.1 = cur
            return UiSnapshotEnvelope(revision: pair.0, generation: cur.generation, json: try UiJson.encode(cur))
        }
        stateChannel.yield(env)
        return env
    }

    func close() async throws -> UiCloseReport {
        stateChannel.finish()
        factChannel.finish()
        return UiCloseReport(clean: true, errors: [])
    }
}

private final class ContractActionCenterDriver: UiActionCenterDriver, @unchecked Sendable {
    struct State {
        var revision: UInt64 = 1
        var snapshot: ActionCenterSnapshot = .init()
        var dispatchedRateCount: Int = 0
        var lastUndoVersion: ItemVersion?
    }

    private let box = LockedBox(State())
    private let stateChannel = StreamChannel<UiSnapshotEnvelope>()
    private let factChannel = StreamChannel<UiFactEvent>()

    var dispatchedRateCount: Int { box.withLock { $0.dispatchedRateCount } }
    var lastUndoVersion: ItemVersion? { box.withLock { $0.lastUndoVersion } }

    func snapshot() throws -> UiSnapshotEnvelope {
        try box.withLock { s in
            UiSnapshotEnvelope(revision: s.revision, generation: 1, json: try UiJson.encode(s.snapshot))
        }
    }
    func states() -> UniFfiStream<UiSnapshotEnvelope> { stateChannel.stream() }
    func facts() -> UniFfiStream<UiFactEvent> { factChannel.stream() }

    func dispatchJson(intentJson: String) async throws -> UiSnapshotEnvelope {
        let obj = try JSONSerialization.jsonObject(with: Data(intentJson.utf8)) as? [String: Any] ?? [:]
        let kind = obj["kind"] as? String ?? ""
        var factsToEmit: [UiFactEvent] = []

        let env: UiSnapshotEnvelope = try box.withLock { s in
            switch kind {
            case "rate_work":
                s.dispatchedRateCount += 1
                let cmdId = obj["command_id"] as? String ?? "cmd"
                let workId = obj["work_id"] as? String ?? ""
                let prevRating = obj["previous_rating100"] as? Int64
                let inputObj = obj["input"] as? [String: Any] ?? [:]
                let newRating: Int64?
                if (inputObj["kind"] as? String) == "stars", let stars = inputObj["stars"] as? Int {
                    newRating = Int64(stars * 20)
                } else {
                    newRating = nil
                }
                let confirmedVer: ItemVersion = [ItemPeerVersion(peerId: "18446744073709551615", counter: UInt32(s.dispatchedRateCount))]
                let undo = UndoToken(
                    workId: workId,
                    restoreRating100: prevRating,
                    confirmedVersion: confirmedVer,
                    originalCommandId: cmdId,
                    retainPlayback: true
                )
                s.snapshot = ActionCenterSnapshot(latestUndo: undo)
                let verJson = try UiJson.encode(confirmedVer)
                let newRatingJson = newRating.map { "\($0)" } ?? "null"
                let prevJson = prevRating.map { "\($0)" } ?? "null"
                factsToEmit.append(UiFactEvent(
                    kind: "work_rating_committed",
                    json: #"{"command_id":"\#(cmdId)","work_id":"\#(workId)","previous_rating100":\#(prevJson),"new_rating100":\#(newRatingJson),"confirmed_version":\#(verJson),"retain_playback":true}"#
                ))

            case "dispatch_undo":
                let cmdId = obj["new_command_id"] as? String ?? "cmd-undo"
                if let tokenDict = obj["undo_token"],
                   let data = try? JSONSerialization.data(withJSONObject: tokenDict),
                   let token = try? JSONDecoder().decode(UndoToken.self, from: data)
                {
                    s.lastUndoVersion = token.confirmedVersion
                    s.snapshot = ActionCenterSnapshot(latestUndo: nil)
                    let restoreJson = token.restoreRating100.map { "\($0)" } ?? "null"
                    let verJson = try UiJson.encode(token.confirmedVersion)
                    factsToEmit.append(UiFactEvent(
                        kind: "work_rating_committed",
                        json: #"{"command_id":"\#(cmdId)","work_id":"\#(token.workId)","previous_rating100":null,"new_rating100":\#(restoreJson),"confirmed_version":\#(verJson),"retain_playback":true}"#
                    ))
                }

            default:
                break
            }
            s.revision += 1
            return UiSnapshotEnvelope(revision: s.revision, generation: 1, json: try UiJson.encode(s.snapshot))
        }

        stateChannel.yield(env)
        for f in factsToEmit { factChannel.yield(f) }
        return env
    }

    func close() async throws -> UiCloseReport {
        stateChannel.finish()
        factChannel.finish()
        return UiCloseReport(clean: true, errors: [])
    }
}

/// Deterministic `UiMediaStageDriver` executing the exact 3-phase close drain protocol:
/// `stop_audio` (task 1) -> `release_surfaces` (task 2) -> `await_backend_close` (task 3) -> `closed`.
private final class ContractMediaStageDriver: UiMediaStageDriver, @unchecked Sendable {
    struct State {
        var revision: UInt64 = 1
        var snapshot: MediaStageSnapshot
        var completedReplies: [String] = []
    }

    let paneId: String
    private let box: LockedBox<State>
    private let stateChannel = StreamChannel<UiSnapshotEnvelope>()
    private let factChannel = StreamChannel<UiFactEvent>()

    init(paneId: String) {
        self.paneId = paneId
        self.box = LockedBox(State(revision: 1, snapshot: MediaStageSnapshot(paneId: paneId)))
    }

    var completedReplies: [String] { box.withLock { $0.completedReplies } }

    func snapshot() throws -> UiSnapshotEnvelope {
        try box.withLock { s in
            UiSnapshotEnvelope(revision: s.revision, generation: s.snapshot.mediaGeneration, json: try UiJson.encode(s.snapshot))
        }
    }
    func states() -> UniFfiStream<UiSnapshotEnvelope> { stateChannel.stream() }
    func facts() -> UniFfiStream<UiFactEvent> { factChannel.stream() }
    func activeMedia() -> TroveLibraryMedia? { nil }

    func pendingWorkJson() throws -> String {
        try box.withLock { try UiJson.encode($0.snapshot.pendingWork) }
    }

    func dispatchJson(intentJson: String) async throws -> UiSnapshotEnvelope {
        let obj = try JSONSerialization.jsonObject(with: Data(intentJson.utf8)) as? [String: Any] ?? [:]
        let kind = obj["kind"] as? String ?? ""

        let env: UiSnapshotEnvelope = try box.withLock { s in
            var cur = s.snapshot
            switch kind {
            case "set_user_muted":
                let muted = obj["muted"] as? Bool ?? false
                cur = MediaStageSnapshot(
                    paneId: cur.paneId, mediaGeneration: cur.mediaGeneration, currentTarget: cur.currentTarget,
                    playbackState: cur.playbackState, playbackIntent: cur.playbackIntent,
                    positionMs: cur.positionMs, durationMs: cur.durationMs,
                    volume: cur.volume, userMuted: muted, closePhase: cur.closePhase, pendingWork: cur.pendingWork
                )
            case "toggle_play_pause":
                let nextPlaying = cur.playbackIntent != .playing
                cur = MediaStageSnapshot(
                    paneId: cur.paneId, mediaGeneration: cur.mediaGeneration, currentTarget: cur.currentTarget,
                    playbackState: nextPlaying ? .playing : .paused,
                    playbackIntent: nextPlaying ? .playing : .paused,
                    positionMs: cur.positionMs, durationMs: cur.durationMs,
                    volume: cur.volume, userMuted: cur.userMuted, closePhase: cur.closePhase, pendingWork: cur.pendingWork
                )
            case "close":
                if case .idle = cur.closePhase {
                    let work = PendingMediaStageWork(taskId: 101, work: .stopAudio(paneId: paneId, mediaGeneration: cur.mediaGeneration))
                    cur = MediaStageSnapshot(
                        paneId: cur.paneId, mediaGeneration: cur.mediaGeneration, currentTarget: cur.currentTarget,
                        playbackState: .paused, playbackIntent: .paused,
                        positionMs: cur.positionMs, durationMs: cur.durationMs,
                        volume: cur.volume, userMuted: cur.userMuted,
                        closePhase: .stoppingAudio, pendingWork: [work]
                    )
                }
            default:
                break
            }
            s.revision += 1
            s.snapshot = cur
            return UiSnapshotEnvelope(revision: s.revision, generation: cur.mediaGeneration, json: try UiJson.encode(cur))
        }
        stateChannel.yield(env)
        return env
    }

    func completeWorkJson(taskId: UInt64, replyJson: String) async throws -> UiSnapshotEnvelope {
        let obj = try JSONSerialization.jsonObject(with: Data(replyJson.utf8)) as? [String: Any] ?? [:]
        let kind = obj["kind"] as? String ?? ""

        let env: UiSnapshotEnvelope = try box.withLock { s in
            s.completedReplies.append(kind)
            var cur = s.snapshot
            switch kind {
            case "audio_stopped":
                let nextWork = PendingMediaStageWork(taskId: 102, work: .releaseSurfaces(paneId: paneId))
                cur = MediaStageSnapshot(
                    paneId: cur.paneId, mediaGeneration: cur.mediaGeneration, currentTarget: cur.currentTarget,
                    playbackState: .paused, playbackIntent: .paused,
                    closePhase: .releasingSurfaces, pendingWork: [nextWork]
                )
            case "surfaces_released":
                let nextWork = PendingMediaStageWork(taskId: 103, work: .awaitBackendClose(paneId: paneId))
                cur = MediaStageSnapshot(
                    paneId: cur.paneId, mediaGeneration: cur.mediaGeneration, currentTarget: cur.currentTarget,
                    playbackState: .paused, playbackIntent: .paused,
                    closePhase: .awaitingBackendAck, pendingWork: [nextWork]
                )
            case "backend_closed":
                let report = MediaStageCloseReport(paneId: paneId, readErrors: [], backendErrors: [], cleanupErrors: [], coalescedCloseRequests: 0)
                cur = MediaStageSnapshot(
                    paneId: cur.paneId, mediaGeneration: cur.mediaGeneration, currentTarget: cur.currentTarget,
                    playbackState: .paused, playbackIntent: .paused,
                    closePhase: .closed(report: report), pendingWork: []
                )
            default:
                break
            }
            s.revision += 1
            s.snapshot = cur
            return UiSnapshotEnvelope(revision: s.revision, generation: cur.mediaGeneration, json: try UiJson.encode(cur))
        }
        stateChannel.yield(env)
        return env
    }

    func close() async throws -> UiCloseReport {
        stateChannel.finish()
        factChannel.finish()
        return UiCloseReport(clean: true, errors: [])
    }
}

private final class ContractThumbnailsDriver: UiThumbnailsDriver, @unchecked Sendable {
    private let stateChannel = StreamChannel<UiSnapshotEnvelope>()
    private let factChannel = StreamChannel<UiFactEvent>()
    func snapshot() throws -> UiSnapshotEnvelope {
        let json = #"{"viewport_id":"v","generation":1,"budget":{"max_active_players":2,"max_concurrent_decodes":4,"max_visible_output_leases":32,"max_decoded_pixel_bytes":67108864,"max_cache_bytes":268435456,"cache_low_watermark_bytes":134217728},"active_players":0,"visible_keys":[],"prefetch_keys":[],"ready_leases":[],"in_flight_visible":0,"in_flight_prefetch":0,"decoded_pixel_bytes":0,"cache_bytes":0,"cancelled_obsolete_count":0,"late_discarded_count":0,"closed":false,"pending_work":[]}"#
        return UiSnapshotEnvelope(revision: 1, generation: 1, json: json)
    }
    func states() -> UniFfiStream<UiSnapshotEnvelope> { stateChannel.stream() }
    func facts() -> UniFfiStream<UiFactEvent> { factChannel.stream() }
    func dispatchJson(intentJson: String) async throws -> UiSnapshotEnvelope { try snapshot() }
    func pendingWorkJson() throws -> String { "[]" }
    func completeWorkJson(taskId: UInt64, replyJson: String) async throws -> UiSnapshotEnvelope { try snapshot() }
    func close() async throws -> UiCloseReport { stateChannel.finish(); factChannel.finish(); return UiCloseReport(clean: true, errors: []) }
}

private final class ContractConnectionDriver: UiConnectionDriver, @unchecked Sendable {
    private let stateChannel = StreamChannel<UiSnapshotEnvelope>()
    private let factChannel = StreamChannel<UiFactEvent>()
    func snapshot() throws -> UiSnapshotEnvelope {
        UiSnapshotEnvelope(revision: 1, generation: 1, json: try UiJson.encode(ConnectionSnapshot()))
    }
    func states() -> UniFfiStream<UiSnapshotEnvelope> { stateChannel.stream() }
    func facts() -> UniFfiStream<UiFactEvent> { factChannel.stream() }
    func dispatchJson(intentJson: String) async throws -> UiSnapshotEnvelope { try snapshot() }
    func close() async throws -> UiCloseReport { stateChannel.finish(); factChannel.finish(); return UiCloseReport(clean: true, errors: []) }
}

private final class ContractAppDriver: UiAppDriver, @unchecked Sendable {
    let workspace: ContractWorkspaceDriver
    let actionCenter = ContractActionCenterDriver()
    let connection = ContractConnectionDriver()
    let thumbnails = ContractThumbnailsDriver()
    let viewDrivers: LockedBox<[String: ContractViewDriver]>
    let inspectorDrivers = LockedBox<[ContractInspectorDriver]>([])
    let mediaDrivers = LockedBox<[String: ContractMediaStageDriver]>([:])

    init(workspace: ContractWorkspaceDriver, views: [String: ContractViewDriver] = [:]) {
        self.workspace = workspace
        self.viewDrivers = LockedBox(views)
    }

    func openWorkspaceDriver(persistedJson: String?, storePath: String?) throws -> any UiWorkspaceDriver { workspace }
    func openActionCenterDriver() throws -> any UiActionCenterDriver { actionCenter }
    func openConnectionDriver() throws -> any UiConnectionDriver { connection }
    func openThumbnailsDriver() throws -> any UiThumbnailsDriver { thumbnails }

    func openViewDriver(sessionId: String, viewId: String, specJson: String?) async throws -> any UiViewDriver {
        viewDrivers.withLock { map in
            if let existing = map[sessionId] { return existing }
            let created = ContractViewDriver(initial: ViewSnapshot(sessionId: sessionId, viewId: viewId, title: viewId))
            map[sessionId] = created
            return created
        }
    }

    func openInspectorDriver() throws -> any UiInspectorDriver {
        inspectorDrivers.withLock { list in
            let driver = ContractInspectorDriver()
            list.append(driver)
            return driver
        }
    }

    func openMediaStageDriver(paneId: String) throws -> any UiMediaStageDriver {
        mediaDrivers.withLock { map in
            if let existing = map[paneId] { return existing }
            let created = ContractMediaStageDriver(paneId: paneId)
            map[paneId] = created
            return created
        }
    }

    func listViewsJson() async throws -> String {
        try UiJson.encode(ViewListEnvelope())
    }
    func searchReadinessJson() async throws -> String { #"{"phase":"ready"}"# }
    func close() async throws -> UiCloseReport { UiCloseReport(clean: true, errors: []) }
}

// MARK: - Pure UIKit Workspace & Media Stage Contract Tests

@MainActor
final class WorkspaceUIKitContracts: XCTestCase {
    private var window: UIWindow?
    private var host: UiHostController?
    private var tempURLs: [URL] = []

    override func tearDown() async throws {
        if let host {
            _ = await host.closeAll()
        }
        for url in tempURLs {
            try? FileManager.default.removeItem(at: url)
        }
        tempURLs.removeAll()
        window?.isHidden = true
        window?.rootViewController = nil
        window = nil
        host = nil
    }

    private func mountInWindow(_ controller: UIViewController, size: CGSize) throws -> UIWindow {
        let scene = try XCTUnwrap(UIApplication.shared.connectedScenes.compactMap { $0 as? UIWindowScene }.first)
        let window = UIWindow(windowScene: scene)
        window.frame = CGRect(origin: .zero, size: size)
        window.rootViewController = controller
        window.makeKeyAndVisible()
        controller.view.frame = CGRect(origin: .zero, size: size)
        controller.view.setNeedsLayout()
        controller.view.layoutIfNeeded()
        self.window = window
        return window
    }

    private func makeSplitWorkspace(
        ratio: Double = 0.35,
        mediaPaneCount: Int = 1
    ) -> WorkspaceSnapshot {
        let viewPane = Pane(
            paneId: "pane-view-1",
            kind: .view(ViewPaneState(
                sessionId: "sess-view-1",
                context: ViewPaneContext(viewId: "recent_imports", layout: .list)
            ))
        )
        let media1 = Pane(
            paneId: "pane-media-1",
            kind: .media(MediaPaneState(
                binding: nil, positionMs: 0, isPlaying: false, wasPlayingBeforeLeave: false,
                playerPinned: false, volume: 0.8, userMuted: false
            ))
        )
        let root: PaneNode
        if mediaPaneCount >= 2 {
            let media2 = Pane(
                paneId: "pane-media-2",
                kind: .media(MediaPaneState(
                    binding: nil, positionMs: 0, isPlaying: false, wasPlayingBeforeLeave: false,
                    playerPinned: false, volume: 0.75, userMuted: false
                ))
            )
            root = .split(
                id: "split-root",
                axis: .horizontal,
                ratio: ratio,
                first: .leaf(viewPane),
                second: .split(id: "split-media", axis: .vertical, ratio: 0.5, first: .leaf(media1), second: .leaf(media2))
            )
        } else {
            root = .split(
                id: "split-root",
                axis: .horizontal,
                ratio: ratio,
                first: .leaf(viewPane),
                second: .leaf(media1)
            )
        }

        let tab = WorkspaceTab(
            tabId: "tab-main",
            title: "Recent Imports",
            pinState: .normal,
            kind: .independent(viewId: "recent_imports"),
            root: root
        )
        return WorkspaceSnapshot(
            workspaceId: "ws-test",
            activeTabId: "tab-main",
            activeFixedEntry: nil,
            focusedPaneId: "pane-view-1",
            activeAudioPaneId: "pane-media-1",
            iconOnlyTabs: [],
            normalTabs: ["tab-main"],
            unpinnedTabs: [],
            fixedBottom: [
                FixedBottomEntry(kind: .routes, title: "Routes", jobsBadge: nil),
                FixedBottomEntry(kind: .jobs, title: "Jobs", jobsBadge: JobsBadge(activeCount: 2, hasError: false)),
            ],
            tabs: ["tab-main": tab],
            closed: false
        )
    }

    // MARK: A01 + A08: Compact List Density (>= 14 rows at 1024x600), Sticky Header Drag Never Sorts, Narrow Auto-Collapse

    func testCompactListDensityAndStickyHeaderDragNeverTriggersSortAndNarrowAutoCollapse() async throws {
        let wideCols = [
            ListColumnSpec(fieldKey: "title", label: "Title", width: 260, minWidth: 160, sortable: true, compactPriority: 0),
            ListColumnSpec(fieldKey: "author", label: "Author", width: 150, minWidth: 100, sortable: true, compactPriority: 1),
            ListColumnSpec(fieldKey: "rating", label: "Rating", width: 110, minWidth: 80, sortable: true, compactPriority: 2),
        ]
        let rows = (1...40).map { i in
            ViewRow(
                rowId: "row-\(i)",
                workId: "work-\(i)",
                title: "Work Title \(i)",
                subtitle: "Author \(i)",
                fields: [
                    RowFieldValue(key: "author", format: .text, value: .text("Author \(i)")),
                    RowFieldValue(key: "rating", format: .rating, value: .rating100(80)),
                ]
            )
        }
        let viewSnap = ViewSnapshot(
            sessionId: "sess-view-1",
            viewId: "recent_imports",
            title: "Recent Imports",
            layout: .list,
            rows: rows,
            totalRows: UInt64(rows.count),
            listColumns: ListColumnsLayoutSnapshot(
                isCompact: false, showStickyHeader: true, availableWidth: 950, minWideWidth: 494,
                visibleColumns: wideCols, overflowToInspector: []
            )
        )

        let viewPane = Pane(
            paneId: "pane-view-1",
            kind: .view(ViewPaneState(sessionId: "sess-view-1", context: ViewPaneContext(viewId: "recent_imports", layout: .list)))
        )
        let ws = WorkspaceSnapshot(
            workspaceId: "ws-list",
            activeTabId: "tab-1",
            activeFixedEntry: nil,
            focusedPaneId: "pane-view-1",
            activeAudioPaneId: nil,
            iconOnlyTabs: [],
            normalTabs: ["tab-1"],
            unpinnedTabs: [],
            fixedBottom: [],
            tabs: ["tab-1": WorkspaceTab(tabId: "tab-1", title: "Recent", pinState: .normal, kind: .independent(viewId: "recent_imports"), root: .leaf(viewPane))],
            closed: false
        )

        let viewDriver = ContractViewDriver(initial: viewSnap)
        let appDriver = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: ws), views: ["sess-view-1": viewDriver])
        let host = try UiHostController(appDriver: appDriver)
        self.host = host

        let root = WorkspaceRootViewController(host: host, layoutChrome: .zeroDividerNet)
        root.sidebarController.setWidthMode(.compactIcons)
        _ = try mountInWindow(root, size: CGSize(width: 1024, height: 600))

        try await eventually {
            root.paneTreeController.viewPaneController(for: "pane-view-1")?.currentSnapshot?.rows.count == 40
        }
        let vp = try XCTUnwrap(root.paneTreeController.viewPaneController(for: "pane-view-1"))
        vp.view.setNeedsLayout()
        vp.view.layoutIfNeeded()
        vp.compactListCollectionView.layoutIfNeeded()

        // A01: row height <= 36pt and >= 14 rows visible simultaneously at 1024x600!
        XCTAssertLessThanOrEqual(ViewPaneViewController.compactListRowHeight, 36.0)
        let visibleCount = vp.compactListCollectionView.visibleCells.count
        XCTAssertGreaterThanOrEqual(visibleCount, 14, "Compact List must display >= 14 rows simultaneously at 1024x600 (got \(visibleCount))")

        // A08: Sticky header tap sorts; drag-resize and drag-reorder NEVER trigger sort!
        XCTAssertFalse(vp.stickyListHeader.isHidden)
        vp.stickyListHeader.simulateTapColumn(at: 0)
        XCTAssertEqual(vp.headerSortTriggerCount, 1)
        XCTAssertEqual(vp.lastSortedFieldKey, "title")

        vp.stickyListHeader.simulateDragResizeColumn(at: 1, deltaWidth: 40)
        try await eventually { viewDriver.persistedWideColumns[1].width == 190 }
        XCTAssertEqual(vp.headerSortTriggerCount, 1, "Drag-resize must NEVER trigger column sort")

        vp.stickyListHeader.simulateDragReorderColumn(from: 1, to: 2)
        try await eventually { viewDriver.persistedWideColumns.map(\.fieldKey) == ["title", "rating", "author"] }
        XCTAssertEqual(vp.headerSortTriggerCount, 1, "Drag-reorder must NEVER trigger column sort")

        // Narrow auto-collapse (< 494pt) hides sticky header WITHOUT mutating persisted wide column order/widths!
        _ = await host.dispatchView(sessionId: "sess-view-1", .setAvailableWidth(width: 340))
        try await eventually { vp.currentSnapshot?.listColumns.isCompact == true }
        XCTAssertTrue(vp.stickyListHeader.isHidden)
        XCTAssertEqual(viewDriver.persistedWideColumns.map(\.fieldKey), ["title", "rating", "author"])
        XCTAssertEqual(viewDriver.persistedWideColumns.first(where: { $0.fieldKey == "author" })?.width, 190)

        // Widening restores exact persisted wide columns!
        _ = await host.dispatchView(sessionId: "sess-view-1", .setAvailableWidth(width: 900))
        try await eventually { vp.currentSnapshot?.listColumns.isCompact == false }
        XCTAssertFalse(vp.stickyListHeader.isHidden)
        XCTAssertEqual(vp.currentSnapshot?.listColumns.visibleColumns.map(\.fieldKey), ["title", "rating", "author"])
    }

    // MARK: A02: Column Multi-Level Drilldown & Narrow Ancestor Collapse

    func testColumnDrilldownAndNarrowAncestorCollapse() async throws {
        let initialColumns = ColumnNavigatorSnapshot(
            breadcrumbCollapsedAncestors: [],
            visibleColumnIndices: [0],
            columns: [
                ColumnState(columnIndex: 0, title: "Root", path: [], rows: [
                    ViewRow(rowId: "dir-a", binding: RowBinding(isDirectory: true), title: "Series A"),
                ]),
            ],
            inspectorFile: nil
        )
        let viewSnap = ViewSnapshot(
            sessionId: "sess-col",
            viewId: "native",
            title: "Native",
            sourceKind: .directory,
            layout: .column,
            columnNavigator: initialColumns
        )
        let pane = Pane(paneId: "pane-col", kind: .view(ViewPaneState(sessionId: "sess-col", context: ViewPaneContext(viewId: "native", layout: .column))))
        let ws = WorkspaceSnapshot(
            workspaceId: "ws-col", activeTabId: "tab-col", activeFixedEntry: nil, focusedPaneId: "pane-col",
            activeAudioPaneId: nil, iconOnlyTabs: [], normalTabs: ["tab-col"], unpinnedTabs: [], fixedBottom: [],
            tabs: ["tab-col": WorkspaceTab(tabId: "tab-col", title: "Native", pinState: .normal, kind: .independent(viewId: "native"), root: .leaf(pane))],
            closed: false
        )
        let viewDriver = ContractViewDriver(initial: viewSnap)
        let host = try UiHostController(appDriver: ContractAppDriver(workspace: ContractWorkspaceDriver(initial: ws), views: ["sess-col": viewDriver]))
        self.host = host

        let root = WorkspaceRootViewController(host: host, layoutChrome: .zeroDividerNet)
        _ = try mountInWindow(root, size: CGSize(width: 900, height: 600))
        try await eventually { root.paneTreeController.viewPaneController(for: "pane-col")?.renderedColumnCount == 1 }
        let vp = try XCTUnwrap(root.paneTreeController.viewPaneController(for: "pane-col"))

        // Drill down 2 levels -> 3 total columns.
        _ = await host.dispatchView(sessionId: "sess-col", .columnSelectEntry(columnIndex: 0, rowId: "dir-a"))
        _ = await host.dispatchView(sessionId: "sess-col", .columnSelectEntry(columnIndex: 1, rowId: "child-1"))
        try await eventually { vp.currentSnapshot?.columnNavigator?.columns.count == 3 }

        // Narrow width (< 560pt) collapses distant ancestor into breadcrumb while showing last 2 columns!
        _ = await host.dispatchView(sessionId: "sess-col", .setAvailableWidth(width: 440))
        try await eventually { vp.currentSnapshot?.columnNavigator?.breadcrumbCollapsedAncestors == ["Root"] }
        XCTAssertEqual(vp.renderedColumnCount, 2)
        XCTAssertEqual(vp.visibleBreadcrumbText, "… / Root")

        // Back pops deepest column cleanly.
        _ = await host.dispatchView(sessionId: "sess-col", .columnBack)
        try await eventually { vp.currentSnapshot?.columnNavigator?.columns.count == 2 }
    }

    // MARK: A04: Inline ⌘F Search IME Composition Guard, IndexPreparing vs Empty, and Esc Restore

    func testInlineSearchIMECompositionGuardAndEscRestoreAndIndexPreparingVsEmpty() async throws {
        let viewSnap = ViewSnapshot(
            sessionId: "sess-search",
            viewId: "recent_imports",
            title: "Recent Imports",
            layout: .list,
            rows: [ViewRow(rowId: "r-1", title: "Item 1"), ViewRow(rowId: "r-2", title: "Item 2")],
            selection: "r-2",
            anchor: ViewAnchor(rowId: "r-2", lastKnownKeys: nil)
        )
        let pane = Pane(paneId: "pane-s", kind: .view(ViewPaneState(sessionId: "sess-search", context: ViewPaneContext(viewId: "recent_imports", layout: .list))))
        let ws = WorkspaceSnapshot(
            workspaceId: "ws-s", activeTabId: "tab-s", activeFixedEntry: nil, focusedPaneId: "pane-s",
            activeAudioPaneId: nil, iconOnlyTabs: [], normalTabs: ["tab-s"], unpinnedTabs: [], fixedBottom: [],
            tabs: ["tab-s": WorkspaceTab(tabId: "tab-s", title: "Recent", pinState: .normal, kind: .independent(viewId: "recent_imports"), root: .leaf(pane))],
            closed: false
        )
        let viewDriver = ContractViewDriver(initial: viewSnap)
        let host = try UiHostController(appDriver: ContractAppDriver(workspace: ContractWorkspaceDriver(initial: ws), views: ["sess-search": viewDriver]))
        self.host = host

        let root = WorkspaceRootViewController(host: host, layoutChrome: .zeroDividerNet)
        _ = try mountInWindow(root, size: CGSize(width: 1000, height: 600))
        try await eventually { root.paneTreeController.viewPaneController(for: "pane-s")?.currentSnapshot != nil }
        let vp = try XCTUnwrap(root.paneTreeController.viewPaneController(for: "pane-s"))

        // ⌘F opens inline search bar.
        root.handleKeySearch()
        try await eventually { vp.currentSnapshot?.search.inputExpanded == true }
        XCTAssertFalse(vp.inlineSearchTextField.isHidden)

        // Simulate IME marked composition text via UITextField.setMarkedText -> must NEVER dispatch UpdateSearchText!
        vp.inlineSearchTextField.becomeFirstResponder()
        vp.inlineSearchTextField.setMarkedText("nihon", selectedRange: NSRange(location: 5, length: 0))
        if vp.inlineSearchTextField.markedTextRange != nil {
            vp.handleSearchTextEdited(immediateDebounceForTesting: true)
            XCTAssertTrue(vp.dispatchedSearchTexts.isEmpty, "IME marked composition text must NEVER dispatch search")
        }

        // Unmark and commit text -> dispatches cleanly.
        vp.inlineSearchTextField.unmarkText()
        vp.inlineSearchTextField.text = "landscape"
        vp.handleSearchTextEdited(immediateDebounceForTesting: true)
        try await eventually { vp.currentSnapshot?.search.queryText == "landscape" }
        XCTAssertEqual(vp.dispatchedSearchTexts, ["landscape"])

        // Distinguish IndexPreparing banner vs genuine Empty zero hits!
        try viewDriver.pushCustomSnapshot { old in
            ViewSnapshot(
                sessionId: old.sessionId, viewId: old.viewId, title: old.title,
                phase: .indexPreparing, layout: old.layout, rows: [], search: old.search
            )
        }
        try await eventually { vp.visiblePhaseBannerText?.contains("Building search index") == true }

        try viewDriver.pushCustomSnapshot { old in
            ViewSnapshot(
                sessionId: old.sessionId, viewId: old.viewId, title: old.title,
                phase: .empty, layout: old.layout, rows: [], search: old.search
            )
        }
        try await eventually { vp.visiblePhaseBannerText?.contains("No results") == true }

        // Esc exits search and restores exact pre-search selection & anchor!
        root.handleKeyEscape()
        try await eventually { vp.currentSnapshot?.search.isActive == false && vp.currentSnapshot?.selection == "r-2" }
        XCTAssertEqual(vp.currentSnapshot?.anchor?.rowId, "r-2")
        XCTAssertTrue(vp.inlineSearchTextField.isHidden)
    }

    // MARK: A06 + A07 + F02: Rating 1..5, Clear 0, Historical 0 vs Unrated, Lossless Undo, Multi-Work Disambiguation & Orphan Blocking

    func testRatingClearUndoLosslessPeerIdAndMultiWorkDisambiguationAndOrphanBlocking() async throws {
        // Lossless 64-bit unsigned peer_id JSON round-trip check.
        let largePeer = ItemPeerVersion(peerId: "18446744073709551615", counter: 7)
        let encoded = try UiJson.encode(largePeer)
        XCTAssertTrue(encoded.contains("\"18446744073709551615\""))
        let decoded = try UiJson.decode(ItemPeerVersion.self, from: encoded)
        XCTAssertEqual(decoded, largePeer)

        let pane = Pane(paneId: "pane-i", kind: .view(ViewPaneState(sessionId: "sess-i", context: ViewPaneContext(viewId: "rated", layout: .list))))
        let ws = WorkspaceSnapshot(
            workspaceId: "ws-i", activeTabId: "tab-i", activeFixedEntry: nil, focusedPaneId: "pane-i",
            activeAudioPaneId: nil, iconOnlyTabs: [], normalTabs: ["tab-i"], unpinnedTabs: [], fixedBottom: [],
            tabs: ["tab-i": WorkspaceTab(tabId: "tab-i", title: "Rated", pinState: .normal, kind: .independent(viewId: "rated"), root: .leaf(pane))],
            closed: false
        )
        let appDriver = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: ws))
        let host = try UiHostController(appDriver: appDriver)
        self.host = host

        let inspectorVC = InspectorViewController(host: host, paneId: "pane-i")
        _ = try mountInWindow(inspectorVC, size: CGSize(width: 320, height: 600))
        let inspectorDriver = try XCTUnwrap(appDriver.inspectorDrivers.withLock { $0.first })

        // 1) Distinct historical 0 vs Unrated display (A06).
        try inspectorDriver.setSnapshot(InspectorSnapshot(
            generation: 1, phase: .ready,
            target: InspectorTarget(rowId: "r1", itemId: nil, workId: "w-1", artifactId: nil, bindingId: nil, fileId: nil, expectedHash: nil, expectedSize: nil),
            detail: InspectorDetail(title: "Work One", rating100: 0, disambiguation: .singleWork(workId: "w-1", workTitle: "Work One", rating100: 0)),
            canPreview: true, canRate: true, ratingDisabledReason: nil
        ))
        try await eventually { inspectorVC.displayedRatingStatusText == "0 (Historical)" }

        try inspectorDriver.setSnapshot(InspectorSnapshot(
            generation: 2, phase: .ready,
            target: InspectorTarget(rowId: "r1", itemId: nil, workId: "w-1", artifactId: nil, bindingId: nil, fileId: nil, expectedHash: nil, expectedSize: nil),
            detail: InspectorDetail(title: "Work One", rating100: nil, disambiguation: .singleWork(workId: "w-1", workTitle: "Work One", rating100: nil)),
            canPreview: true, canRate: true, ratingDisabledReason: nil
        ))
        try await eventually { inspectorVC.displayedRatingStatusText == "Unrated" }

        // 2) Rate 4 stars -> Undo toast appears -> Undo restores Unrated with exact lossless peer_id version!
        XCTAssertTrue(inspectorVC.dispatchRating(stars: 4))
        try await eventually { inspectorVC.isUndoToastVisible && inspectorVC.currentSnapshot.detail?.rating100 == 80 }
        XCTAssertTrue(inspectorVC.triggerUndo())
        try await eventually { !inspectorVC.isUndoToastVisible && inspectorVC.currentSnapshot.detail?.rating100 == nil }
        XCTAssertEqual(appDriver.actionCenter.lastUndoVersion?.first?.peerId, "18446744073709551615")

        // 3) Multi-Work Disambiguation (A07): rating STRICTLY blocked until candidate Work selected!
        let rateCountBefore = appDriver.actionCenter.dispatchedRateCount
        let candidates = [
            WorkBindingCandidate(workId: "w-alpha", workTitle: "Work Alpha", artifactId: "a1", bindingId: "b1", rating100: 60),
            WorkBindingCandidate(workId: "w-beta", workTitle: "Work Beta", artifactId: "a2", bindingId: "b2", rating100: nil),
        ]
        try inspectorDriver.setSnapshot(InspectorSnapshot(
            generation: 5, phase: .ready,
            target: InspectorTarget(rowId: "f-multi", itemId: nil, workId: nil, artifactId: nil, bindingId: nil, fileId: "f-multi", expectedHash: nil, expectedSize: nil),
            detail: InspectorDetail(title: "Shared File", rating100: nil, disambiguation: .ambiguousMultiWork(fileId: "f-multi", candidates: candidates, chosenWorkId: nil)),
            canPreview: true, canRate: false, ratingDisabledReason: "disambiguation_required"
        ))
        try await eventually { inspectorVC.isDisambiguationPickerVisible }
        XCTAssertFalse(inspectorVC.dispatchRating(stars: 5), "Must block rating before user selects a candidate Work")
        XCTAssertEqual(appDriver.actionCenter.dispatchedRateCount, rateCountBefore)

        inspectorVC.selectDisambiguatedWork(workId: "w-beta")
        try await eventually { inspectorVC.isRatingInteractive && inspectorVC.resolvedWorkIdForWrite == "w-beta" }
        XCTAssertTrue(inspectorVC.dispatchRating(stars: 5))
        try await eventually { appDriver.actionCenter.dispatchedRateCount == rateCountBefore + 1 }

        // 4) Orphan Preview-Only blocks catalog writes!
        try inspectorDriver.setSnapshot(InspectorSnapshot(
            generation: 8, phase: .ready,
            target: InspectorTarget(rowId: "f-orphan", itemId: nil, workId: nil, artifactId: nil, bindingId: nil, fileId: "f-orphan", expectedHash: nil, expectedSize: nil),
            detail: InspectorDetail(title: "Orphan Clip", rating100: nil, disambiguation: .orphanFile(fileId: "f-orphan")),
            canPreview: true, canRate: false, ratingDisabledReason: "orphan_preview_only"
        ))
        try await eventually { inspectorVC.isOrphanPreviewBannerVisible }
        XCTAssertFalse(inspectorVC.dispatchRating(stars: 3), "Orphan preview-only files must block rating")
    }

    // MARK: B02: Exact Layout Solver Math (1000 -> 350/650, 840 -> 300/540, Non-Destructive Narrow Degradation)

    func testLayoutSolverExactFramesAndNonDestructiveNarrowDegradation() async throws {
        let ws = makeSplitWorkspace(ratio: 0.35, mediaPaneCount: 1)
        let appDriver = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: ws))
        let host = try UiHostController(appDriver: appDriver)
        self.host = host

        let treeVC = PaneTreeContainerViewController(host: host, layoutChrome: .zeroDividerNet)
        let win = try mountInWindow(treeVC, size: CGSize(width: 1000, height: 600))

        // 1000pt -> 350 / 650 exact!
        XCTAssertEqual(treeVC.frameForPane("pane-view-1")?.width ?? -1, 350.0, accuracy: 0.5)
        XCTAssertEqual(treeVC.frameForPane("pane-media-1")?.width ?? -1, 650.0, accuracy: 0.5)
        XCTAssertFalse(treeVC.isStackedDegradationBarVisible)

        // 840pt -> clamped 300 (min_view_width) / 540 exact!
        win.frame = CGRect(x: 0, y: 0, width: 840, height: 600)
        treeVC.view.frame = win.bounds
        treeVC.view.setNeedsLayout()
        treeVC.view.layoutIfNeeded()
        XCTAssertEqual(treeVC.frameForPane("pane-view-1")?.width ?? -1, 300.0, accuracy: 0.5)
        XCTAssertEqual(treeVC.frameForPane("pane-media-1")?.width ?? -1, 540.0, accuracy: 0.5)

        // 500pt (< 300 + 360) -> non-destructive narrow stacked degradation; persisted ratio stays 0.35!
        win.frame = CGRect(x: 0, y: 0, width: 500, height: 600)
        treeVC.view.frame = win.bounds
        treeVC.view.setNeedsLayout()
        treeVC.view.layoutIfNeeded()
        XCTAssertTrue(treeVC.isStackedDegradationBarVisible)
        if case let .split(_, _, persistedRatio, _, _) = host.workspaceSnapshot?.activeTab?.root {
            XCTAssertEqual(persistedRatio, 0.35, accuracy: 0.0001, "Narrow degradation must NEVER mutate persisted split ratio")
        } else {
            XCTFail("Expected split root preserved")
        }

        // Restoring to 1000pt restores exact 350 / 650!
        win.frame = CGRect(x: 0, y: 0, width: 1000, height: 600)
        treeVC.view.frame = win.bounds
        treeVC.view.setNeedsLayout()
        treeVC.view.layoutIfNeeded()
        XCTAssertFalse(treeVC.isStackedDegradationBarVisible)
        XCTAssertEqual(treeVC.frameForPane("pane-view-1")?.width ?? -1, 350.0, accuracy: 0.5)
        XCTAssertEqual(treeVC.frameForPane("pane-media-1")?.width ?? -1, 650.0, accuracy: 0.5)
    }

    // MARK: B01 + B05: Drag-to-Split & Merge Preserves Exact MediaStage & VideoSurface Identity (Zero Backend Reopen!)

    func testDragToSplitAndMergePreservesExactMediaStageAndVideoSurfaceIdentity() async throws {
        let mp4 = FileManager.default.temporaryDirectory.appendingPathComponent("trove-uikit-split-\(UUID().uuidString).mp4")
        try await VideoFixture.write(to: mp4)
        tempURLs.append(mp4)

        let ws = makeSplitWorkspace(ratio: 0.35, mediaPaneCount: 1)
        let appDriver = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: ws))
        let host = try UiHostController(appDriver: appDriver)
        self.host = host

        let treeVC = PaneTreeContainerViewController(host: host, layoutChrome: .zeroDividerNet)
        _ = try mountInWindow(treeVC, size: CGSize(width: 1000, height: 600))

        let mediaVC = try XCTUnwrap(treeVC.mediaStageController(for: "pane-media-1"))
        try await mediaVC.attachLocalFileSession(url: mp4, autoPlay: false)
        XCTAssertEqual(mediaVC.backendOpenCount, 1)

        let originalSurface = mediaVC.videoSurfaceView
        let originalBackend = try XCTUnwrap(mediaVC.videoBackend)

        // Drag-to-split at bottom edge -> pane tree restructures to vertical split while preserving EXACT object identity!
        await treeVC.handleDrop(
            sourceTabId: "tab-main", sourcePaneId: "pane-media-1",
            targetTabId: "tab-main", targetPaneId: "pane-view-1",
            edge: .bottom
        )
        XCTAssertTrue(treeVC.mediaStageController(for: "pane-media-1") === mediaVC)
        XCTAssertTrue(mediaVC.videoSurfaceView === originalSurface)
        XCTAssertTrue(mediaVC.videoBackend === originalBackend)
        XCTAssertEqual(mediaVC.backendOpenCount, 1, "Split reorganization must NEVER reopen MPVVideoBackend")

        // Merge back to center -> still EXACT same MediaStageViewController & VideoSurface.SurfaceView!
        await treeVC.handleDrop(
            sourceTabId: "tab-main", sourcePaneId: "pane-media-1",
            targetTabId: "tab-main", targetPaneId: "pane-view-1",
            edge: nil
        )
        XCTAssertTrue(treeVC.mediaStageController(for: "pane-media-1") === mediaVC)
        XCTAssertTrue(mediaVC.videoSurfaceView === originalSurface)
        XCTAssertTrue(mediaVC.videoBackend === originalBackend)
        XCTAssertEqual(mediaVC.backendOpenCount, 1, "Merge reorganization must NEVER reopen MPVVideoBackend")
    }

    // MARK: B04: Dual Simultaneous Real libmpv Playback & Strict Audio Ownership Ordering

    func testDualSimultaneousLibmpvPlaybackAndStrictAudioOwnershipOrdering() async throws {
        let mp4A = FileManager.default.temporaryDirectory.appendingPathComponent("trove-dual-a-\(UUID().uuidString).mp4")
        let mp4B = FileManager.default.temporaryDirectory.appendingPathComponent("trove-dual-b-\(UUID().uuidString).mp4")
        try await VideoFixture.write(to: mp4A)
        try await VideoFixture.write(to: mp4B)
        tempURLs.append(contentsOf: [mp4A, mp4B])

        let ws = makeSplitWorkspace(ratio: 0.35, mediaPaneCount: 2)
        let appDriver = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: ws))
        let host = try UiHostController(appDriver: appDriver)
        self.host = host

        let treeVC = PaneTreeContainerViewController(host: host, layoutChrome: .zeroDividerNet)
        _ = try mountInWindow(treeVC, size: CGSize(width: 1100, height: 700))

        let stage1 = try XCTUnwrap(treeVC.mediaStageController(for: "pane-media-1"))
        let stage2 = try XCTUnwrap(treeVC.mediaStageController(for: "pane-media-2"))

        // Attach TWO real independent libmpv backends playing simultaneously!
        try await stage1.attachLocalFileSession(url: mp4A, autoPlay: true)
        try await stage2.attachLocalFileSession(url: mp4B, autoPlay: true)
        XCTAssertNotNil(stage1.videoBackend)
        XCTAssertNotNil(stage2.videoBackend)
        XCTAssertFalse(stage1.videoBackend === stage2.videoBackend)

        // Transfer audio ownership from pane-media-1 -> pane-media-2:
        // STRICT invariant: mute_audio_pane(media-1) MUST execute strictly BEFORE apply_audio_state(media-2)!
        host.clearAudioEventLog()
        _ = await host.dispatchWorkspace(.activateAudioPane(tabId: "tab-main", paneId: "pane-media-2"))
        try await eventually { host.audioEventLog.count >= 2 }

        XCTAssertEqual(host.audioEventLog[0], .muteAudioPane(paneId: "pane-media-1"))
        XCTAssertEqual(host.audioEventLog[1], .applyAudioState(paneId: "pane-media-2", volume: 0.75, effectiveMuted: false))
        XCTAssertTrue(stage1.effectiveMuted)
        XCTAssertFalse(stage2.effectiveMuted)

        // Focusing a View pane must NEVER change audio ownership away from pane-media-2!
        _ = await host.dispatchWorkspace(.focusPane(tabId: "tab-main", paneId: "pane-view-1"))
        XCTAssertEqual(host.workspaceSnapshot?.activeAudioPaneId, "pane-media-2")

        // Manual user_muted precedence: muting pane-media-1 keeps it muted even after reclaiming audio ownership!
        _ = await host.dispatchMediaStage(paneId: "pane-media-1", .setUserMuted(muted: true))
        _ = await host.dispatchWorkspace(.setMediaUserMuted(tabId: "tab-main", paneId: "pane-media-1", muted: true))
        host.clearAudioEventLog()
        _ = await host.dispatchWorkspace(.activateAudioPane(tabId: "tab-main", paneId: "pane-media-1"))
        try await eventually { host.audioEventLog.count >= 2 }

        XCTAssertEqual(host.audioEventLog[0], .muteAudioPane(paneId: "pane-media-2"))
        XCTAssertEqual(host.audioEventLog[1], .applyAudioState(paneId: "pane-media-1", volume: 0.8, effectiveMuted: true))
        XCTAssertTrue(stage1.effectiveMuted, "Manual user_muted == true must always take precedence")

        // Closing TWO simultaneous MPVVideoBackend instances MUST succeed cleanly with ZERO EGL errors!
        let closeReport = await host.closeAll()
        self.host = nil
        XCTAssertTrue(closeReport.clean, "Dual simultaneous MPVVideoBackend close must have zero EGL errors: \(closeReport.errors)")
        XCTAssertTrue(closeReport.errors.isEmpty)
        XCTAssertNil(stage1.videoBackend)
        XCTAssertNil(stage2.videoBackend)
    }

    // MARK: Keyboard Responder Chain, Text-Field Suppression & Cooperative Multi-Phase Close Drain

    func testKeyboardResponderChainTextFieldSuppressionAndCooperativeCloseDrain() async throws {
        let ws = makeSplitWorkspace(ratio: 0.35, mediaPaneCount: 1)
        let appDriver = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: ws))
        let host = try UiHostController(appDriver: appDriver)
        self.host = host

        let root = WorkspaceRootViewController(host: host, layoutChrome: .zeroDividerNet)
        _ = try mountInWindow(root, size: CGSize(width: 1024, height: 640))

        let viewPane = try XCTUnwrap(root.paneTreeController.viewPaneController(for: "pane-view-1"))
        let mediaStage = try XCTUnwrap(root.paneTreeController.mediaStageController(for: "pane-media-1"))

        // Bare keyboard shortcuts fire cleanly when no text field is first responder.
        XCTAssertFalse(root.isTextInputFirstResponder())
        root.handleKeyUp()
        root.handleKeyDown()
        root.handleKeyLeft()
        root.handleKeyRight()
        root.handleKeySpace()
        root.handleKeyRate4()
        root.handleKeyRate0()
        XCTAssertEqual(root.executedKeyActions, ["up", "down", "left", "right", "space", "rate_4", "rate_0"])

        // When inline search field is first responder, ALL bare keys MUST be suppressed!
        root.handleKeySearch()
        try await eventually { viewPane.currentSnapshot?.search.inputExpanded == true }
        XCTAssertTrue(viewPane.inlineSearchTextField.becomeFirstResponder())
        XCTAssertTrue(root.isTextInputFirstResponder())

        let countBefore = root.executedKeyActions.count
        root.handleKeyUp()
        root.handleKeyDown()
        root.handleKeyLeft()
        root.handleKeyRight()
        root.handleKeySpace()
        root.handleKeyRate3()
        root.handleKeyRate0()
        XCTAssertEqual(root.executedKeyActions.count, countBefore, "Text input first responder must suppress all bare keys")

        // Esc still exits search and resigns first responder.
        root.handleKeyEscape()
        try await eventually { viewPane.currentSnapshot?.search.inputExpanded == false }
        XCTAssertFalse(root.isTextInputFirstResponder())

        // Cooperative ⌘Q close drain executes & acknowledges all 3 MediaStage close phases in exact order!
        let report = await host.closeAll()
        XCTAssertTrue(report.clean, "Cooperative close must succeed cleanly: \(report.errors)")
        XCTAssertEqual(
            mediaStage.acknowledgedClosePhases,
            ["stop_audio", "release_surfaces", "await_backend_close"]
        )
        let driverReplies = appDriver.mediaDrivers.withLock { $0["pane-media-1"]?.completedReplies ?? [] }
        XCTAssertEqual(driverReplies, ["audio_stopped", "surfaces_released", "backend_closed"])
    }

    private func eventually(_ predicate: @MainActor () -> Bool) async throws {
        let deadline = ContinuousClock.now + .seconds(5)
        while !predicate() {
            guard ContinuousClock.now < deadline else {
                XCTFail("Timed out waiting for UIKit workspace contract condition")
                throw NSError(domain: "WorkspaceUIKitContracts", code: 1)
            }
            try await Task.sleep(for: .milliseconds(10))
        }
    }
}
