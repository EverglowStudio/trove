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
            var unpinned = ws.unpinnedTabs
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
                    } else {
                        // Cross-tab reparenting (3A-P1-7): remove from source tab, insert into target tab, select target tab!
                        if let remainingSource = Self.removingPane(from: sourceTab.root, paneId: sourcePaneId) {
                            tabs[sourceTabId] = WorkspaceTab(
                                tabId: sourceTab.tabId, title: sourceTab.title, pinState: sourceTab.pinState,
                                kind: sourceTab.kind, root: remainingSource,
                                maximizedPaneId: sourceTab.maximizedPaneId, stackedSelections: sourceTab.stackedSelections
                            )
                        } else {
                            tabs.removeValue(forKey: sourceTabId)
                            normal.removeAll { $0 == sourceTabId }
                        }
                        let newTargetRoot = Self.wrappingPane(
                            in: targetTab.root,
                            targetPaneId: targetPaneId,
                            movedPane: sourcePane,
                            axis: axis,
                            insertFirst: insertFirst
                        )
                        tabs[targetTabId] = WorkspaceTab(
                            tabId: targetTab.tabId, title: targetTab.title, pinState: targetTab.pinState,
                            kind: targetTab.kind, root: newTargetRoot,
                            maximizedPaneId: targetTab.maximizedPaneId, stackedSelections: targetTab.stackedSelections
                        )
                        activeTabId = targetTabId
                    }
                }

            case "resize_split":
                if let tabId = obj["tab_id"] as? String,
                   let splitId = obj["split_id"] as? String,
                   let ratio = obj["ratio"] as? Double,
                   let tab = tabs[tabId]
                {
                    let updatedRoot = Self.updatingSplitRatio(in: tab.root, splitId: splitId, ratio: ratio)
                    tabs[tabId] = WorkspaceTab(
                        tabId: tab.tabId, title: tab.title, pinState: tab.pinState, kind: tab.kind,
                        root: updatedRoot, maximizedPaneId: tab.maximizedPaneId, stackedSelections: tab.stackedSelections
                    )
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
                    } else {
                        if let remainingSource = Self.removingPane(from: sourceTab.root, paneId: sourcePaneId) {
                            tabs[sourceTabId] = WorkspaceTab(
                                tabId: sourceTab.tabId, title: sourceTab.title, pinState: sourceTab.pinState,
                                kind: sourceTab.kind, root: remainingSource,
                                maximizedPaneId: sourceTab.maximizedPaneId, stackedSelections: sourceTab.stackedSelections
                            )
                        } else {
                            tabs.removeValue(forKey: sourceTabId)
                            normal.removeAll { $0 == sourceTabId }
                            unpinned.removeAll { $0 == sourceTabId }
                        }
                        let newTargetRoot = Self.wrappingPane(
                            in: targetTab.root,
                            targetPaneId: targetPaneId,
                            movedPane: sourcePane,
                            axis: .horizontal,
                            insertFirst: false
                        )
                        tabs[targetTabId] = WorkspaceTab(
                            tabId: targetTab.tabId, title: targetTab.title, pinState: targetTab.pinState,
                            kind: targetTab.kind, root: newTargetRoot,
                            maximizedPaneId: targetTab.maximizedPaneId, stackedSelections: targetTab.stackedSelections
                        )
                        activeTabId = targetTabId
                    }
                }

            case "add_view_tab":
                if let tabId = obj["tab_id"] as? String,
                   let viewId = obj["view_id"] as? String,
                   let title = obj["title"] as? String
                {
                    let layout = (obj["layout"] as? String).flatMap { ViewLayout(rawValue: $0) } ?? .list
                    let pane = Pane(
                        paneId: "pane-\(tabId)",
                        kind: .view(ViewPaneState(
                            sessionId: "sess-\(tabId)",
                            context: ViewPaneContext(viewId: viewId, layout: layout)
                        ))
                    )
                    tabs[tabId] = WorkspaceTab(
                        tabId: tabId, title: title, pinState: .unpinned,
                        kind: .independent(viewId: viewId), root: .leaf(pane)
                    )
                    unpinned.append(tabId)
                    if (obj["select"] as? Bool) ?? true {
                        activeTabId = tabId
                        activeFixed = nil
                        focusedPaneId = pane.paneId
                    }
                }

            case "update_view_context":
                if let tabId = obj["tab_id"] as? String,
                   let paneId = obj["pane_id"] as? String,
                   let ctxObj = obj["context"],
                   let data = try? JSONSerialization.data(withJSONObject: ctxObj),
                   let ctx = try? UiJson.decode(ViewPaneContext.self, from: String(decoding: data, as: UTF8.self)),
                   let tab = tabs[tabId]
                {
                    let updatedRoot = Self.updateViewPane(in: tab.root, paneId: paneId) { vs in
                        ViewPaneState(
                            sessionId: vs.sessionId,
                            context: ctx,
                            inspector: vs.inspector,
                            searchInputExpanded: vs.searchInputExpanded,
                            listColumnsMinWidth: vs.listColumnsMinWidth,
                            columnDepth: vs.columnDepth
                        )
                    }
                    tabs[tabId] = WorkspaceTab(
                        tabId: tab.tabId, title: tab.title, pinState: tab.pinState,
                        kind: tab.kind, root: updatedRoot,
                        maximizedPaneId: tab.maximizedPaneId, stackedSelections: tab.stackedSelections
                    )
                }

            case "double_click_media":
                if let tabId = obj["tab_id"] as? String,
                   let paneId = obj["pane_id"] as? String,
                   let mediaObj = obj["media"],
                   let mediaData = try? JSONSerialization.data(withJSONObject: mediaObj),
                   let binding = try? UiJson.decode(MediaPaneBinding.self, from: String(decoding: mediaData, as: UTF8.self)),
                   let tab = tabs[tabId],
                   let viewState = tab.root.findPane(paneId)?.viewState
                {
                    let newTabId = "tab-split-\(s.revision)"
                    let clonedPaneId = "pane-clone-\(s.revision)"
                    let clonedSessionId = "sess-clone-\(s.revision)"
                    let mediaPaneId = "pane-media-split-\(s.revision)"
                    let clonedView = Pane(
                        paneId: clonedPaneId,
                        kind: .view(ViewPaneState(
                            sessionId: clonedSessionId,
                            context: viewState.context,
                            inspector: viewState.inspector
                        ))
                    )
                    let mediaPane = Pane(
                        paneId: mediaPaneId,
                        kind: .media(MediaPaneState(
                            binding: binding, positionMs: 0, isPlaying: binding.mediaKind.supportsAudio,
                            wasPlayingBeforeLeave: false, playerPinned: false, volume: 1.0, userMuted: false
                        ))
                    )
                    let splitTab = WorkspaceTab(
                        tabId: newTabId,
                        title: binding.title,
                        pinState: .unpinned,
                        kind: .split(sourceTabId: tabId, sourceViewId: viewState.context.viewId),
                        root: .split(
                            id: "split-\(s.revision)",
                            axis: .horizontal,
                            ratio: 0.35,
                            first: .leaf(clonedView),
                            second: .leaf(mediaPane)
                        )
                    )
                    tabs[newTabId] = splitTab
                    unpinned.append(newTabId)
                    activeTabId = newTabId
                    focusedPaneId = mediaPaneId
                    if binding.mediaKind.supportsAudio {
                        activeAudioPaneId = mediaPaneId
                    }
                    let ctxJson = try UiJson.encode(viewState.context)
                    emittedFacts.append(UiFactEvent(
                        kind: "work.clone_view_session",
                        json: #"{"kind":"clone_view_session","from_session_id":"\#(viewState.sessionId)","to_session_id":"\#(clonedSessionId)","context":\#(ctxJson)}"#
                    ))
                    let bindingJson = try UiJson.encode(binding)
                    emittedFacts.append(UiFactEvent(
                        kind: "work.open_media_in_pane",
                        json: #"{"kind":"open_media_in_pane","tab_id":"\#(newTabId)","pane_id":"\#(mediaPaneId)","media":\#(bindingJson)}"#
                    ))
                }

            case "update_media_stage_state":
                if let tabId = obj["tab_id"] as? String,
                   let paneId = obj["pane_id"] as? String,
                   let mediaKindRaw = obj["media_kind"] as? String,
                   let mediaKind = MediaItemKind(rawValue: mediaKindRaw),
                   let tab = tabs[tabId]
                {
                    let posMs = (obj["position_ms"] as? UInt64) ?? UInt64((obj["position_ms"] as? Int) ?? 0)
                    let isPlaying = (obj["is_playing"] as? Bool) ?? false
                    let activateAudio = (obj["activate_audio"] as? Bool) ?? false
                    let decodedBinding: MediaPaneBinding?
                    if let bObj = obj["binding"], !(bObj is NSNull),
                       let bData = try? JSONSerialization.data(withJSONObject: bObj)
                    {
                        decodedBinding = try? UiJson.decode(MediaPaneBinding.self, from: String(decoding: bData, as: UTF8.self))
                    } else {
                        decodedBinding = nil
                    }
                    var updatedUserMuted = false
                    var updatedVolume: Float = 1.0
                    let updatedRoot = Self.updateMediaPane(in: tab.root, paneId: paneId) { media in
                        updatedUserMuted = media.userMuted
                        updatedVolume = media.volume
                        return MediaPaneState(
                            binding: decodedBinding ?? media.binding,
                            positionMs: posMs,
                            isPlaying: isPlaying,
                            wasPlayingBeforeLeave: media.wasPlayingBeforeLeave,
                            playerPinned: media.playerPinned,
                            volume: media.volume,
                            userMuted: media.userMuted
                        )
                    }
                    tabs[tabId] = WorkspaceTab(
                        tabId: tab.tabId, title: tab.title, pinState: tab.pinState,
                        kind: tab.kind, root: updatedRoot,
                        maximizedPaneId: tab.maximizedPaneId, stackedSelections: tab.stackedSelections
                    )
                    if activateAudio && mediaKind.supportsAudio {
                        if let prev = activeAudioPaneId, prev != paneId {
                            emittedFacts.append(UiFactEvent(
                                kind: "work.mute_audio_pane",
                                json: #"{"kind":"mute_audio_pane","pane_id":"\#(prev)"}"#
                            ))
                        }
                        activeAudioPaneId = paneId
                        emittedFacts.append(UiFactEvent(
                            kind: "work.apply_audio_state",
                            json: #"{"kind":"apply_audio_state","pane_id":"\#(paneId)","volume":\#(updatedVolume),"effective_muted":\#(updatedUserMuted ? "true" : "false")}"#
                        ))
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

    private static func updateViewPane(
        in node: PaneNode,
        paneId: String,
        transform: (ViewPaneState) -> ViewPaneState
    ) -> PaneNode {
        switch node {
        case let .leaf(pane):
            if pane.paneId == paneId, case let .view(vs) = pane.kind {
                return .leaf(Pane(paneId: pane.paneId, kind: .view(transform(vs))))
            }
            return node
        case let .split(id, axis, ratio, first, second):
            return .split(
                id: id, axis: axis, ratio: ratio,
                first: updateViewPane(in: first, paneId: paneId, transform: transform),
                second: updateViewPane(in: second, paneId: paneId, transform: transform)
            )
        }
    }

    private static func updatingSplitRatio(in node: PaneNode, splitId: String, ratio: Double) -> PaneNode {
        switch node {
        case .leaf:
            return node
        case let .split(id, axis, currentRatio, first, second):
            return .split(
                id: id,
                axis: axis,
                ratio: id == splitId ? min(0.9, max(0.1, ratio)) : currentRatio,
                first: updatingSplitRatio(in: first, splitId: splitId, ratio: ratio),
                second: updatingSplitRatio(in: second, splitId: splitId, ratio: ratio)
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
        var receivedRemovedFromFilterPatches: [Bool] = []
        var rerandomizeCount: Int = 0
        var pagedDataset: [ViewRow] = []
        var pageSize: Int = 64
        var maxResidentPages: Int = 3
        var windowStartPage: Int = 0
        var windowPageCount: Int = 1
        var onRerandomized: (@Sendable (Int) -> Void)?
    }

    private let box: LockedBox<State>
    private let stateChannel = StreamChannel<UiSnapshotEnvelope>()
    private let factChannel = StreamChannel<UiFactEvent>()

    init(
        initial: ViewSnapshot,
        pagedDataset: [ViewRow] = [],
        pageSize: Int = 64,
        maxResidentPages: Int = 3
    ) {
        self.box = LockedBox(State(
            revision: 1,
            snapshot: initial,
            persistedWideColumns: initial.listColumns.visibleColumns,
            pagedDataset: pagedDataset,
            pageSize: pageSize,
            maxResidentPages: maxResidentPages,
            windowStartPage: 0,
            windowPageCount: pagedDataset.isEmpty ? 1 : max(1, (initial.rows.count + pageSize - 1) / pageSize)
        ))
    }

    var persistedWideColumns: [ListColumnSpec] {
        box.withLock { $0.persistedWideColumns }
    }

    var receivedIntents: [String] {
        box.withLock { $0.receivedIntents }
    }

    var receivedRemovedFromFilterPatches: [Bool] {
        box.withLock { $0.receivedRemovedFromFilterPatches }
    }

    var rerandomizeCount: Int {
        box.withLock { $0.rerandomizeCount }
    }

    func setOnRerandomized(_ handler: (@Sendable (Int) -> Void)?) {
        box.withLock { $0.onRerandomized = handler }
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

        var emittedFacts: [UiFactEvent] = []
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
            var rows = snap.rows
            var hasPrevious = snap.hasPrevious
            var hasNext = snap.hasNext
            var residentPageCount = snap.residentPageCount
            var activeSortField = snap.activeSortField
            var activeSortDirection = snap.activeSortDirection

            switch kind {
            case "request_page":
                if !s.pagedDataset.isEmpty {
                    let direction = (obj["direction"] as? [String: Any])?["direction"] as? String
                        ?? (obj["direction"] as? String)
                        ?? "next"
                    let totalPages = max(1, (s.pagedDataset.count + s.pageSize - 1) / s.pageSize)
                    if direction == "next" {
                        let nextEndPage = min(totalPages, s.windowStartPage + s.windowPageCount + 1)
                        if nextEndPage > s.windowStartPage + s.windowPageCount {
                            if nextEndPage - s.windowStartPage > s.maxResidentPages {
                                s.windowStartPage = nextEndPage - s.maxResidentPages
                                s.windowPageCount = s.maxResidentPages
                            } else {
                                s.windowPageCount = nextEndPage - s.windowStartPage
                            }
                        }
                    } else if direction == "prev" {
                        if s.windowStartPage > 0 {
                            s.windowStartPage -= 1
                            s.windowPageCount = min(s.maxResidentPages, totalPages - s.windowStartPage)
                        }
                    }
                    let startIdx = s.windowStartPage * s.pageSize
                    let endIdx = min(s.pagedDataset.count, (s.windowStartPage + s.windowPageCount) * s.pageSize)
                    rows = Array(s.pagedDataset[startIdx..<endIdx])
                    hasPrevious = s.windowStartPage > 0
                    hasNext = endIdx < s.pagedDataset.count
                    residentPageCount = s.windowPageCount
                    phase = rows.isEmpty ? .empty : .ready
                } else if phase == .idle {
                    phase = rows.isEmpty ? .empty : .ready
                }

            case "targeted_work_invalidated":
                if let removed = obj["removed_from_filter"] as? Bool {
                    s.receivedRemovedFromFilterPatches.append(removed)
                }

            case "submit_search":
                search = SearchUiState(
                    isActive: !search.queryText.isEmpty,
                    inputExpanded: search.inputExpanded,
                    queryText: search.queryText,
                    readiness: .ready,
                    restoreContext: search.restoreContext
                )

            case "open_media":
                if let rowId = obj["row_id"] as? String,
                   let row = rows.first(where: { $0.rowId == rowId })
                {
                    let target = MediaOpenTarget(
                        sessionId: snap.sessionId,
                        queryGeneration: snap.generation,
                        rowId: row.rowId,
                        title: row.title,
                        workId: row.workId,
                        artifactId: row.binding?.artifactId,
                        bindingId: row.binding?.bindingId,
                        fileId: row.mediaRef?.fileId ?? row.binding?.fileId ?? row.rowId,
                        expectedHash: row.mediaRef?.expectedHash ?? row.binding?.expectedHash ?? "hash-\(row.rowId)",
                        expectedSize: row.mediaRef?.expectedSize ?? row.binding?.expectedSize ?? 1024,
                        aliasOccurrence: nil,
                        mediaKind: row.mediaRef?.mediaKind ?? .image
                    )
                    let targetJson = try UiJson.encode(target)
                    emittedFacts.append(UiFactEvent(
                        kind: "media_open_ready",
                        json: #"{"kind":"media_open_ready","target":\#(targetJson)}"#
                    ))
                }

            case "sort_by_field":
                if let fieldKey = obj["field_key"] as? String {
                    let nextDir: OrderDirection
                    if let dirRaw = obj["direction"] as? String, let parsed = OrderDirection(rawValue: dirRaw) {
                        nextDir = parsed
                    } else if activeSortField == fieldKey {
                        nextDir = (activeSortDirection == .asc) ? .desc : .asc
                    } else {
                        nextDir = .asc
                    }
                    activeSortField = fieldKey
                    activeSortDirection = nextDir
                    rows.sort { lhs, rhs in
                        let cmp: ComparisonResult
                        switch fieldKey {
                        case "title", "work.title", "file.name":
                            cmp = lhs.title.localizedStandardCompare(rhs.title)
                        default:
                            let lv = lhs.fieldValue(for: fieldKey)?.value.formattedShort ?? lhs.title
                            let rv = rhs.fieldValue(for: fieldKey)?.value.formattedShort ?? rhs.title
                            cmp = lv.localizedStandardCompare(rv)
                        }
                        return nextDir == .asc ? (cmp == .orderedAscending) : (cmp == .orderedDescending)
                    }
                }

            case "collapse_search_input":
                search = SearchUiState(
                    isActive: search.isActive,
                    inputExpanded: false,
                    queryText: search.queryText,
                    readiness: search.readiness,
                    restoreContext: search.restoreContext
                )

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
                phase: phase, capabilities: snap.capabilities, readOnlyCeiling: snap.readOnlyCeiling,
                layout: layout, path: snap.path,
                activeSortField: activeSortField, activeSortDirection: activeSortDirection,
                sections: snap.sections, rows: rows, selection: selection, anchor: anchor,
                hasPrevious: hasPrevious, hasNext: hasNext,
                residentPageCount: residentPageCount, totalRows: snap.totalRows,
                pendingActions: snap.pendingActions, refreshNotice: snap.refreshNotice,
                search: search, columnNavigator: colNav, listColumns: cols,
                resolvedMedia: snap.resolvedMedia, mediaError: snap.mediaError,
                lastRefreshError: snap.lastRefreshError,
                batchContext: snap.batchContext
            )
            s.revision += 1
            s.snapshot = snap
            return UiSnapshotEnvelope(revision: s.revision, generation: snap.generation, json: try UiJson.encode(snap))
        }
        stateChannel.yield(env)
        for f in emittedFacts { factChannel.yield(f) }
        return env
    }

    func runActionJson(
        actionKey: String,
        rowId: String?,
        commandId: String,
        payloadJson: String?
    ) async throws -> UiSnapshotEnvelope {
        var emittedFacts: [UiFactEvent] = []
        var rerandCallback: (@Sendable (Int) -> Void)?
        var nextRerandCount = 0
        let env: UiSnapshotEnvelope = try box.withLock { s in
            s.receivedIntents.append("run_action:\(actionKey)")
            var snap = s.snapshot
            if actionKey == "view.rerandomize" || actionKey == "rerandomize" {
                emittedFacts.append(UiFactEvent(
                    kind: "action_requested",
                    json: #"{"session_id":"\#(snap.sessionId)","action_key":"view.rerandomize","command_id":"\#(commandId)"}"#
                ))
                if snap.readOnlyCeiling {
                    let errJson = try UiJson.encode(UiError(code: .permissionDenied, message: "Read-only ceiling blocks re-randomize"))
                    emittedFacts.append(UiFactEvent(
                        kind: "action_failed",
                        json: #"{"session_id":"\#(snap.sessionId)","action_key":"view.rerandomize","command_id":"\#(commandId)","error":\#(errJson)}"#
                    ))
                } else {
                    s.rerandomizeCount += 1
                    nextRerandCount = s.rerandomizeCount
                    rerandCallback = s.onRerandomized
                    let reversedRows = Array(snap.rows.reversed())
                    snap = ViewSnapshot(
                        sessionId: snap.sessionId, viewId: snap.viewId, title: snap.title, sourceKind: snap.sourceKind,
                        generation: snap.generation + 1, revision: s.revision + 1, readVersion: snap.readVersion,
                        phase: snap.phase, capabilities: snap.capabilities, readOnlyCeiling: snap.readOnlyCeiling,
                        layout: snap.layout, path: snap.path,
                        activeSortField: snap.activeSortField, activeSortDirection: snap.activeSortDirection,
                        sections: snap.sections, rows: reversedRows, selection: snap.selection, anchor: snap.anchor,
                        hasPrevious: snap.hasPrevious, hasNext: snap.hasNext,
                        residentPageCount: snap.residentPageCount, totalRows: snap.totalRows,
                        pendingActions: snap.pendingActions, refreshNotice: nil,
                        search: snap.search, columnNavigator: snap.columnNavigator, listColumns: snap.listColumns,
                        resolvedMedia: snap.resolvedMedia, mediaError: snap.mediaError,
                        lastRefreshError: nil,
                        batchContext: snap.batchContext
                    )
                    emittedFacts.append(UiFactEvent(
                        kind: "view_re_randomized",
                        json: #"{"session_id":"\#(snap.sessionId)","view_id":"\#(snap.viewId)","command_id":"\#(commandId)","scope":[],"new_seed":"seed-\#(nextRerandCount)","new_version":[]}"#
                    ))
                }
            }
            s.revision += 1
            s.snapshot = snap
            return UiSnapshotEnvelope(revision: s.revision, generation: snap.generation, json: try UiJson.encode(snap))
        }
        stateChannel.yield(env)
        for f in emittedFacts { factChannel.yield(f) }
        rerandCallback?(nextRerandCount)
        return env
    }

    func setReadOnlyCeiling(readOnly: Bool) async throws -> UiSnapshotEnvelope {
        let env: UiSnapshotEnvelope = try box.withLock { s in
            let snap = s.snapshot
            let updated = ViewSnapshot(
                sessionId: snap.sessionId, viewId: snap.viewId, title: snap.title, sourceKind: snap.sourceKind,
                generation: snap.generation, revision: s.revision + 1, readVersion: snap.readVersion,
                phase: snap.phase, capabilities: snap.capabilities, readOnlyCeiling: readOnly,
                layout: snap.layout, path: snap.path,
                activeSortField: snap.activeSortField, activeSortDirection: snap.activeSortDirection,
                sections: snap.sections, rows: snap.rows, selection: snap.selection, anchor: snap.anchor,
                hasPrevious: snap.hasPrevious, hasNext: snap.hasNext,
                residentPageCount: snap.residentPageCount, totalRows: snap.totalRows,
                pendingActions: snap.pendingActions, refreshNotice: snap.refreshNotice,
                search: snap.search, columnNavigator: snap.columnNavigator, listColumns: snap.listColumns,
                resolvedMedia: snap.resolvedMedia, mediaError: snap.mediaError,
                lastRefreshError: snap.lastRefreshError,
                batchContext: snap.batchContext
            )
            s.revision += 1
            s.snapshot = updated
            return UiSnapshotEnvelope(revision: s.revision, generation: updated.generation, json: try UiJson.encode(updated))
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
        var emittedFacts: [UiFactEvent] = []

        let env: UiSnapshotEnvelope = try box.withLock { pair in
            var cur = pair.1
            switch kind {
            case "select_disambiguated_work":
                if let workId = obj["work_id"] as? String,
                   let detail = cur.detail,
                   case let .ambiguousMultiWork(fileId, candidates, _, _, _) = detail.disambiguation,
                   let matched = candidates.first(where: { $0.workId == workId })
                {
                    let newDetail = InspectorDetail(
                        title: detail.title, sourceProvider: detail.sourceProvider, mediaCount: detail.mediaCount,
                        rating100: matched.rating100, lockedFields: detail.lockedFields, fields: detail.fields,
                        relations: detail.relations, members: detail.members,
                        disambiguation: .ambiguousMultiWork(
                            fileId: fileId,
                            candidates: candidates,
                            chosenWorkId: workId,
                            chosenArtifactId: matched.artifactId,
                            chosenBindingId: matched.bindingId
                        ),
                        expectedVersion: detail.expectedVersion
                    )
                    cur = InspectorSnapshot(
                        generation: cur.generation + 1, phase: .ready, target: cur.target, detail: newDetail,
                        canPreview: cur.canPreview, canRate: true, ratingDisabledReason: nil,
                        resolvedWorkId: workId,
                        resolvedArtifactId: matched.artifactId,
                        resolvedBindingId: matched.bindingId
                    )
                }

            case "prepare_write_action":
                let actionKey = obj["action_key"] as? String ?? "work.rate"
                let paramsVal: JSONValue
                if let rawParams = obj["params"],
                   let pData = try? JSONSerialization.data(withJSONObject: rawParams),
                   let decodedParams = try? UiJson.decode(JSONValue.self, from: String(decoding: pData, as: UTF8.self))
                {
                    paramsVal = decodedParams
                } else {
                    paramsVal = .object([:])
                }
                if cur.canRate, let workId = cur.resolvedWorkId ?? cur.detail?.disambiguation.resolvedWorkId ?? cur.target?.workId {
                    let frozen = FrozenWriteTarget(
                        targetId: workId,
                        bindingId: cur.resolvedBindingId ?? cur.detail?.disambiguation.resolvedBindingId,
                        expectedVersion: cur.detail?.expectedVersion,
                        actionKey: actionKey,
                        params: paramsVal
                    )
                    let payload: [String: JSONValue] = [
                        "kind": .string("write_prepared"),
                        "frozen": try UiJson.decode(JSONValue.self, from: try UiJson.encode(frozen)),
                    ]
                    emittedFacts.append(UiFactEvent(kind: "write_prepared", json: try UiJson.encode(payload)))
                } else {
                    let reason = cur.ratingDisabledReason ?? "rating_blocked"
                    let payload: [String: JSONValue] = [
                        "kind": .string("write_rejected"),
                        "action_key": .string(actionKey),
                        "reason": .string(reason),
                    ]
                    emittedFacts.append(UiFactEvent(kind: "write_rejected", json: try UiJson.encode(payload)))
                }

            case "work_rating_updated":
                if let workId = obj["work_id"] as? String, let detail = cur.detail {
                    let newRating = obj["new_rating100"] as? Int64
                    let newVerData = obj["new_version"].flatMap { try? JSONSerialization.data(withJSONObject: $0) }
                    let newVer = newVerData.flatMap { try? JSONDecoder().decode(ItemVersion.self, from: $0) }
                    if detail.disambiguation.resolvedWorkId == workId || cur.resolvedWorkId == workId || cur.target?.workId == workId {
                        let updated = InspectorDetail(
                            title: detail.title, sourceProvider: detail.sourceProvider, mediaCount: detail.mediaCount,
                            rating100: newRating, lockedFields: detail.lockedFields, fields: detail.fields,
                            relations: detail.relations, members: detail.members,
                            disambiguation: detail.disambiguation,
                            expectedVersion: newVer ?? detail.expectedVersion
                        )
                        cur = InspectorSnapshot(
                            generation: cur.generation + 1, phase: cur.phase, target: cur.target, detail: updated,
                            canPreview: cur.canPreview, canRate: cur.canRate, ratingDisabledReason: cur.ratingDisabledReason,
                            resolvedWorkId: cur.resolvedWorkId,
                            resolvedArtifactId: cur.resolvedArtifactId,
                            resolvedBindingId: cur.resolvedBindingId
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
        for f in emittedFacts { factChannel.yield(f) }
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
        var onRatingCommitted: (@Sendable (String, Int64?) -> Void)?
    }

    private let box = LockedBox(State())
    private let stateChannel = StreamChannel<UiSnapshotEnvelope>()
    private let factChannel = StreamChannel<UiFactEvent>()

    var dispatchedRateCount: Int { box.withLock { $0.dispatchedRateCount } }
    var lastUndoVersion: ItemVersion? { box.withLock { $0.lastUndoVersion } }
    func setOnRatingCommitted(_ handler: (@Sendable (String, Int64?) -> Void)?) {
        box.withLock { $0.onRatingCommitted = handler }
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
        var factsToEmit: [UiFactEvent] = []
        var ratingCommitEvent: (String, Int64?)?
        var ratingCallback: (@Sendable (String, Int64?) -> Void)?

        let env: UiSnapshotEnvelope = try box.withLock { s in
            ratingCallback = s.onRatingCommitted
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
                ratingCommitEvent = (workId, newRating)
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
                    ratingCommitEvent = (token.workId, token.restoreRating100)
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

        if let ev = ratingCommitEvent {
            ratingCallback?(ev.0, ev.1)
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
        var lastBackendClosedAcknowledged: Bool?
        var skippedRustReaderClose: Bool = false
        var sequence: MediaSequence?
        var groupIndex: Int = 0
        var memberIndex: Int = 0
        var deferActiveMediaOpen: Bool = false
        var seekTargets: [UInt64] = []
        var onObservePositionHook: (@Sendable () async -> Void)?
    }

    let paneId: String
    private let box: LockedBox<State>
    private let stateChannel = StreamChannel<UiSnapshotEnvelope>()
    private let factChannel = StreamChannel<UiFactEvent>()

    init(paneId: String, deferActiveMediaOpen: Bool = false) {
        self.paneId = paneId
        self.box = LockedBox(State(
            revision: 1,
            snapshot: MediaStageSnapshot(paneId: paneId),
            deferActiveMediaOpen: deferActiveMediaOpen
        ))
    }

    var completedReplies: [String] { box.withLock { $0.completedReplies } }
    var lastBackendClosedAcknowledged: Bool? { box.withLock { $0.lastBackendClosedAcknowledged } }
    var skippedRustReaderClose: Bool { box.withLock { $0.skippedRustReaderClose } }
    var seekTargets: [UInt64] { box.withLock { $0.seekTargets } }

    func setDeferActiveMediaOpen(_ deferOpen: Bool) {
        box.withLock { $0.deferActiveMediaOpen = deferOpen }
    }

    func setOnObservePositionHook(_ hook: (@Sendable () async -> Void)?) {
        box.withLock { $0.onObservePositionHook = hook }
    }

    /// Simulates Rust finishing async media open and publishing `active_media_generation == media_generation` (P1-6).
    func completeDeferredMediaOpen() throws {
        let env: UiSnapshotEnvelope = try box.withLock { s in
            let cur = s.snapshot
            let ready = MediaStageSnapshot(
                paneId: cur.paneId,
                mediaGeneration: cur.mediaGeneration,
                currentTarget: cur.currentTarget,
                groupIndex: cur.groupIndex,
                memberIndex: cur.memberIndex,
                playbackState: cur.playbackState,
                playbackIntent: cur.playbackIntent,
                positionMs: cur.positionMs,
                durationMs: cur.durationMs,
                volume: cur.volume,
                userMuted: cur.userMuted,
                closePhase: cur.closePhase,
                activeMediaGeneration: cur.mediaGeneration,
                pendingWork: cur.pendingWork
            )
            s.revision += 1
            s.snapshot = ready
            return UiSnapshotEnvelope(revision: s.revision, generation: ready.mediaGeneration, json: try UiJson.encode(ready))
        }
        stateChannel.yield(env)
    }

    private static func target(in sequence: MediaSequence, groupIndex: Int, memberIndex: Int) -> MediaOpenTarget? {
        switch sequence {
        case .empty:
            return nil
        case let .works(groups):
            guard groups.indices.contains(groupIndex), groups[groupIndex].members.indices.contains(memberIndex) else { return nil }
            return groups[groupIndex].members[memberIndex]
        case let .similarClusters(clusters):
            guard clusters.indices.contains(groupIndex), clusters[groupIndex].members.indices.contains(memberIndex) else { return nil }
            return clusters[groupIndex].members[memberIndex].target
        case let .flat(items):
            guard items.indices.contains(memberIndex) else { return nil }
            return items[memberIndex]
        }
    }

    private static func groupMemberCount(in sequence: MediaSequence, groupIndex: Int) -> Int {
        switch sequence {
        case .empty: return 0
        case let .works(groups): return groups.indices.contains(groupIndex) ? groups[groupIndex].members.count : 0
        case let .similarClusters(clusters): return clusters.indices.contains(groupIndex) ? clusters[groupIndex].members.count : 0
        case let .flat(items): return groupIndex == 0 ? items.count : 0
        }
    }

    private static func groupCount(in sequence: MediaSequence) -> Int {
        switch sequence {
        case .empty: return 0
        case let .works(groups): return groups.count
        case let .similarClusters(clusters): return clusters.count
        case .flat: return 1
        }
    }

    func emitRetireNativeMedia(generation: UInt64, taskId: UInt64 = 500) throws {
        let env: UiSnapshotEnvelope = try box.withLock { s in
            let work = PendingMediaStageWork(taskId: taskId, work: .retireNativeMedia(paneId: paneId, generation: generation))
            var cur = s.snapshot
            cur = MediaStageSnapshot(
                paneId: cur.paneId, mediaGeneration: cur.mediaGeneration, currentTarget: cur.currentTarget,
                playbackState: cur.playbackState, playbackIntent: cur.playbackIntent,
                positionMs: cur.positionMs, durationMs: cur.durationMs,
                volume: cur.volume, userMuted: cur.userMuted,
                closePhase: cur.closePhase, pendingWork: [work]
            )
            s.revision += 1
            s.snapshot = cur
            return UiSnapshotEnvelope(revision: s.revision, generation: cur.mediaGeneration, json: try UiJson.encode(cur))
        }
        stateChannel.yield(env)
    }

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

        if kind == "observe_position" {
            let hook = box.withLock { $0.onObservePositionHook }
            if let hook {
                await hook()
            }
        }

        let env: UiSnapshotEnvelope = try box.withLock { s in
            var cur = s.snapshot
            switch kind {
            case "open_target":
                if let targetObj = obj["target"],
                   let data = try? JSONSerialization.data(withJSONObject: targetObj),
                   let target = try? UiJson.decode(MediaOpenTarget.self, from: String(decoding: data, as: UTF8.self))
                {
                    s.sequence = .flat(items: [target])
                    s.groupIndex = 0
                    s.memberIndex = 0
                    let nextGen = cur.mediaGeneration + 1
                    cur = MediaStageSnapshot(
                        paneId: cur.paneId, mediaGeneration: nextGen, currentTarget: target,
                        playbackState: target.mediaKind.supportsAudio ? .playing : .paused,
                        playbackIntent: target.mediaKind.supportsAudio ? .playing : .paused,
                        positionMs: 0, durationMs: cur.durationMs,
                        volume: cur.volume, userMuted: cur.userMuted, closePhase: cur.closePhase,
                        activeMediaGeneration: s.deferActiveMediaOpen ? nil : nextGen,
                        pendingWork: cur.pendingWork
                    )
                }
            case "open_sequence":
                if let seqObj = obj["sequence"],
                   let data = try? JSONSerialization.data(withJSONObject: seqObj),
                   let seq = try? UiJson.decode(MediaSequence.self, from: String(decoding: data, as: UTF8.self))
                {
                    let gIdx = (obj["group_index"] as? Int) ?? 0
                    let mIdx = (obj["member_index"] as? Int) ?? 0
                    s.sequence = seq
                    s.groupIndex = gIdx
                    s.memberIndex = mIdx
                    let tgt = Self.target(in: seq, groupIndex: gIdx, memberIndex: mIdx)
                    let autoPlay = tgt?.mediaKind.supportsAudio ?? false
                    let nextGen = cur.mediaGeneration + 1
                    cur = MediaStageSnapshot(
                        paneId: cur.paneId, mediaGeneration: nextGen, currentTarget: tgt,
                        playbackState: autoPlay ? .playing : .paused,
                        playbackIntent: autoPlay ? .playing : .paused,
                        positionMs: 0, durationMs: cur.durationMs,
                        volume: cur.volume, userMuted: cur.userMuted, closePhase: cur.closePhase,
                        activeMediaGeneration: s.deferActiveMediaOpen ? nil : nextGen,
                        pendingWork: cur.pendingWork
                    )
                }
            case "navigate_next_item", "next_item":
                if let seq = s.sequence {
                    let countInGroup = Self.groupMemberCount(in: seq, groupIndex: s.groupIndex)
                    if s.memberIndex + 1 < countInGroup {
                        s.memberIndex += 1
                    } else if s.groupIndex + 1 < Self.groupCount(in: seq) {
                        s.groupIndex += 1
                        s.memberIndex = 0
                    }
                    let tgt = Self.target(in: seq, groupIndex: s.groupIndex, memberIndex: s.memberIndex)
                    let autoPlay = tgt?.mediaKind.supportsAudio ?? false
                    let nextGen = cur.mediaGeneration + 1
                    cur = MediaStageSnapshot(
                        paneId: cur.paneId, mediaGeneration: nextGen, currentTarget: tgt,
                        playbackState: autoPlay ? .playing : .paused,
                        playbackIntent: autoPlay ? .playing : .paused,
                        positionMs: 0, durationMs: cur.durationMs,
                        volume: cur.volume, userMuted: cur.userMuted, closePhase: cur.closePhase,
                        activeMediaGeneration: s.deferActiveMediaOpen ? nil : nextGen,
                        pendingWork: cur.pendingWork
                    )
                }
            case "navigate_prev_item", "prev_item":
                if let seq = s.sequence {
                    if s.memberIndex > 0 {
                        s.memberIndex -= 1
                    } else if s.groupIndex > 0 {
                        s.groupIndex -= 1
                        s.memberIndex = max(0, Self.groupMemberCount(in: seq, groupIndex: s.groupIndex) - 1)
                    }
                    let tgt = Self.target(in: seq, groupIndex: s.groupIndex, memberIndex: s.memberIndex)
                    let autoPlay = tgt?.mediaKind.supportsAudio ?? false
                    let nextGen = cur.mediaGeneration + 1
                    cur = MediaStageSnapshot(
                        paneId: cur.paneId, mediaGeneration: nextGen, currentTarget: tgt,
                        playbackState: autoPlay ? .playing : .paused,
                        playbackIntent: autoPlay ? .playing : .paused,
                        positionMs: 0, durationMs: cur.durationMs,
                        volume: cur.volume, userMuted: cur.userMuted, closePhase: cur.closePhase,
                        activeMediaGeneration: s.deferActiveMediaOpen ? nil : nextGen,
                        pendingWork: cur.pendingWork
                    )
                }
            case "navigate_next_work", "next_work":
                if let seq = s.sequence, s.groupIndex + 1 < Self.groupCount(in: seq) {
                    s.groupIndex += 1
                    s.memberIndex = 0
                    let tgt = Self.target(in: seq, groupIndex: s.groupIndex, memberIndex: s.memberIndex)
                    let autoPlay = tgt?.mediaKind.supportsAudio ?? false
                    let nextGen = cur.mediaGeneration + 1
                    cur = MediaStageSnapshot(
                        paneId: cur.paneId, mediaGeneration: nextGen, currentTarget: tgt,
                        playbackState: autoPlay ? .playing : .paused,
                        playbackIntent: autoPlay ? .playing : .paused,
                        positionMs: 0, durationMs: cur.durationMs,
                        volume: cur.volume, userMuted: cur.userMuted, closePhase: cur.closePhase,
                        activeMediaGeneration: s.deferActiveMediaOpen ? nil : nextGen,
                        pendingWork: cur.pendingWork
                    )
                }
            case "navigate_prev_work", "prev_work":
                if let seq = s.sequence, s.groupIndex > 0 {
                    s.groupIndex -= 1
                    s.memberIndex = 0
                    let tgt = Self.target(in: seq, groupIndex: s.groupIndex, memberIndex: s.memberIndex)
                    let autoPlay = tgt?.mediaKind.supportsAudio ?? false
                    let nextGen = cur.mediaGeneration + 1
                    cur = MediaStageSnapshot(
                        paneId: cur.paneId, mediaGeneration: nextGen, currentTarget: tgt,
                        playbackState: autoPlay ? .playing : .paused,
                        playbackIntent: autoPlay ? .playing : .paused,
                        positionMs: 0, durationMs: cur.durationMs,
                        volume: cur.volume, userMuted: cur.userMuted, closePhase: cur.closePhase,
                        activeMediaGeneration: s.deferActiveMediaOpen ? nil : nextGen,
                        pendingWork: cur.pendingWork
                    )
                }
            case "pause":
                cur = MediaStageSnapshot(
                    paneId: cur.paneId, mediaGeneration: cur.mediaGeneration, currentTarget: cur.currentTarget,
                    playbackState: .paused, playbackIntent: .paused,
                    positionMs: cur.positionMs, durationMs: cur.durationMs,
                    volume: cur.volume, userMuted: cur.userMuted, closePhase: cur.closePhase,
                    activeMediaGeneration: cur.activeMediaGeneration,
                    pendingWork: cur.pendingWork
                )
            case "play":
                cur = MediaStageSnapshot(
                    paneId: cur.paneId, mediaGeneration: cur.mediaGeneration, currentTarget: cur.currentTarget,
                    playbackState: .playing, playbackIntent: .playing,
                    positionMs: cur.positionMs, durationMs: cur.durationMs,
                    volume: cur.volume, userMuted: cur.userMuted, closePhase: cur.closePhase,
                    activeMediaGeneration: cur.activeMediaGeneration,
                    pendingWork: cur.pendingWork
                )
            case "seek":
                let targetMs = (obj["target_ms"] as? UInt64) ?? UInt64((obj["target_ms"] as? Int) ?? 0)
                s.seekTargets.append(targetMs)
                cur = MediaStageSnapshot(
                    paneId: cur.paneId, mediaGeneration: cur.mediaGeneration, currentTarget: cur.currentTarget,
                    playbackState: cur.playbackState, playbackIntent: cur.playbackIntent,
                    positionMs: targetMs, durationMs: cur.durationMs,
                    volume: cur.volume, userMuted: cur.userMuted, closePhase: cur.closePhase,
                    activeMediaGeneration: cur.activeMediaGeneration,
                    pendingWork: cur.pendingWork
                )
            case "observe_position":
                let obsGen = (obj["media_generation"] as? UInt64) ?? UInt64((obj["media_generation"] as? Int) ?? 0)
                if obsGen == cur.mediaGeneration {
                    let posMs = (obj["position_ms"] as? UInt64) ?? UInt64((obj["position_ms"] as? Int) ?? 0)
                    cur = MediaStageSnapshot(
                        paneId: cur.paneId, mediaGeneration: cur.mediaGeneration, currentTarget: cur.currentTarget,
                        playbackState: cur.playbackState, playbackIntent: cur.playbackIntent,
                        positionMs: posMs, durationMs: cur.durationMs,
                        volume: cur.volume, userMuted: cur.userMuted, closePhase: cur.closePhase,
                        activeMediaGeneration: cur.activeMediaGeneration,
                        pendingWork: cur.pendingWork
                    )
                }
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
            case "native_media_retired":
                cur = MediaStageSnapshot(
                    paneId: cur.paneId, mediaGeneration: cur.mediaGeneration + 1, currentTarget: cur.currentTarget,
                    playbackState: .paused, playbackIntent: .paused,
                    closePhase: cur.closePhase, pendingWork: []
                )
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
                let ack = (obj["acknowledged"] as? Bool) ?? true
                let backendErrs: [UiError]
                if let errObj = obj["error"], !(errObj is NSNull),
                   let data = try? JSONSerialization.data(withJSONObject: errObj),
                   let decodedErr = try? UiJson.decode(UiError.self, from: String(decoding: data, as: UTF8.self))
                {
                    backendErrs = [decodedErr]
                } else if !ack {
                    backendErrs = [UiError(code: .unavailable, message: "backend close unacknowledged")]
                } else {
                    backendErrs = []
                }
                s.lastBackendClosedAcknowledged = ack
                s.skippedRustReaderClose = !ack
                let report = MediaStageCloseReport(
                    paneId: paneId,
                    readErrors: [],
                    backendErrors: backendErrs,
                    cleanupErrors: [],
                    coalescedCloseRequests: 0,
                    skippedRustReaderClose: !ack
                )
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
        let report: UiCloseReport = box.withLock { s in
            if case let .closed(r) = s.snapshot.closePhase {
                let errs = (r.readErrors + r.backendErrors + r.cleanupErrors).map(\.message)
                return UiCloseReport(clean: r.isClean, errors: errs)
            }
            return UiCloseReport(clean: true, errors: [])
        }
        stateChannel.finish()
        factChannel.finish()
        return report
    }
}

private final class ContractThumbnailsDriver: UiThumbnailsDriver, @unchecked Sendable {
    struct State {
        var revision: UInt64 = 1
        var nextTaskId: UInt64 = 1
        var decodedKeys: [ThumbnailKey] = []
        var pendingWork: [PendingThumbnailWork] = []
    }

    private let box = LockedBox(State())
    private let stateChannel = StreamChannel<UiSnapshotEnvelope>()
    private let factChannel = StreamChannel<UiFactEvent>()

    var decodedKeys: [ThumbnailKey] { box.withLock { $0.decodedKeys } }

    private func makeSnapshot(s: State) throws -> UiSnapshotEnvelope {
        let pendingJson = try UiJson.encode(s.pendingWork)
        let json = """
        {"viewport_id":"v","generation":\(s.revision),"budget":{"max_active_players":2,"max_concurrent_decodes":4,"max_visible_output_leases":32,"max_decoded_pixel_bytes":67108864,"max_cache_bytes":268435456,"cache_low_watermark_bytes":134217728},"active_players":0,"visible_keys":[],"prefetch_keys":[],"ready_leases":[],"in_flight_visible":0,"in_flight_prefetch":0,"decoded_pixel_bytes":0,"cache_bytes":0,"cancelled_obsolete_count":0,"late_discarded_count":0,"closed":false,"pending_work":\(pendingJson)}
        """
        return UiSnapshotEnvelope(revision: s.revision, generation: 1, json: json)
    }

    func snapshot() throws -> UiSnapshotEnvelope {
        try box.withLock { try makeSnapshot(s: $0) }
    }
    func states() -> UniFfiStream<UiSnapshotEnvelope> { stateChannel.stream() }
    func facts() -> UniFfiStream<UiFactEvent> { factChannel.stream() }

    func dispatchJson(intentJson: String) async throws -> UiSnapshotEnvelope {
        let obj = try JSONSerialization.jsonObject(with: Data(intentJson.utf8)) as? [String: Any] ?? [:]
        let kind = obj["kind"] as? String ?? ""
        let env: UiSnapshotEnvelope = try box.withLock { s in
            if kind == "set_viewport",
               let visibleArr = obj["visible"] as? [[String: Any]],
               let viewportId = obj["viewport_id"] as? String
            {
                let gen = (obj["generation"] as? UInt64) ?? 1
                var newWork: [PendingThumbnailWork] = []
                for raw in visibleArr {
                    let data = try JSONSerialization.data(withJSONObject: raw)
                    let req = try UiJson.decode(ThumbnailRequest.self, from: String(decoding: data, as: UTF8.self))
                    if !s.decodedKeys.contains(req.key) {
                        let taskId = s.nextTaskId
                        s.nextTaskId += 1
                        newWork.append(PendingThumbnailWork(
                            taskId: taskId,
                            work: .decodeThumbnail(viewportId: viewportId, generation: gen, priority: .visible, request: req)
                        ))
                    }
                }
                s.pendingWork = newWork
                s.revision += 1
            }
            return try makeSnapshot(s: s)
        }
        stateChannel.yield(env)
        return env
    }

    func pendingWorkJson() throws -> String {
        try box.withLock { try UiJson.encode($0.pendingWork) }
    }

    func completeWorkJson(taskId: UInt64, replyJson: String) async throws -> UiSnapshotEnvelope {
        let obj = try JSONSerialization.jsonObject(with: Data(replyJson.utf8)) as? [String: Any] ?? [:]
        let kind = obj["kind"] as? String ?? ""
        let env: UiSnapshotEnvelope = try box.withLock { s in
            s.pendingWork.removeAll { $0.taskId == taskId }
            if kind == "decoded",
               let rawKey = obj["key"],
               let data = try? JSONSerialization.data(withJSONObject: rawKey),
               let key = try? UiJson.decode(ThumbnailKey.self, from: String(decoding: data, as: UTF8.self))
            {
                s.decodedKeys.append(key)
            }
            s.revision += 1
            return try makeSnapshot(s: s)
        }
        stateChannel.yield(env)
        return env
    }

    func close() async throws -> UiCloseReport { stateChannel.finish(); factChannel.finish(); return UiCloseReport(clean: true, errors: []) }
}

private final class ContractConnectionDriver: UiConnectionDriver, @unchecked Sendable {
    struct State {
        var revision: UInt64 = 1
        var snapshot: ConnectionSnapshot
        var receivedIntentKinds: [String] = []
    }

    private let box: LockedBox<State>
    private let stateChannel = StreamChannel<UiSnapshotEnvelope>()
    private let factChannel = StreamChannel<UiFactEvent>()

    init(initial: ConnectionSnapshot = ConnectionSnapshot()) {
        self.box = LockedBox(State(revision: 1, snapshot: initial))
    }

    var receivedIntentKinds: [String] { box.withLock { $0.receivedIntentKinds } }

    func push(_ snapshot: ConnectionSnapshot) {
        let env: UiSnapshotEnvelope? = box.withLock { s in
            s.revision += 1
            s.snapshot = snapshot
            return try? UiSnapshotEnvelope(revision: s.revision, generation: 1, json: UiJson.encode(snapshot))
        }
        if let env { stateChannel.yield(env) }
    }

    func emitFact(_ fact: UiFactEvent) {
        factChannel.yield(fact)
    }

    func snapshot() throws -> UiSnapshotEnvelope {
        try box.withLock { UiSnapshotEnvelope(revision: $0.revision, generation: 1, json: try UiJson.encode($0.snapshot)) }
    }
    func states() -> UniFfiStream<UiSnapshotEnvelope> { stateChannel.stream() }
    func facts() -> UniFfiStream<UiFactEvent> { factChannel.stream() }

    func dispatchJson(intentJson: String) async throws -> UiSnapshotEnvelope {
        let obj = try JSONSerialization.jsonObject(with: Data(intentJson.utf8)) as? [String: Any] ?? [:]
        let kind = obj["kind"] as? String ?? ""
        let env: UiSnapshotEnvelope = try box.withLock { s in
            s.receivedIntentKinds.append(kind)
            let cur = s.snapshot
            switch kind {
            case "connect":
                s.snapshot = ConnectionSnapshot(
                    nodeId: cur.nodeId,
                    workspaceId: cur.workspaceId,
                    routeGeneration: cur.routeGeneration + 1,
                    phase: .connected,
                    capabilities: cur.capabilities,
                    remoteConfirmedWatermark: cur.remoteConfirmedWatermark,
                    syncCommits: cur.syncCommits,
                    reconcilingCommands: cur.reconcilingCommands,
                    lastError: nil,
                    closed: false
                )
            case "disconnect":
                s.snapshot = ConnectionSnapshot(
                    nodeId: cur.nodeId,
                    workspaceId: cur.workspaceId,
                    routeGeneration: cur.routeGeneration + 1,
                    phase: .offline,
                    capabilities: cur.capabilities,
                    remoteConfirmedWatermark: cur.remoteConfirmedWatermark,
                    syncCommits: cur.syncCommits,
                    reconcilingCommands: cur.reconcilingCommands,
                    lastError: nil,
                    closed: false
                )
            default:
                break
            }
            s.revision += 1
            return UiSnapshotEnvelope(revision: s.revision, generation: 1, json: try UiJson.encode(s.snapshot))
        }
        stateChannel.yield(env)
        return env
    }

    func close() async throws -> UiCloseReport { stateChannel.finish(); factChannel.finish(); return UiCloseReport(clean: true, errors: []) }
}

private final class SpyManagementDriver: UiManagementDriver, @unchecked Sendable {
    let label: String
    private let stateChannel = StreamChannel<UiSnapshotEnvelope>()
    private let factChannel = StreamChannel<UiFactEvent>()
    private let closedBox = LockedBox(false)

    init(label: String) {
        self.label = label
    }

    var isClosed: Bool { closedBox.withLock { $0 } }

    func snapshot() throws -> UiSnapshotEnvelope {
        UiSnapshotEnvelope(revision: 1, generation: 1, json: try UiJson.encode(ManagementSnapshot()))
    }
    func states() -> UniFfiStream<UiSnapshotEnvelope> { stateChannel.stream() }
    func facts() -> UniFfiStream<UiFactEvent> { factChannel.stream() }
    func dispatchJson(intentJson: String) async throws -> UiSnapshotEnvelope { try snapshot() }
    func dispatchSubscriptionJson(intentJson: String) async throws -> UiSnapshotEnvelope { try snapshot() }
    func dispatchRouteJson(intentJson: String) async throws -> UiSnapshotEnvelope { try snapshot() }
    func dispatchActivityJson(intentJson: String) async throws -> UiSnapshotEnvelope { try snapshot() }
    func close() async throws -> UiCloseReport {
        closedBox.withLock { $0 = true }
        stateChannel.finish()
        factChannel.finish()
        return UiCloseReport(clean: true, errors: [])
    }
}

private final class SpyAuxiliaryLibraryHandle: CloseableLibraryHandle, @unchecked Sendable {
    private let outcome: AuxiliaryLibraryCloseOutcome
    private let closedBox = LockedBox(false)

    init(firstError: String? = nil, cleanupErrors: [String] = []) {
        self.outcome = AuxiliaryLibraryCloseOutcome(firstError: firstError, cleanupErrors: cleanupErrors)
    }

    var isClosed: Bool { closedBox.withLock { $0 } }

    func closeAuxiliaryLibrary() async throws -> AuxiliaryLibraryCloseOutcome {
        closedBox.withLock { $0 = true }
        return outcome
    }
}

private final class ContractSaveAsEditorDriver: UiViewEditorDriver, @unchecked Sendable {
    private let sourceViewId: String
    private let factChannel = StreamChannel<UiFactEvent>()
    private let stateChannel = StreamChannel<UiSnapshotEnvelope>()
    private let savedCounter = LockedBox(0)

    init(sourceViewId: String) {
        self.sourceViewId = sourceViewId
    }

    func snapshot() throws -> UiSnapshotEnvelope {
        let snap = ViewEditorSnapshot(
            originalItemId: sourceViewId,
            draft: ViewSpec(name: "Editor Draft", source: .works, presentation: ViewPresentation(layout: .list)),
            permissions: EditorPermissions(canWriteViews: true, canPublishMounts: false)
        )
        return UiSnapshotEnvelope(revision: 1, generation: 1, json: try UiJson.encode(snap))
    }
    func states() -> UniFfiStream<UiSnapshotEnvelope> { stateChannel.stream() }
    func facts() -> UniFfiStream<UiFactEvent> { factChannel.stream() }

    func dispatchJson(intentJson: String) async throws -> UiSnapshotEnvelope {
        let obj = try JSONSerialization.jsonObject(with: Data(intentJson.utf8)) as? [String: Any] ?? [:]
        if (obj["kind"] as? String) == "save_as" {
            let newName = (obj["new_name"] as? String) ?? "Copy"
            let num = savedCounter.withLock { c -> Int in c += 1; return c }
            let newId = "view-new-\(sourceViewId)-\(num)"
            let record = ViewRecord(
                itemId: newId,
                spec: ViewSpec(name: newName, source: .works, presentation: ViewPresentation(layout: .list)),
                enabled: true
            )
            let recordJson = try UiJson.encode(record)
            let factJson = #"{"kind":"saved_as_new_view","item_id":"\#(newId)","record":\#(recordJson),"open_unpinned_tab":true}"#
            factChannel.yield(UiFactEvent(kind: "saved_as_new_view", json: factJson))
        }
        return try snapshot()
    }

    func close() async throws -> UiCloseReport {
        stateChannel.finish()
        factChannel.finish()
        return UiCloseReport(clean: true, errors: [])
    }
}

private final class ContractAppDriver: UiAppDriver, @unchecked Sendable {
    let workspace: ContractWorkspaceDriver
    let actionCenter = ContractActionCenterDriver()
    let connection: ContractConnectionDriver
    let thumbnails = ContractThumbnailsDriver()
    let viewDrivers: LockedBox<[String: ContractViewDriver]>
    let inspectorDrivers = LockedBox<[ContractInspectorDriver]>([])
    let mediaDrivers = LockedBox<[String: ContractMediaStageDriver]>([:])
    let targetStatusBox: LockedBox<TargetStatusSnapshot>
    let openedContextPayloads = LockedBox<[String: ViewOpenContextPayload]>([:])
    let sequenceProvider = LockedBox<(@Sendable (String?, UInt32?, String?) -> (MediaSequence, Int, Int))?>(nil)
    let openMediaSequenceFromViewCount = LockedBox(0)
    let lastSequenceOpenAnchor = LockedBox<(rowId: String?, memberIndex: UInt32?, fileId: String?)?>(nil)
    let openViewCallCountBySession = LockedBox<[String: Int]>([:])
    let openViewDelayMs = LockedBox<UInt64>(0)
    let deferMediaOpenForNewStages = LockedBox(false)
    let attachedManagementDrivers = LockedBox<[SpyManagementDriver]>([])
    let pairedLibraryAttachments = LockedBox<[(nodeId: String, token: String, workspaceId: String)]>([])
    let nextManagementAttachError = LockedBox<Error?>(nil)

    init(
        workspace: ContractWorkspaceDriver,
        views: [String: ContractViewDriver] = [:],
        connection: ContractConnectionDriver = ContractConnectionDriver(),
        targetStatus: TargetStatusSnapshot = TargetStatusSnapshot(
            libraryNodeId: "apple-local",
            workspaceId: "default",
            libraryIsRemote: false,
            remoteSyncConfigured: false,
            remoteSyncNodeId: nil,
            managementNodeId: nil,
            capabilities: Capabilities(
                localLibrary: true,
                localManagement: true,
                remoteMedia: false,
                remoteManagement: false,
                searchReady: true
            ),
            readOnlyCeiling: false,
            canWriteViews: true
        )
    ) {
        self.workspace = workspace
        self.connection = connection
        self.viewDrivers = LockedBox(views)
        self.targetStatusBox = LockedBox(targetStatus)
    }

    func openWorkspaceDriver(persistedJson: String?, storePath: String?) throws -> any UiWorkspaceDriver { workspace }
    func openActionCenterDriver() throws -> any UiActionCenterDriver { actionCenter }
    func openConnectionDriver() throws -> any UiConnectionDriver { connection }
    func openThumbnailsDriver() throws -> any UiThumbnailsDriver { thumbnails }

    func openViewDriver(sessionId: String, viewId: String, specJson: String?) async throws -> any UiViewDriver {
        try await openViewWithContextDriver(sessionId: sessionId, viewId: viewId, specJson: specJson, contextJson: nil)
    }

    func openViewWithContextDriver(sessionId: String, viewId: String, specJson: String?, contextJson: String?) async throws -> any UiViewDriver {
        openViewCallCountBySession.withLock { $0[sessionId, default: 0] += 1 }
        let delay = openViewDelayMs.withLock { $0 }
        if delay > 0 {
            try await Task.sleep(for: .milliseconds(Int(delay)))
        }
        let decodedCtx = contextJson.flatMap { try? UiJson.decode(ViewOpenContextPayload.self, from: $0) }
        if let decodedCtx {
            openedContextPayloads.withLock { $0[sessionId] = decodedCtx }
        }
        return viewDrivers.withLock { map in
            if let existing = map[sessionId] { return existing }
            let searchState: SearchUiState
            if let q = decodedCtx?.searchQuery, !q.isEmpty {
                searchState = SearchUiState(isActive: true, inputExpanded: false, queryText: q, readiness: .ready, restoreContext: nil)
            } else {
                searchState = SearchUiState()
            }
            let created = ContractViewDriver(initial: ViewSnapshot(
                sessionId: sessionId,
                viewId: viewId,
                title: viewId,
                layout: decodedCtx?.layout ?? .list,
                rows: [
                    ViewRow(rowId: "row-hit-1", workId: "work-1", title: "Cyberpunk Hit 1"),
                    ViewRow(rowId: "row-hit-2", workId: "work-2", title: "Cyberpunk Hit 2"),
                ],
                selection: decodedCtx?.selection,
                anchor: decodedCtx?.anchor,
                search: searchState
            ))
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
        let deferOpen = deferMediaOpenForNewStages.withLock { $0 }
        return mediaDrivers.withLock { map in
            if let existing = map[paneId] { return existing }
            let created = ContractMediaStageDriver(paneId: paneId, deferActiveMediaOpen: deferOpen)
            map[paneId] = created
            return created
        }
    }

    func openViewEditorDriver(existingViewId: String?, canPublishMounts: Bool) async throws -> any UiViewEditorDriver {
        ContractSaveAsEditorDriver(sourceViewId: existingViewId ?? "new")
    }

    func attachManagementUnixDriver(managementSock: String, workspaceId: String) throws -> any UiManagementDriver {
        if let err = nextManagementAttachError.withLock({ $0 }) {
            throw err
        }
        let status = targetStatusBox.withLock { $0 }
        guard status.localManagementAuthorized else {
            throw UiError(code: .permissionDenied, message: "Local management disabled")
        }
        let spy = SpyManagementDriver(label: "unix:\(managementSock)")
        attachedManagementDrivers.withLock { $0.append(spy) }
        return spy
    }

    func attachManagementPairedDriver(managementToken: String, workspaceId: String) throws -> any UiManagementDriver {
        if let err = nextManagementAttachError.withLock({ $0 }) {
            throw err
        }
        let status = targetStatusBox.withLock { $0 }
        guard status.remoteManagementAuthorized else {
            throw UiError(code: .permissionDenied, message: "Remote management disabled")
        }
        let spy = SpyManagementDriver(label: "paired:\(workspaceId)")
        attachedManagementDrivers.withLock { $0.append(spy) }
        return spy
    }

    func attachManagementPairedLibraryDriver(
        managementNodeId: String,
        pairedLibrary: TroveLibrary,
        managementToken: String,
        workspaceId: String
    ) async throws -> any UiManagementDriver {
        if let err = nextManagementAttachError.withLock({ $0 }) {
            throw err
        }
        let status = targetStatusBox.withLock { $0 }
        guard status.remoteManagementAuthorized else {
            throw UiError(code: .permissionDenied, message: "Remote management disabled")
        }
        pairedLibraryAttachments.withLock { $0.append((managementNodeId, managementToken, workspaceId)) }
        let spy = SpyManagementDriver(label: "pairedLib:\(managementNodeId)")
        attachedManagementDrivers.withLock { $0.append(spy) }
        return spy
    }

    func openMediaSequenceFromViewDriver(
        stage: any UiMediaStageDriver,
        view: any UiViewDriver,
        anchorRowId: String?,
        anchorMemberIndex: UInt32?,
        anchorFileId: String?,
        pageLimit: UInt32?
    ) async throws -> UiSnapshotEnvelope {
        openMediaSequenceFromViewCount.withLock { $0 += 1 }
        lastSequenceOpenAnchor.withLock { $0 = (anchorRowId, anchorMemberIndex, anchorFileId) }
        if let provider = sequenceProvider.withLock({ $0 }) {
            let (seq, gIdx, mIdx) = provider(anchorRowId, anchorMemberIndex, anchorFileId)
            let intentJson = try UiJson.encode(MediaStageIntent.openSequence(sequence: seq, groupIndex: gIdx, memberIndex: mIdx))
            return try await stage.dispatchJson(intentJson: intentJson)
        }
        return try stage.snapshot()
    }

    func targetStatusJson() throws -> String {
        try targetStatusBox.withLock { try UiJson.encode($0) }
    }

    func setManagementAuthorization(
        localManagement: Bool,
        remoteManagement: Bool,
        managementNodeId: String?
    ) async throws -> String {
        try targetStatusBox.withLock { cur in
            cur = TargetStatusSnapshot(
                libraryNodeId: cur.libraryNodeId,
                workspaceId: cur.workspaceId,
                libraryIsRemote: cur.libraryIsRemote,
                remoteSyncConfigured: cur.remoteSyncConfigured,
                remoteSyncNodeId: cur.remoteSyncNodeId,
                managementNodeId: managementNodeId,
                capabilities: Capabilities(
                    localLibrary: cur.capabilities.localLibrary,
                    localManagement: localManagement,
                    remoteMedia: cur.capabilities.remoteMedia,
                    remoteManagement: remoteManagement,
                    searchReady: cur.capabilities.searchReady
                ),
                readOnlyCeiling: cur.readOnlyCeiling,
                canWriteViews: cur.canWriteViews
            )
            return try UiJson.encode(cur)
        }
    }

    func setReadOnlyCeiling(readOnly: Bool) async throws -> String {
        try targetStatusBox.withLock { cur in
            cur = TargetStatusSnapshot(
                libraryNodeId: cur.libraryNodeId,
                workspaceId: cur.workspaceId,
                libraryIsRemote: cur.libraryIsRemote,
                remoteSyncConfigured: cur.remoteSyncConfigured,
                remoteSyncNodeId: cur.remoteSyncNodeId,
                managementNodeId: cur.managementNodeId,
                capabilities: cur.capabilities,
                readOnlyCeiling: readOnly,
                canWriteViews: !readOnly
            )
            return try UiJson.encode(cur)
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

        // A08 + 3A-P1-14: Sticky header tap dispatches Rust `sort_by_field` and ACTUALLY flips row order;
        // drag-resize and drag-reorder NEVER trigger sort!
        XCTAssertFalse(vp.stickyListHeader.isHidden)
        vp.stickyListHeader.simulateTapColumn(at: 0)
        try await eventually {
            vp.currentSnapshot?.activeSortField == "title"
                && vp.currentSnapshot?.activeSortDirection == .asc
                && vp.currentSnapshot?.rows.first?.rowId == "row-1"
        }
        XCTAssertEqual(vp.headerSortTriggerCount, 1)
        XCTAssertEqual(vp.lastSortedFieldKey, "title")

        // Second tap toggles to desc and actually reverses visible row order (`Work Title 40` first)!
        vp.stickyListHeader.simulateTapColumn(at: 0)
        try await eventually {
            vp.currentSnapshot?.activeSortDirection == .desc
                && vp.currentSnapshot?.rows.first?.rowId == "row-40"
        }
        XCTAssertEqual(vp.headerSortTriggerCount, 2)

        vp.stickyListHeader.simulateDragResizeColumn(at: 1, deltaWidth: 40)
        try await eventually { viewDriver.persistedWideColumns[1].width == 190 }
        XCTAssertEqual(vp.headerSortTriggerCount, 2, "Drag-resize must NEVER trigger column sort")

        vp.stickyListHeader.simulateDragReorderColumn(from: 1, to: 2)
        try await eventually { viewDriver.persistedWideColumns.map(\.fieldKey) == ["title", "rating", "author"] }
        XCTAssertEqual(vp.headerSortTriggerCount, 2, "Drag-reorder must NEVER trigger column sort")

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

        // 3A-P1-3: Assert REAL libmpv native audio properties (`mute` & `volume`) on BOTH MPVVideoBackend instances!
        let backend1 = try XCTUnwrap(stage1.videoBackend)
        let backend2 = try XCTUnwrap(stage2.videoBackend)
        let native1AfterTransfer = await backend1.nativeAudioState()
        let native2AfterTransfer = await backend2.nativeAudioState()
        XCTAssertTrue(native1AfterTransfer.muted, "Previous audio owner's libmpv mute property must be true")
        XCTAssertFalse(native2AfterTransfer.muted, "New audio owner's libmpv mute property must be false")
        XCTAssertEqual(native2AfterTransfer.volume, 0.75, accuracy: 0.02, "New audio owner's libmpv volume must match 0.75")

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

        let native2AfterReclaim = await backend2.nativeAudioState()
        let native1AfterReclaim = await backend1.nativeAudioState()
        XCTAssertTrue(native2AfterReclaim.muted, "Old audio owner pane-media-2 must be muted in libmpv")
        XCTAssertTrue(native1AfterReclaim.muted, "Manual user_muted pane-media-1 must remain muted in libmpv")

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

    // MARK: 3A-P1-7: Cross-Tab Pane Reparenting Updates Owning Tab Identity & Preserves Backend

    func testCrossTabReparentingUpdatesPaneTabIdentityAndPreservesMediaStage() async throws {
        let mp4 = FileManager.default.temporaryDirectory.appendingPathComponent("trove-xtab-\(UUID().uuidString).mp4")
        try await VideoFixture.write(to: mp4)
        tempURLs.append(mp4)

        let mediaPane = Pane(
            paneId: "pane-media-x",
            kind: .media(MediaPaneState(
                binding: nil, positionMs: 0, isPlaying: false, wasPlayingBeforeLeave: false,
                playerPinned: false, volume: 0.8, userMuted: false
            ))
        )
        let viewPaneA = Pane(paneId: "pane-view-a", kind: .view(ViewPaneState(sessionId: "sess-a", context: ViewPaneContext(viewId: "v-a"))))
        let viewPaneB = Pane(paneId: "pane-view-b", kind: .view(ViewPaneState(sessionId: "sess-b", context: ViewPaneContext(viewId: "v-b"))))

        let tabA = WorkspaceTab(
            tabId: "tab-a", title: "Tab A", pinState: .normal, kind: .independent(viewId: "v-a"),
            root: .split(id: "split-a", axis: .horizontal, ratio: 0.4, first: .leaf(viewPaneA), second: .leaf(mediaPane))
        )
        let tabB = WorkspaceTab(
            tabId: "tab-b", title: "Tab B", pinState: .normal, kind: .independent(viewId: "v-b"),
            root: .leaf(viewPaneB)
        )
        let ws = WorkspaceSnapshot(
            workspaceId: "ws-xtab", activeTabId: "tab-a", activeFixedEntry: nil,
            focusedPaneId: "pane-media-x", activeAudioPaneId: "pane-media-x",
            iconOnlyTabs: [], normalTabs: ["tab-a", "tab-b"], unpinnedTabs: [], fixedBottom: [],
            tabs: ["tab-a": tabA, "tab-b": tabB], closed: false
        )

        let appDriver = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: ws))
        let host = try UiHostController(appDriver: appDriver)
        self.host = host

        let treeVC = PaneTreeContainerViewController(host: host, layoutChrome: .zeroDividerNet)
        _ = try mountInWindow(treeVC, size: CGSize(width: 1000, height: 600))

        let mediaVC = try XCTUnwrap(treeVC.mediaStageController(for: "pane-media-x"))
        try await mediaVC.attachLocalFileSession(url: mp4, autoPlay: false)
        XCTAssertEqual(mediaVC.tabId, "tab-a")
        XCTAssertEqual(mediaVC.resolvedTabId, "tab-a")
        let originalBackend = try XCTUnwrap(mediaVC.videoBackend)

        // Drag pane-media-x from tab-a into tab-b!
        await treeVC.handleDrop(
            sourceTabId: "tab-a", sourcePaneId: "pane-media-x",
            targetTabId: "tab-b", targetPaneId: "pane-view-b",
            edge: .right
        )

        XCTAssertTrue(treeVC.mediaStageController(for: "pane-media-x") === mediaVC)
        XCTAssertTrue(mediaVC.videoBackend === originalBackend)
        XCTAssertEqual(mediaVC.tabId, "tab-b", "Cross-tab reparenting MUST update MediaStageViewController.tabId")
        XCTAssertEqual(mediaVC.resolvedTabId, "tab-b")
        XCTAssertEqual(host.currentTabId(forPaneId: "pane-media-x"), "tab-b")
    }

    // MARK: 3A-P0-3 & 3A-P0-5: RetireNativeMedia Before Replacement & Unacknowledged Backend Close Non-Clean Report

    func testRetireNativeMediaAndUnacknowledgedBackendCloseProtocol() async throws {
        let ws = makeSplitWorkspace(ratio: 0.35, mediaPaneCount: 1)
        let appDriver = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: ws))
        let host = try UiHostController(appDriver: appDriver)
        self.host = host

        let treeVC = PaneTreeContainerViewController(host: host, layoutChrome: .zeroDividerNet)
        _ = try mountInWindow(treeVC, size: CGSize(width: 1000, height: 600))

        let mediaVC = try XCTUnwrap(treeVC.mediaStageController(for: "pane-media-1"))
        let stageDriver = try XCTUnwrap(appDriver.mediaDrivers.withLock { $0["pane-media-1"] })

        // 1. Emit `retire_native_media` -> MediaStage releases native views & acknowledges `native_media_retired`!
        try stageDriver.emitRetireNativeMedia(generation: 1)
        try await eventually {
            stageDriver.completedReplies.contains("native_media_retired")
        }
        XCTAssertTrue(mediaVC.retiredNativeGenerations.contains(1))

        // 2. Simulate an unacknowledged MPV close end-to-end through MediaStageViewController -> host.closeAll():
        //    driver receives `backend_closed(acknowledged: false)`, skips CloseRustReader, and returns `clean: false`!
        mediaVC.simulateUnacknowledgedBackendCloseForTesting = true
        let closeReport = await host.closeAll()
        self.host = nil
        XCTAssertEqual(stageDriver.lastBackendClosedAcknowledged, false)
        XCTAssertTrue(stageDriver.skippedRustReaderClose)
        XCTAssertFalse(closeReport.clean, "Unacknowledged backend close MUST report clean == false")
        XCTAssertFalse(closeReport.errors.isEmpty)
    }

    // MARK: 3A-P0-1: Auth Revocation Invalidates All Sessions, Surfaces & Rejects Further Dispatches

    func testAuthorizationRevocationInvalidatesViewsInspectorsThumbnailsAndMedia() async throws {
        let ws = makeSplitWorkspace(ratio: 0.35, mediaPaneCount: 1)
        let viewSnap = ViewSnapshot(
            sessionId: "sess-view-1", viewId: "recent_imports", title: "Recent Imports",
            layout: .list, rows: [ViewRow(rowId: "r-1", workId: "w-1", title: "Protected Work")]
        )
        let viewDriver = ContractViewDriver(initial: viewSnap)
        let appDriver = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: ws), views: ["sess-view-1": viewDriver])
        let host = try UiHostController(appDriver: appDriver)
        self.host = host

        let treeVC = PaneTreeContainerViewController(host: host, layoutChrome: .zeroDividerNet)
        _ = try mountInWindow(treeVC, size: CGSize(width: 1000, height: 600))
        try await eventually { host.viewSnapshot(for: "sess-view-1")?.rows.count == 1 }

        _ = try host.ensureInspectorSession(paneId: "pane-view-1")
        XCTAssertFalse(host.isAuthorizationRevoked)

        // Revoke authorization via ConnectionSnapshot(.unauthorized) -> ALL protected caches immediately transition to empty permissionDenied!
        appDriver.connection.push(ConnectionSnapshot(phase: .unauthorized))
        try await eventually {
            host.isAuthorizationRevoked
                && host.viewSnapshot(for: "sess-view-1")?.phase == .permissionDenied
                && host.viewSnapshot(for: "sess-view-1")?.rows.isEmpty == true
                && host.inspectorSnapshot(for: "pane-view-1")?.phase == .permissionDenied
                && host.inspectorSnapshot(for: "pane-view-1")?.detail == nil
                && host.inspectorSnapshot(for: "pane-view-1")?.canRate == false
        }

        // Subsequent dispatches while revoked are rejected!
        let intentsBefore = viewDriver.receivedIntents.count
        _ = await host.dispatchView(sessionId: "sess-view-1", .select(rowId: "r-1"))
        XCTAssertEqual(viewDriver.receivedIntents.count, intentsBefore)
    }

    // MARK: 3A-P1-17: Nested Split Divider Ratio & Handle View Retention Across Layouts

    func testNestedSplitDividerRatioAndHandleRetention() async throws {
        let ws = makeSplitWorkspace(ratio: 0.35, mediaPaneCount: 2)
        let appDriver = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: ws))
        let host = try UiHostController(appDriver: appDriver)
        self.host = host

        let treeVC = PaneTreeContainerViewController(host: host, layoutChrome: .zeroDividerNet)
        _ = try mountInWindow(treeVC, size: CGSize(width: 1000, height: 600))

        let nestedDividerBefore = try XCTUnwrap(treeVC.dividerHandleView(for: "split-media"))
        // Compute ratio for nested vertical split whose union frame spans x=[350..1000], y=[0..600]:
        let computed = try XCTUnwrap(treeVC.computeNestedSplitRatio(
            splitId: "split-media",
            axis: .vertical,
            locationInCanvas: CGPoint(x: 500, y: 180)
        ))
        XCTAssertEqual(computed, 0.3, accuracy: 0.001, "Nested divider drag ratio must be computed strictly relative to split's union frame")

        // Relayout must retain the exact divider handle UIView instance (never breaking an active drag gesture!).
        _ = await host.dispatchWorkspace(.resizeSplit(tabId: "tab-main", splitId: "split-media", ratio: 0.3, commit: true))
        treeVC.view.setNeedsLayout()
        treeVC.view.layoutIfNeeded()
        let nestedDividerAfter = try XCTUnwrap(treeVC.dividerHandleView(for: "split-media"))
        XCTAssertTrue(nestedDividerBefore === nestedDividerAfter, "Divider handle UIView must be retained across layout passes")
    }

    // MARK: 3A-P1-15: Gallery Thumbnail Decode, Acknowledge & Render in GalleryTileCell

    func testGalleryThumbnailDecodeAcknowledgeAndRender() async throws {
        let mediaRef = MediaRef(
            fileId: "file-thumb-1", expectedHash: "hash-thumb-1", expectedSize: 2048,
            mediaType: "image/png", mediaKind: .image, width: 320, height: 240, durationMs: nil
        )
        let viewSnap = ViewSnapshot(
            sessionId: "sess-gal", viewId: "gallery_view", title: "Gallery",
            layout: .gallery,
            rows: [ViewRow(rowId: "row-g1", workId: "work-g1", title: "Gallery Shot", mediaRef: mediaRef)]
        )
        let pane = Pane(paneId: "pane-gal", kind: .view(ViewPaneState(sessionId: "sess-gal", context: ViewPaneContext(viewId: "gallery_view", layout: .gallery))))
        let ws = WorkspaceSnapshot(
            workspaceId: "ws-gal", activeTabId: "tab-gal", activeFixedEntry: nil, focusedPaneId: "pane-gal",
            activeAudioPaneId: nil, iconOnlyTabs: [], normalTabs: ["tab-gal"], unpinnedTabs: [], fixedBottom: [],
            tabs: ["tab-gal": WorkspaceTab(tabId: "tab-gal", title: "Gallery", pinState: .normal, kind: .independent(viewId: "gallery_view"), root: .leaf(pane))],
            closed: false
        )

        let viewDriver = ContractViewDriver(initial: viewSnap)
        let appDriver = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: ws), views: ["sess-gal": viewDriver])
        let host = try UiHostController(appDriver: appDriver)
        self.host = host

        // Inject deterministic 2x2 CGImage decoder simulating native ImageIO decode!
        host.thumbnailDecoder = { _ in
            let colorSpace = CGColorSpaceCreateDeviceRGB()
            let ctx = CGContext(
                data: nil, width: 2, height: 2, bitsPerComponent: 8, bytesPerRow: 8,
                space: colorSpace, bitmapInfo: CGImageAlphaInfo.premultipliedLast.rawValue
            )!
            ctx.setFillColor(UIColor.systemTeal.cgColor)
            ctx.fill(CGRect(x: 0, y: 0, width: 2, height: 2))
            return (ctx.makeImage()!, 16)
        }

        let treeVC = PaneTreeContainerViewController(host: host, layoutChrome: .zeroDividerNet)
        _ = try mountInWindow(treeVC, size: CGSize(width: 900, height: 600))

        let expectedKey = ThumbnailKey(fileHash: "hash-thumb-1", derivationKind: .imagePreview, pixelTier: .medium)
        try await eventually {
            appDriver.thumbnails.decodedKeys.contains(expectedKey) && host.decodedThumbnail(for: expectedKey) != nil
        }

        let vp = try XCTUnwrap(treeVC.viewPaneController(for: "pane-gal"))
        vp.galleryGridCollectionView.layoutIfNeeded()
        let firstCell = try XCTUnwrap(vp.galleryGridCollectionView.visibleCells.first as? GalleryTileCell)
        try await eventually { firstCell.thumbnailImageView.image != nil }
    }

    // MARK: Deliverable 1: Default Launch Restores Local Synced Library, Dual Targets & Offline Local Rating

    func testDefaultNoArgsLaunchRestoresLocalWorkspaceAndOfflineLocalMetadataRatingContinues() async throws {
        defer { TroveTargetProfile.clear() }
        TroveTargetProfile.clear()

        // 1. Regular launch without arguments MUST resolve default local synced library (never standalone-only landing)!
        let defaultConfig = TroveLaunchConfiguration.fromProcessArguments([], savedProfile: nil)
        XCTAssertNil(defaultConfig.platformSock)
        XCTAssertNotNil(defaultConfig.libraryRoot)
        XCTAssertTrue(defaultConfig.autoCreateDefaultLocalLibrary)

        let viewSnap = ViewSnapshot(
            sessionId: "sess-local",
            viewId: "recent_imports",
            title: "Recent Imports",
            layout: .list,
            rows: [ViewRow(rowId: "r-local-1", workId: "work-local-1", title: "Local Work 1")]
        )
        let pane = Pane(paneId: "pane-local", kind: .view(ViewPaneState(sessionId: "sess-local", context: ViewPaneContext(viewId: "recent_imports", layout: .list))))
        let ws = WorkspaceSnapshot(
            workspaceId: "default", activeTabId: "tab-local", activeFixedEntry: nil, focusedPaneId: "pane-local",
            activeAudioPaneId: nil, iconOnlyTabs: [], normalTabs: ["tab-local"], unpinnedTabs: [], fixedBottom: [],
            tabs: ["tab-local": WorkspaceTab(tabId: "tab-local", title: "Recent Imports", pinState: .normal, kind: .independent(viewId: "recent_imports"), root: .leaf(pane))],
            closed: false
        )
        let appDriver = ContractAppDriver(
            workspace: ContractWorkspaceDriver(initial: ws),
            views: ["sess-local": ContractViewDriver(initial: viewSnap)],
            targetStatus: TargetStatusSnapshot(
                libraryNodeId: "apple-local",
                workspaceId: "default",
                libraryIsRemote: false,
                remoteSyncConfigured: true,
                remoteSyncNodeId: "nas-main",
                managementNodeId: "exec-nas",
                capabilities: Capabilities(
                    localLibrary: true,
                    localManagement: false,
                    remoteMedia: true,
                    remoteManagement: true,
                    searchReady: true
                ),
                readOnlyCeiling: false,
                canWriteViews: true
            )
        )
        let sceneDelegate = TroveSceneDelegate()
        let scene = try XCTUnwrap(UIApplication.shared.connectedScenes.compactMap { $0 as? UIWindowScene }.first)
        let testWindow = UIWindow(windowScene: scene)
        testWindow.frame = CGRect(x: 0, y: 0, width: 1024, height: 640)
        sceneDelegate.window = testWindow
        self.window = testWindow

        var receivedConfig: TroveLaunchConfiguration?
        sceneDelegate.hostFactory = { cfg in
            receivedConfig = cfg
            return try UiHostController(appDriver: appDriver, launchConfiguration: cfg)
        }
        sceneDelegate.startLaunch(configuration: defaultConfig)
        try await eventually {
            sceneDelegate.workspaceRootController != nil && sceneDelegate.hostController != nil
        }
        let host = try XCTUnwrap(sceneDelegate.hostController)
        self.host = host
        XCTAssertEqual(receivedConfig?.libraryRoot, defaultConfig.libraryRoot)
        XCTAssertTrue(testWindow.rootViewController is WorkspaceRootViewController, "No-arg launch must mount unified WorkspaceRootViewController")

        let root = try XCTUnwrap(sceneDelegate.workspaceRootController)
        root.view.setNeedsLayout()
        root.view.layoutIfNeeded()

        // 2. Verify active target & sync status displayed clearly in Sidebar & ViewPane badges!
        try await eventually {
            root.sidebarController.targetStatusButton.accessibilityValue?.contains("nas-main") == true
                && root.paneTreeController.viewPaneController(for: "pane-local")?.connectionStatusBadgeLabel.text?.contains("exec-nas") == true
        }

        // 3. Configure independent management execution node via TargetConfigurationViewController (isolated defaults + secret store)!
        let suiteName = "trove.test.defaultLaunch.\(UUID().uuidString)"
        let isolatedDefaults = try XCTUnwrap(UserDefaults(suiteName: suiteName))
        defer { isolatedDefaults.removePersistentDomain(forName: suiteName) }
        let secretStore = InMemorySecretStore()

        let targetSheet = root.openTargetConfiguration(defaults: isolatedDefaults, secretStore: secretStore)
        targetSheet.loadViewIfNeeded()
        targetSheet.managementNodeField.text = "exec-cloud-2"
        targetSheet.localManagementSwitch.isOn = true
        targetSheet.remoteManagementSwitch.isOn = true
        targetSheet.readOnlyCeilingSwitch.isOn = false
        _ = await targetSheet.applyChanges()
        try await eventually {
            host.targetStatus?.managementNodeId == "exec-cloud-2"
                && host.targetStatus?.localManagementAuthorized == true
                && host.targetStatus?.remoteManagementAuthorized == true
        }

        // 4. Simulate NAS disconnect (.offline with pending sync count) -> local metadata browsing & rating MUST continue!
        let pendingCommits: [String: SyncCommitRecord] = [
            "c-1": SyncCommitRecord(commitId: "c-1", state: .pendingSync(localVersion: [ItemPeerVersion(peerId: "1", counter: 1)]), updatedAtMs: 1_000),
            "c-2": SyncCommitRecord(commitId: "c-2", state: .pendingSync(localVersion: [ItemPeerVersion(peerId: "1", counter: 2)]), updatedAtMs: 2_000),
        ]
        appDriver.connection.push(ConnectionSnapshot(phase: .offline, syncCommits: pendingCommits))
        try await eventually {
            root.sidebarController.targetStatusButton.accessibilityValue?.contains("Pending Sync (2)") == true
        }
        let vp = try XCTUnwrap(root.paneTreeController.viewPaneController(for: "pane-local"))
        let inspDriver = try XCTUnwrap(appDriver.inspectorDrivers.withLock { $0.first })
        try inspDriver.setSnapshot(InspectorSnapshot(
            generation: 1, phase: .ready,
            target: InspectorTarget(rowId: "r-local-1", itemId: nil, workId: "work-local-1", artifactId: nil, bindingId: nil, fileId: nil, expectedHash: nil, expectedSize: nil),
            detail: InspectorDetail(title: "Local Work 1", rating100: nil, disambiguation: .singleWork(workId: "work-local-1", workTitle: "Local Work 1", rating100: nil)),
            canPreview: true, canRate: true, ratingDisabledReason: nil, resolvedWorkId: "work-local-1"
        ))
        try await eventually { vp.inspectorController.isRatingInteractive }
        XCTAssertTrue(vp.inspectorController.dispatchRating(stars: 5), "Local rating must succeed even while remote NAS is offline")
        try await eventually { appDriver.actionCenter.dispatchedRateCount == 1 }
    }

    // MARK: Deliverable 2a: Section Headers (Date + 2-Level Similarity Band/Cluster) in BOTH List & Gallery

    func testSectionHeadersRenderInBothListAndGalleryForDatesAndSimilarityBands() async throws {
        // 1. Daily date sections (A03)
        let dateSections = [
            SectionSnapshot(sectionId: "sec-2026-12-18", level: 0, label: "2026-12-18", path: ["2026-12-18"], continuedFromPrevious: false, totalItems: 2),
            SectionSnapshot(sectionId: "sec-2026-12-17", level: 0, label: "2026-12-17", path: ["2026-12-17"], continuedFromPrevious: false, totalItems: 1),
        ]
        let dateRows = [
            ViewRow(rowId: "d1", workId: "w1", groupPath: ["2026-12-18"], title: "Day 18 A"),
            ViewRow(rowId: "d2", workId: "w2", groupPath: ["2026-12-18"], title: "Day 18 B"),
            ViewRow(rowId: "d3", workId: "w3", groupPath: ["2026-12-17"], title: "Day 17 A"),
        ]
        let viewSnap = ViewSnapshot(
            sessionId: "sess-sec",
            viewId: "recent_imports",
            title: "Recent Imports",
            layout: .list,
            sections: dateSections,
            rows: dateRows
        )
        let pane = Pane(paneId: "pane-sec", kind: .view(ViewPaneState(sessionId: "sess-sec", context: ViewPaneContext(viewId: "recent_imports", layout: .list))))
        let ws = WorkspaceSnapshot(
            workspaceId: "ws-sec", activeTabId: "tab-sec", activeFixedEntry: nil, focusedPaneId: "pane-sec",
            activeAudioPaneId: nil, iconOnlyTabs: [], normalTabs: ["tab-sec"], unpinnedTabs: [], fixedBottom: [],
            tabs: ["tab-sec": WorkspaceTab(tabId: "tab-sec", title: "Recent", pinState: .normal, kind: .independent(viewId: "recent_imports"), root: .leaf(pane))],
            closed: false
        )
        let viewDriver = ContractViewDriver(initial: viewSnap)
        let host = try UiHostController(appDriver: ContractAppDriver(workspace: ContractWorkspaceDriver(initial: ws), views: ["sess-sec": viewDriver]))
        self.host = host

        let root = WorkspaceRootViewController(host: host, layoutChrome: .zeroDividerNet)
        _ = try mountInWindow(root, size: CGSize(width: 960, height: 640))
        try await eventually { root.paneTreeController.viewPaneController(for: "pane-sec")?.renderedSections.count == 2 }
        let vp = try XCTUnwrap(root.paneTreeController.viewPaneController(for: "pane-sec"))
        vp.compactListCollectionView.layoutIfNeeded()

        // Verify List mode renders BOTH date section headers!
        XCTAssertEqual(vp.compactListCollectionView.numberOfSections, 2)
        XCTAssertEqual(vp.compactListCollectionView.numberOfItems(inSection: 0), 2)
        XCTAssertEqual(vp.compactListCollectionView.numberOfItems(inSection: 1), 1)
        let listHeader0 = try XCTUnwrap(vp.compactListCollectionView.supplementaryView(forElementKind: UICollectionView.elementKindSectionHeader, at: IndexPath(item: 0, section: 0)) as? ViewSectionHeaderView)
        let listHeader1 = try XCTUnwrap(vp.compactListCollectionView.supplementaryView(forElementKind: UICollectionView.elementKindSectionHeader, at: IndexPath(item: 0, section: 1)) as? ViewSectionHeaderView)
        XCTAssertEqual(listHeader0.titleLabel.text, "2026-12-18")
        XCTAssertEqual(listHeader1.titleLabel.text, "2026-12-17")

        // Switch to Gallery mode -> verify BOTH date section headers render in Gallery too!
        _ = await host.dispatchView(sessionId: "sess-sec", .setLayout(layout: .gallery))
        try await eventually { vp.currentSnapshot?.layout == .gallery }
        vp.galleryGridCollectionView.layoutIfNeeded()
        XCTAssertEqual(vp.galleryGridCollectionView.numberOfSections, 2)
        let galHeader0 = try XCTUnwrap(vp.galleryGridCollectionView.supplementaryView(forElementKind: UICollectionView.elementKindSectionHeader, at: IndexPath(item: 0, section: 0)) as? ViewSectionHeaderView)
        XCTAssertEqual(galHeader0.titleLabel.text, "2026-12-18")

        // 2. Two-level similarity band + cluster headers (A07/G01) in BOTH Gallery AND List!
        let simSections = [
            SectionSnapshot(sectionId: "sec-exact", level: 0, label: "Exact Matches", path: ["exact"], continuedFromPrevious: false, totalItems: 3),
            SectionSnapshot(sectionId: "sec-exact-c1", level: 1, label: "Cluster #1", path: ["exact", "c1"], continuedFromPrevious: false, totalItems: 2),
            SectionSnapshot(sectionId: "sec-exact-c2", level: 1, label: "Cluster #2", path: ["exact", "c2"], continuedFromPrevious: false, totalItems: 1),
            SectionSnapshot(sectionId: "sec-near", level: 0, label: "Near Matches", path: ["near"], continuedFromPrevious: false, totalItems: 1),
            SectionSnapshot(sectionId: "sec-near-c3", level: 1, label: "Cluster #3", path: ["near", "c3"], continuedFromPrevious: false, totalItems: 1),
        ]
        let simRows = [
            ViewRow(rowId: "s1", workId: "sw1", groupPath: ["exact", "c1"], title: "Exact A"),
            ViewRow(rowId: "s2", workId: "sw2", groupPath: ["exact", "c1"], title: "Exact B"),
            ViewRow(rowId: "s3", workId: "sw3", groupPath: ["exact", "c2"], title: "Exact C"),
            ViewRow(rowId: "s4", workId: "sw4", groupPath: ["near", "c3"], title: "Near A"),
        ]
        try viewDriver.pushCustomSnapshot { old in
            ViewSnapshot(
                sessionId: old.sessionId, viewId: "similar", title: "Similar",
                generation: old.generation + 1, layout: .gallery,
                sections: simSections, rows: simRows
            )
        }
        try await eventually { vp.renderedSections.count == 3 }
        vp.galleryGridCollectionView.layoutIfNeeded()
        XCTAssertEqual(vp.galleryGridCollectionView.numberOfSections, 3)
        let simGal0 = try XCTUnwrap(vp.galleryGridCollectionView.supplementaryView(forElementKind: UICollectionView.elementKindSectionHeader, at: IndexPath(item: 0, section: 0)) as? ViewSectionHeaderView)
        XCTAssertEqual(simGal0.ancestorLabel.text, "Exact Matches")
        XCTAssertEqual(simGal0.titleLabel.text, "Cluster #1")
        let simGal2 = try XCTUnwrap(vp.galleryGridCollectionView.supplementaryView(forElementKind: UICollectionView.elementKindSectionHeader, at: IndexPath(item: 0, section: 2)) as? ViewSectionHeaderView)
        XCTAssertEqual(simGal2.ancestorLabel.text, "Near Matches")
        XCTAssertEqual(simGal2.titleLabel.text, "Cluster #3")

        _ = await host.dispatchView(sessionId: "sess-sec", .setLayout(layout: .list))
        try await eventually { vp.currentSnapshot?.layout == .list }
        vp.compactListCollectionView.layoutIfNeeded()
        XCTAssertEqual(vp.compactListCollectionView.numberOfSections, 3)
        let simList0 = try XCTUnwrap(vp.compactListCollectionView.supplementaryView(forElementKind: UICollectionView.elementKindSectionHeader, at: IndexPath(item: 0, section: 0)) as? ViewSectionHeaderView)
        XCTAssertEqual(simList0.ancestorLabel.text, "Exact Matches")
        XCTAssertEqual(simList0.titleLabel.text, "Cluster #1")
    }

    // MARK: Deliverable 2b: Bidirectional Infinite Pagination Past Page 4 -> Page 5 (320+ Rows, 192-Row Sliding Window)

    func testBidirectionalInfinitePaginationPastPage4Steady192RowWindowZeroDropsOrDups() async throws {
        let totalRows = 320
        let allRows: [ViewRow] = (1...totalRows).map { idx in
            ViewRow(rowId: String(format: "row-%03d", idx), workId: "work-\(idx)", title: "Work #\(idx)")
        }
        let initialPage = Array(allRows[0..<64])
        let viewSnap = ViewSnapshot(
            sessionId: "sess-page",
            viewId: "recent_imports",
            title: "Recent Imports",
            generation: 1,
            phase: .ready,
            layout: .list,
            rows: initialPage,
            hasPrevious: false,
            hasNext: true,
            residentPageCount: 1,
            totalRows: UInt64(totalRows)
        )
        let pane = Pane(paneId: "pane-page", kind: .view(ViewPaneState(sessionId: "sess-page", context: ViewPaneContext(viewId: "recent_imports", layout: .list))))
        let ws = WorkspaceSnapshot(
            workspaceId: "ws-page", activeTabId: "tab-page", activeFixedEntry: nil, focusedPaneId: "pane-page",
            activeAudioPaneId: nil, iconOnlyTabs: [], normalTabs: ["tab-page"], unpinnedTabs: [], fixedBottom: [],
            tabs: ["tab-page": WorkspaceTab(tabId: "tab-page", title: "Recent", pinState: .normal, kind: .independent(viewId: "recent_imports"), root: .leaf(pane))],
            closed: false
        )
        let viewDriver = ContractViewDriver(initial: viewSnap, pagedDataset: allRows, pageSize: 64, maxResidentPages: 3)
        let host = try UiHostController(appDriver: ContractAppDriver(workspace: ContractWorkspaceDriver(initial: ws), views: ["sess-page": viewDriver]))
        self.host = host

        let root = WorkspaceRootViewController(host: host, layoutChrome: .zeroDividerNet)
        _ = try mountInWindow(root, size: CGSize(width: 960, height: 600))
        try await eventually { root.paneTreeController.viewPaneController(for: "pane-page")?.currentSnapshot?.rows.count == 64 }
        let vp = try XCTUnwrap(root.paneTreeController.viewPaneController(for: "pane-page"))

        var seenIds = Set(vp.currentSnapshot?.rows.map(\.rowId) ?? [])

        // Scroll sequentially through Page 2 (128), Page 3 (192), Page 4 (192 window: 65..256), AND Page 5 (192 window: 129..320)!
        let expectedEndRowIds = ["row-128", "row-192", "row-256", "row-320"]
        for expectedEnd in expectedEndRowIds {
            vp.compactListCollectionView.layoutIfNeeded()
            let bottomY = max(0, vp.compactListCollectionView.contentSize.height - vp.compactListCollectionView.bounds.height)
            vp.compactListCollectionView.contentOffset = CGPoint(x: 0, y: bottomY)
            vp.evaluatePaginationForCurrentScroll()
            try await eventually { vp.currentSnapshot?.rows.last?.rowId == expectedEnd }

            let currentIds = vp.currentSnapshot?.rows.map(\.rowId) ?? []
            XCTAssertEqual(Set(currentIds).count, currentIds.count, "Window must have zero duplicate rows at \(expectedEnd)")
            seenIds.formUnion(currentIds)
        }

        XCTAssertEqual(vp.currentSnapshot?.rows.count, 192, "Sliding 3-page window stays capped at 192 rows")
        XCTAssertEqual(vp.currentSnapshot?.rows.first?.rowId, "row-129")
        XCTAssertEqual(vp.currentSnapshot?.rows.last?.rowId, "row-320")
        XCTAssertEqual(vp.currentSnapshot?.hasNext, false)
        XCTAssertEqual(vp.currentSnapshot?.hasPrevious, true)
        XCTAssertEqual(seenIds.count, totalRows, "All 320 rows must be visited across pages 1..5 with zero drops")

        // Bidirectional upward pagination: scroll to top -> loads 65..256 -> scroll to top -> loads 1..192!
        for expectedFirst in ["row-065", "row-001"] {
            vp.compactListCollectionView.layoutIfNeeded()
            vp.compactListCollectionView.contentOffset = .zero
            vp.evaluatePaginationForCurrentScroll()
            try await eventually { vp.currentSnapshot?.rows.first?.rowId == expectedFirst }
            let currentIds = vp.currentSnapshot?.rows.map(\.rowId) ?? []
            XCTAssertEqual(Set(currentIds).count, currentIds.count)
        }
        XCTAssertEqual(vp.currentSnapshot?.hasPrevious, false)
    }

    // MARK: Deliverable 3: Column Mode Incremental Updates Preserve Ancestor Instances & Scroll Anchors (A02/A07)

    func testColumnModeIncrementalUpdatesPreserveAncestorColumnsAndScrollOffset() async throws {
        let rootRows = (0..<40).map { i in
            ViewRow(rowId: "dir-\(i)", binding: RowBinding(isDirectory: true), title: "Folder \(i)")
        }
        let initialColumns = ColumnNavigatorSnapshot(
            breadcrumbCollapsedAncestors: [],
            visibleColumnIndices: [0],
            columns: [ColumnState(columnIndex: 0, title: "Root", path: [], rows: rootRows)],
            inspectorFile: nil
        )
        let viewSnap = ViewSnapshot(
            sessionId: "sess-col-inc",
            viewId: "native",
            title: "Native",
            sourceKind: .directory,
            layout: .column,
            columnNavigator: initialColumns
        )
        let pane = Pane(paneId: "pane-col-inc", kind: .view(ViewPaneState(sessionId: "sess-col-inc", context: ViewPaneContext(viewId: "native", layout: .column))))
        let ws = WorkspaceSnapshot(
            workspaceId: "ws-col-inc", activeTabId: "tab-col-inc", activeFixedEntry: nil, focusedPaneId: "pane-col-inc",
            activeAudioPaneId: nil, iconOnlyTabs: [], normalTabs: ["tab-col-inc"], unpinnedTabs: [], fixedBottom: [],
            tabs: ["tab-col-inc": WorkspaceTab(tabId: "tab-col-inc", title: "Native", pinState: .normal, kind: .independent(viewId: "native"), root: .leaf(pane))],
            closed: false
        )
        let viewDriver = ContractViewDriver(initial: viewSnap)
        let host = try UiHostController(appDriver: ContractAppDriver(workspace: ContractWorkspaceDriver(initial: ws), views: ["sess-col-inc": viewDriver]))
        self.host = host

        let root = WorkspaceRootViewController(host: host, layoutChrome: .zeroDividerNet)
        _ = try mountInWindow(root, size: CGSize(width: 1280, height: 600))
        try await eventually { root.paneTreeController.viewPaneController(for: "pane-col-inc")?.renderedColumnCount == 1 }
        let vp = try XCTUnwrap(root.paneTreeController.viewPaneController(for: "pane-col-inc"))
        vp.view.layoutIfNeeded()

        let col0View = try XCTUnwrap(vp.columnView(at: 0))
        let col0Table = try XCTUnwrap(vp.columnTableView(at: 0))
        col0Table.layoutIfNeeded()
        col0Table.setContentOffset(CGPoint(x: 0, y: 240), animated: false)
        XCTAssertEqual(col0Table.contentOffset.y, 240, accuracy: 1.0)

        // Drill into dir-5 -> opens Column 1 WITHOUT recreating Column 0 or resetting its scroll offset!
        _ = await host.dispatchView(sessionId: "sess-col-inc", .columnSelectEntry(columnIndex: 0, rowId: "dir-5"))
        try await eventually { vp.renderedColumnCount == 2 }
        XCTAssertTrue(vp.columnView(at: 0) === col0View, "Column 0 view controller/view instance must be preserved across drilldown")
        XCTAssertTrue(vp.columnTableView(at: 0) === col0Table)
        XCTAssertEqual(col0Table.contentOffset.y, 240, accuracy: 1.0, "Column 0 scroll anchor must be preserved")

        let col1ViewBefore = try XCTUnwrap(vp.columnView(at: 1))
        // Drill into Column 1 -> opens Column 2 while keeping BOTH Column 0 and Column 1 intact!
        _ = await host.dispatchView(sessionId: "sess-col-inc", .columnSelectEntry(columnIndex: 1, rowId: "child-1"))
        try await eventually { vp.renderedColumnCount == 3 }
        XCTAssertTrue(vp.columnView(at: 0) === col0View)
        XCTAssertTrue(vp.columnView(at: 1) === col1ViewBefore)
        XCTAssertEqual(col0Table.contentOffset.y, 240, accuracy: 1.0)

        // Switch parent directory selection in Column 0 to dir-12 -> Column 0 STILL preserved, Column 1 replaced, Column 2 removed!
        _ = await host.dispatchView(sessionId: "sess-col-inc", .columnSelectEntry(columnIndex: 0, rowId: "dir-12"))
        try await eventually { vp.renderedColumnCount == 2 && vp.currentSnapshot?.columnNavigator?.columns.last?.title == "Folder-dir-12" }
        XCTAssertTrue(vp.columnView(at: 0) === col0View)
        XCTAssertEqual(col0Table.contentOffset.y, 240, accuracy: 1.0)
        XCTAssertFalse(vp.columnView(at: 1) === col1ViewBefore, "Changed parent selection must replace descendant column")
    }

    // MARK: Deliverable 4: Toolbar Save-As Creates New View ID (A05) & Re-Randomize Persists, Syncs Siblings, & Honors Read-Only (G02)

    func testToolbarSaveAsCreatesNewViewIdAndRerandomizeRefreshesSiblingsAndRespectsReadOnly() async throws {
        let rows = [
            ViewRow(rowId: "r-1", workId: "w-1", title: "Alpha"),
            ViewRow(rowId: "r-2", workId: "w-2", title: "Beta"),
            ViewRow(rowId: "r-3", workId: "w-3", title: "Gamma"),
        ]
        let caps = ViewCapabilities(canSearch: true, canRate: true, canEditView: true, canRerandomize: true)
        let snapA = ViewSnapshot(sessionId: "sess-rand-a", viewId: "random_stash", title: "Random Stash", capabilities: caps, layout: .list, rows: rows)
        let snapB = ViewSnapshot(sessionId: "sess-rand-b", viewId: "random_stash", title: "Random Stash", capabilities: caps, layout: .list, rows: rows)

        let paneA = Pane(paneId: "pane-rand-a", kind: .view(ViewPaneState(sessionId: "sess-rand-a", context: ViewPaneContext(viewId: "random_stash", layout: .list))))
        let paneB = Pane(paneId: "pane-rand-b", kind: .view(ViewPaneState(sessionId: "sess-rand-b", context: ViewPaneContext(viewId: "random_stash", layout: .list))))
        let mediaPane = Pane(paneId: "pane-media-keep", kind: .media(MediaPaneState(
            binding: MediaPaneBinding(title: "Active Video", rowId: "r-1", workId: "w-1", artifactId: nil, bindingId: nil, fileId: "f-vid-1", expectedHash: "h1", expectedSize: 100, aliasOccurrence: nil, mediaKind: .video),
            positionMs: 5000, isPlaying: true, wasPlayingBeforeLeave: false, playerPinned: false, volume: 1.0, userMuted: false
        )))
        let tab = WorkspaceTab(
            tabId: "tab-rand", title: "Random", pinState: .normal, kind: .independent(viewId: "random_stash"),
            root: .split(id: "s1", axis: .horizontal, ratio: 0.5, first: .split(id: "s2", axis: .vertical, ratio: 0.5, first: .leaf(paneA), second: .leaf(paneB)), second: .leaf(mediaPane))
        )
        let ws = WorkspaceSnapshot(
            workspaceId: "ws-rand", activeTabId: "tab-rand", activeFixedEntry: nil, focusedPaneId: "pane-rand-a",
            activeAudioPaneId: "pane-media-keep", iconOnlyTabs: [], normalTabs: ["tab-rand"], unpinnedTabs: [], fixedBottom: [],
            tabs: ["tab-rand": tab], closed: false
        )

        let driverA = ContractViewDriver(initial: snapA)
        let driverB = ContractViewDriver(initial: snapB)
        // Simulate Rust AppCoordinator::on_view_rerandomized refreshing sibling session B!
        driverA.setOnRerandomized { _ in
            try? driverB.pushCustomSnapshot { old in
                ViewSnapshot(
                    sessionId: old.sessionId, viewId: old.viewId, title: old.title,
                    generation: old.generation + 1, capabilities: old.capabilities, layout: old.layout,
                    rows: Array(old.rows.reversed())
                )
            }
        }
        let appDriver = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: ws), views: ["sess-rand-a": driverA, "sess-rand-b": driverB])
        let host = try UiHostController(appDriver: appDriver)
        self.host = host

        let root = WorkspaceRootViewController(host: host, layoutChrome: .zeroDividerNet)
        _ = try mountInWindow(root, size: CGSize(width: 1024, height: 640))
        try await eventually {
            root.paneTreeController.viewPaneController(for: "pane-rand-a")?.currentSnapshot?.rows.first?.rowId == "r-1"
                && root.paneTreeController.viewPaneController(for: "pane-rand-b")?.currentSnapshot?.rows.first?.rowId == "r-1"
        }
        let vpA = try XCTUnwrap(root.paneTreeController.viewPaneController(for: "pane-rand-a"))
        let vpB = try XCTUnwrap(root.paneTreeController.viewPaneController(for: "pane-rand-b"))

        // Start playback on media stage to prove Re-Randomize preserves active playback!
        _ = await host.dispatchMediaStage(paneId: "pane-media-keep", .play)

        // 1. Toolbar Re-Randomize calls `runActionJson("view.rerandomize")`, consumes ActionRequested, refreshes sibling B, preserves playback!
        var rerandFacts: [ViewReRandomizedFact] = []
        _ = host.observeViewRerandomized { rerandFacts.append($0) }
        _ = await vpA.triggerRerandomize()
        try await eventually {
            vpA.currentSnapshot?.rows.first?.rowId == "r-3"
                && vpB.currentSnapshot?.rows.first?.rowId == "r-3"
                && host.consumedViewActionRequests.contains(where: { $0.actionKey == "view.rerandomize" })
                && !rerandFacts.isEmpty
        }
        XCTAssertEqual(host.mediaStageSnapshot(for: "pane-media-keep")?.playbackState, .playing, "Re-randomize must preserve active playback")

        // 2. Toolbar Save-As creates a BRAND-NEW view ID (never duplicating `random_stash`) and opens a new tab!
        let savedRecord = await vpA.triggerSaveAs(newName: "Saved Random Copy")
        let created = try XCTUnwrap(savedRecord)
        XCTAssertNotEqual(created.itemId, "random_stash", "Toolbar Save-As MUST create a brand-new view ID")
        XCTAssertEqual(created.spec.name, "Saved Random Copy")
        try await eventually {
            host.workspaceSnapshot?.tabs.values.contains(where: {
                if case let .independent(vid) = $0.kind { return vid == created.itemId }
                return false
            }) == true
        }

        // 3. Read-only ceiling disables toolbar Save-As & Re-Randomize and rejects rerandomize without mutating seed!
        _ = await host.setReadOnlyCeiling(true)
        try await eventually {
            vpA.currentSnapshot?.readOnlyCeiling == true
                && !vpA.toolbarRerandomizeButton.isEnabled
                && !vpA.toolbarSaveAsButton.isEnabled
        }
        let countBefore = driverA.rerandomizeCount
        _ = await vpA.triggerRerandomize()
        XCTAssertEqual(driverA.rerandomizeCount, countBefore, "Read-only ceiling must block re-randomize mutation")
        try await eventually { host.lastErrorMessage?.contains("Read-only") == true }
    }

    // MARK: Deliverable 5: Authoritative Rating Refilter/Resort (No Hardcoded `removedFromFilter = false`, A06/F02)

    func testAuthoritativeRatingRefilterAndResortWithoutHardcodedRemovedFromFilterFalse() async throws {
        let unratedInitial = ViewSnapshot(
            sessionId: "sess-unrated", viewId: "unrated", title: "Unrated", layout: .list,
            rows: [
                ViewRow(rowId: "r-1", workId: "w-1", title: "Work 1"),
                ViewRow(rowId: "r-2", workId: "w-2", title: "Work 2"),
                ViewRow(rowId: "r-3", workId: "w-3", title: "Work 3"),
            ],
            selection: "r-2",
            anchor: ViewAnchor(rowId: "r-2", lastKnownKeys: nil)
        )
        let ratedInitial = ViewSnapshot(
            sessionId: "sess-rated", viewId: "rated", title: "Rated", layout: .list,
            rows: [
                ViewRow(rowId: "r-9", workId: "w-9", title: "Work 9", fields: [RowFieldValue(key: "work.rating100", format: .rating, value: .rating100(80))]),
            ]
        )
        let paneUnrated = Pane(paneId: "pane-unrated", kind: .view(ViewPaneState(sessionId: "sess-unrated", context: ViewPaneContext(viewId: "unrated", layout: .list))))
        let paneRated = Pane(paneId: "pane-rated", kind: .view(ViewPaneState(sessionId: "sess-rated", context: ViewPaneContext(viewId: "rated", layout: .list))))
        let paneMedia = Pane(paneId: "pane-media-rate", kind: .media(MediaPaneState(
            binding: nil, positionMs: 0, isPlaying: true, wasPlayingBeforeLeave: false, playerPinned: false, volume: 1.0, userMuted: false
        )))
        let tab = WorkspaceTab(
            tabId: "tab-rate", title: "Rate", pinState: .normal, kind: .independent(viewId: "unrated"),
            root: .split(id: "sr1", axis: .horizontal, ratio: 0.5, first: .split(id: "sr2", axis: .vertical, ratio: 0.5, first: .leaf(paneUnrated), second: .leaf(paneRated)), second: .leaf(paneMedia))
        )
        let ws = WorkspaceSnapshot(
            workspaceId: "ws-rate", activeTabId: "tab-rate", activeFixedEntry: nil, focusedPaneId: "pane-unrated",
            activeAudioPaneId: "pane-media-rate", iconOnlyTabs: [], normalTabs: ["tab-rate"], unpinnedTabs: [], fixedBottom: [],
            tabs: ["tab-rate": tab], closed: false
        )

        let unratedDriver = ContractViewDriver(initial: unratedInitial)
        let ratedDriver = ContractViewDriver(initial: ratedInitial)
        let appDriver = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: ws), views: ["sess-unrated": unratedDriver, "sess-rated": ratedDriver])

        // Simulate Rust AppCoordinator::on_action_receipt authoritatively refiltering `unrated` & resorting `rated`!
        appDriver.actionCenter.setOnRatingCommitted { workId, newRating in
            if workId == "w-2", let rating = newRating, rating > 0 {
                try? unratedDriver.pushCustomSnapshot { old in
                    ViewSnapshot(
                        sessionId: old.sessionId, viewId: old.viewId, title: old.title,
                        generation: old.generation + 1, layout: old.layout,
                        rows: old.rows.filter { $0.workId != "w-2" },
                        selection: "r-3",
                        anchor: ViewAnchor(rowId: "r-3", lastKnownKeys: nil)
                    )
                }
                try? ratedDriver.pushCustomSnapshot { old in
                    let inserted = ViewRow(rowId: "r-2", workId: "w-2", title: "Work 2", fields: [RowFieldValue(key: "work.rating100", format: .rating, value: .rating100(rating))])
                    return ViewSnapshot(
                        sessionId: old.sessionId, viewId: old.viewId, title: old.title,
                        generation: old.generation + 1, layout: old.layout,
                        rows: [inserted] + old.rows.filter { $0.workId != "w-2" }
                    )
                }
            } else if workId == "w-2", newRating == nil {
                try? unratedDriver.pushCustomSnapshot { old in
                    ViewSnapshot(
                        sessionId: old.sessionId, viewId: old.viewId, title: old.title,
                        generation: old.generation + 1, layout: old.layout,
                        rows: [
                            ViewRow(rowId: "r-1", workId: "w-1", title: "Work 1"),
                            ViewRow(rowId: "r-2", workId: "w-2", title: "Work 2"),
                            ViewRow(rowId: "r-3", workId: "w-3", title: "Work 3"),
                        ],
                        selection: "r-2",
                        anchor: ViewAnchor(rowId: "r-2", lastKnownKeys: nil)
                    )
                }
                try? ratedDriver.pushCustomSnapshot { old in
                    ViewSnapshot(
                        sessionId: old.sessionId, viewId: old.viewId, title: old.title,
                        generation: old.generation + 1, layout: old.layout,
                        rows: old.rows.filter { $0.workId != "w-2" }
                    )
                }
            }
        }

        let host = try UiHostController(appDriver: appDriver)
        self.host = host
        let root = WorkspaceRootViewController(host: host, layoutChrome: .zeroDividerNet)
        _ = try mountInWindow(root, size: CGSize(width: 1024, height: 640))
        try await eventually {
            root.paneTreeController.viewPaneController(for: "pane-unrated")?.currentSnapshot?.rows.count == 3
                && root.paneTreeController.viewPaneController(for: "pane-rated")?.currentSnapshot?.rows.count == 1
        }
        let vpUnrated = try XCTUnwrap(root.paneTreeController.viewPaneController(for: "pane-unrated"))
        let vpRated = try XCTUnwrap(root.paneTreeController.viewPaneController(for: "pane-rated"))
        _ = await host.dispatchMediaStage(paneId: "pane-media-rate", .play)

        try await eventually { appDriver.inspectorDrivers.withLock { $0.count >= 2 } }
        let readySnap = InspectorSnapshot(
            generation: 1, phase: .ready,
            target: InspectorTarget(rowId: "r-2", itemId: nil, workId: "w-2", artifactId: nil, bindingId: nil, fileId: nil, expectedHash: nil, expectedSize: nil),
            detail: InspectorDetail(title: "Work 2", rating100: nil, disambiguation: .singleWork(workId: "w-2", workTitle: "Work 2", rating100: nil)),
            canPreview: true, canRate: true, ratingDisabledReason: nil, resolvedWorkId: "w-2"
        )
        for inspDriver in appDriver.inspectorDrivers.withLock({ $0 }) {
            try inspDriver.setSnapshot(readySnap)
        }
        try await eventually { vpUnrated.inspectorController.isRatingInteractive }

        // Rate Work 2 as 5★ -> Rust removes it from `unrated` keeping anchor on `r-3`, inserts at top of `rated`,
        // preserves active playback, and Swift NEVER dispatches hardcoded `removedFromFilter = false`!
        XCTAssertTrue(vpUnrated.inspectorController.dispatchRating(stars: 5))
        try await eventually {
            vpUnrated.currentSnapshot?.rows.map(\.workId) == ["w-1", "w-3"]
                && vpUnrated.currentSnapshot?.anchor?.rowId == "r-3"
                && vpRated.currentSnapshot?.rows.first?.workId == "w-2"
        }
        XCTAssertTrue(unratedDriver.receivedRemovedFromFilterPatches.isEmpty, "UiHostController must NEVER inject hardcoded removedFromFilter = false")
        XCTAssertTrue(ratedDriver.receivedRemovedFromFilterPatches.isEmpty)
        XCTAssertEqual(host.mediaStageSnapshot(for: "pane-media-rate")?.playbackState, .playing)

        // Undo reverses cleanly in BOTH views!
        XCTAssertTrue(vpUnrated.inspectorController.triggerUndo())
        try await eventually {
            vpUnrated.currentSnapshot?.rows.map(\.workId) == ["w-1", "w-2", "w-3"]
                && vpRated.currentSnapshot?.rows.map(\.workId) == ["w-9"]
        }
    }

    // MARK: Deliverable 6: Split-Pane Search Preservation, Rust 2-Image+1-Video Sequence, Image->Video Audio Ownership & 01:23 Pause Restore

    func testSplitPaneSearchPreservationRustMultiMemberSequenceAndImageToVideoAudioAndPauseRestore() async throws {
        let hitRow = ViewRow(
            rowId: "row-hit-1", workId: "work-1", title: "Multi-Member Work 1",
            mediaRef: MediaRef(fileId: "w1-img-1", expectedHash: "h-i1", expectedSize: 100, mediaType: "image/jpeg", mediaKind: .image, width: 800, height: 600, durationMs: nil)
        )
        let searchSnap = ViewSnapshot(
            sessionId: "sess-search-src", viewId: "recent_imports", title: "Recent Imports",
            layout: .list, rows: [hitRow], selection: "row-hit-1",
            anchor: ViewAnchor(rowId: "row-hit-1", lastKnownKeys: nil),
            search: SearchUiState(isActive: true, inputExpanded: false, queryText: "cyberpunk", readiness: .ready, restoreContext: nil)
        )
        let otherMediaPane = Pane(
            paneId: "pane-media-prior",
            kind: .media(MediaPaneState(
                binding: MediaPaneBinding(title: "Prior Video", rowId: "r-prior", workId: "w-prior", artifactId: nil, bindingId: nil, fileId: "f-prior", expectedHash: "hp", expectedSize: 200, aliasOccurrence: nil, mediaKind: .video),
                positionMs: 12_000, isPlaying: true, wasPlayingBeforeLeave: false, playerPinned: false, volume: 0.9, userMuted: false
            ))
        )
        let srcPane = Pane(
            paneId: "pane-search-src",
            kind: .view(ViewPaneState(
                sessionId: "sess-search-src",
                context: ViewPaneContext(viewId: "recent_imports", layout: .list, selection: "row-hit-1", anchor: ViewAnchor(rowId: "row-hit-1", lastKnownKeys: nil), searchQuery: "cyberpunk")
            ))
        )
        let ws = WorkspaceSnapshot(
            workspaceId: "ws-b03", activeTabId: "tab-src", activeFixedEntry: nil, focusedPaneId: "pane-search-src",
            activeAudioPaneId: "pane-media-prior", iconOnlyTabs: [], normalTabs: ["tab-src", "tab-prior"], unpinnedTabs: [], fixedBottom: [],
            tabs: [
                "tab-src": WorkspaceTab(tabId: "tab-src", title: "Recent", pinState: .normal, kind: .independent(viewId: "recent_imports"), root: .leaf(srcPane)),
                "tab-prior": WorkspaceTab(tabId: "tab-prior", title: "Prior", pinState: .normal, kind: .independent(viewId: "rated"), root: .leaf(otherMediaPane)),
            ],
            closed: false
        )

        let srcDriver = ContractViewDriver(initial: searchSnap)
        let appDriver = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: ws), views: ["sess-search-src": srcDriver])

        // Rust sequence: Work 1 (2 images + 1 video) + Work 2 (1 image) (B03)!
        let w1Img1 = MediaOpenTarget(sessionId: "sess-search-src", queryGeneration: 1, rowId: "row-hit-1", title: "Work 1 Img 1", workId: "work-1", artifactId: "a1", bindingId: "b1", fileId: "w1-img-1", expectedHash: "h1", expectedSize: 100, aliasOccurrence: nil, mediaKind: .image)
        let w1Img2 = MediaOpenTarget(sessionId: "sess-search-src", queryGeneration: 1, rowId: "row-hit-1", title: "Work 1 Img 2", workId: "work-1", artifactId: "a2", bindingId: "b2", fileId: "w1-img-2", expectedHash: "h2", expectedSize: 100, aliasOccurrence: nil, mediaKind: .image)
        let w1Vid1 = MediaOpenTarget(sessionId: "sess-search-src", queryGeneration: 1, rowId: "row-hit-1", title: "Work 1 Video", workId: "work-1", artifactId: "a3", bindingId: "b3", fileId: "w1-vid-1", expectedHash: "h3", expectedSize: 500, aliasOccurrence: nil, mediaKind: .video)
        let w2Img1 = MediaOpenTarget(sessionId: "sess-search-src", queryGeneration: 1, rowId: "row-hit-2", title: "Work 2 Img 1", workId: "work-2", artifactId: "a4", bindingId: "b4", fileId: "w2-img-1", expectedHash: "h4", expectedSize: 100, aliasOccurrence: nil, mediaKind: .image)
        appDriver.sequenceProvider.withLock {
            $0 = { _, _, _ in
                (.works(groups: [
                    WorkMediaGroup(workId: "work-1", title: "Work 1", rating100: nil, members: [w1Img1, w1Img2, w1Vid1]),
                    WorkMediaGroup(workId: "work-2", title: "Work 2", rating100: nil, members: [w2Img1]),
                ]), 0, 0)
            }
        }

        let host = try UiHostController(appDriver: appDriver)
        self.host = host
        let root = WorkspaceRootViewController(host: host, layoutChrome: .zeroDividerNet)
        _ = try mountInWindow(root, size: CGSize(width: 1100, height: 640))
        try await eventually { root.paneTreeController.viewPaneController(for: "pane-search-src")?.currentSnapshot != nil }
        let srcVP = try XCTUnwrap(root.paneTreeController.viewPaneController(for: "pane-search-src"))

        // 1. Double-click search hit -> opens split tab inheriting `searchQuery: "cyberpunk"` AND opens Rust continuous sequence!
        srcVP.openOrPreviewSelectedRow()
        try await eventually {
            host.workspaceSnapshot?.activeTab?.isSplitTab == true
                && appDriver.openMediaSequenceFromViewCount.withLock { $0 >= 1 }
        }
        let splitTab = try XCTUnwrap(host.workspaceSnapshot?.activeTab)
        let splitPanes = splitTab.root.collectPanes()
        let clonedViewPane = try XCTUnwrap(splitPanes.first(where: { $0.viewState != nil }))
        let splitMediaPane = try XCTUnwrap(splitPanes.first(where: { $0.mediaState != nil }))
        let clonedSessionId = try XCTUnwrap(clonedViewPane.viewState?.sessionId)

        // Verify split-pane clone payload carried active `searchQuery` and displays collapsed icon + query badge!
        try await eventually {
            appDriver.openedContextPayloads.withLock { $0[clonedSessionId]?.searchQuery == "cyberpunk" }
                && root.paneTreeController.viewPaneController(for: clonedViewPane.paneId)?.activeSearchPillButton.isHidden == false
        }
        let clonedVP = try XCTUnwrap(root.paneTreeController.viewPaneController(for: clonedViewPane.paneId))
        XCTAssertTrue(clonedVP.activeSearchPillButton.title(for: .normal)?.contains("cyberpunk") == true)
        XCTAssertTrue(clonedVP.inlineSearchTextField.isHidden, "Cloned search pane must collapse input to icon + query badge")

        // 2. Verify Rust 2-image + 1-video continuous sequence navigation (`←→` across all members & Works, `↑↓` across Works)!
        let mediaVC = try XCTUnwrap(root.paneTreeController.mediaStageController(for: splitMediaPane.paneId))
        try await eventually { mediaVC.currentSnapshot?.currentTarget?.fileId == "w1-img-1" }

        // → steps to 2nd image of Work 1!
        mediaVC.performNavigateNextItem()
        try await eventually { mediaVC.currentSnapshot?.currentTarget?.fileId == "w1-img-2" }

        // → steps from image -> video (3rd member of Work 1)! MUST trigger workspace audio ownership switch (mute prior BEFORE applying new)!
        host.clearAudioEventLog()
        mediaVC.performNavigateNextItem()
        try await eventually {
            mediaVC.currentSnapshot?.currentTarget?.fileId == "w1-vid-1"
                && host.workspaceSnapshot?.activeAudioPaneId == splitMediaPane.paneId
                && host.audioEventLog.count >= 2
        }
        XCTAssertEqual(host.audioEventLog[0], .muteAudioPane(paneId: "pane-media-prior"), "Prior audio owner MUST be muted first on image->video switch")
        XCTAssertEqual(host.audioEventLog[1], .applyAudioState(paneId: splitMediaPane.paneId, volume: 1.0, effectiveMuted: false))

        // → crosses Work boundary into Work 2's first member!
        mediaVC.performNavigateNextItem()
        try await eventually { mediaVC.currentSnapshot?.currentTarget?.fileId == "w2-img-1" }

        // ↑ jumps back to Work 1's first member (`w1-img-1`), ↓ jumps back to Work 2's first member (`w2-img-1`)!
        mediaVC.performNavigatePrevWork()
        try await eventually { mediaVC.currentSnapshot?.currentTarget?.fileId == "w1-img-1" }
        mediaVC.performNavigateNextWork()
        try await eventually { mediaVC.currentSnapshot?.currentTarget?.fileId == "w2-img-1" }

        // 3. Pause video at 01:23 (`83_000` ms) -> switch away & restart -> restores exact `83_000` ms PAUSED!
        mediaVC.performNavigatePrevItem() // back to w1-vid-1
        try await eventually { mediaVC.currentSnapshot?.currentTarget?.fileId == "w1-vid-1" }
        _ = await host.dispatchMediaStage(paneId: splitMediaPane.paneId, .pause)
        _ = await host.dispatchMediaStage(paneId: splitMediaPane.paneId, .seek(targetMs: 83_000))
        try await eventually {
            host.workspaceSnapshot?.tabs[splitTab.tabId]?.root.findPane(splitMediaPane.paneId)?.mediaState?.positionMs == 83_000
                && host.workspaceSnapshot?.tabs[splitTab.tabId]?.root.findPane(splitMediaPane.paneId)?.mediaState?.isPlaying == false
        }

        // Simulate restart with persisted workspace snapshot containing paused 01:23 (`83_000` ms) media pane!
        let persistedWs = try XCTUnwrap(host.workspaceSnapshot)
        let restartedApp = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: persistedWs))
        let restartedHost = try UiHostController(appDriver: restartedApp)
        defer { Task { @MainActor in _ = await restartedHost.closeAll() } }
        let restartedTree = PaneTreeContainerViewController(host: restartedHost, layoutChrome: .zeroDividerNet)
        restartedTree.loadViewIfNeeded()
        restartedTree.view.frame = CGRect(x: 0, y: 0, width: 1000, height: 600)
        restartedTree.view.layoutIfNeeded()
        let restoredMediaVC = try XCTUnwrap(restartedTree.mediaStageController(for: splitMediaPane.paneId))
        try await eventually {
            restoredMediaVC.currentSnapshot?.currentTarget?.fileId == "w1-vid-1"
                && restoredMediaVC.currentSnapshot?.positionMs == 83_000
                && restoredMediaVC.currentSnapshot?.playbackState == .paused
        }
    }

    // MARK: Deliverable 7: Unified Sidebar -> PaneTree Drag-and-Drop (Tabs & Catalog Views -> 4-Edge Split & Center Merge, B02)

    func testSidebarToPaneTreeUnifiedDragAndDropAcceptsTabsAndCatalogViews() async throws {
        let paneA = Pane(paneId: "pane-a", kind: .view(ViewPaneState(sessionId: "sess-a", context: ViewPaneContext(viewId: "recent_imports"))))
        let paneB = Pane(paneId: "pane-b", kind: .view(ViewPaneState(sessionId: "sess-b", context: ViewPaneContext(viewId: "rated"))))
        let ws = WorkspaceSnapshot(
            workspaceId: "ws-dnd", activeTabId: "tab-a", activeFixedEntry: nil, focusedPaneId: "pane-a",
            activeAudioPaneId: nil, iconOnlyTabs: [], normalTabs: ["tab-a", "tab-b"], unpinnedTabs: [], fixedBottom: [],
            tabs: [
                "tab-a": WorkspaceTab(tabId: "tab-a", title: "Recent Imports", pinState: .normal, kind: .independent(viewId: "recent_imports"), root: .leaf(paneA)),
                "tab-b": WorkspaceTab(tabId: "tab-b", title: "Rated", pinState: .normal, kind: .independent(viewId: "rated"), root: .leaf(paneB)),
            ],
            closed: false
        )
        let appDriver = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: ws))
        let host = try UiHostController(appDriver: appDriver)
        self.host = host

        let root = WorkspaceRootViewController(host: host, layoutChrome: .zeroDividerNet)
        _ = try mountInWindow(root, size: CGSize(width: 1100, height: 640))

        // 1. Drag open sidebar tab (`tab-b`) directly onto `pane-a`'s right drop edge!
        let tabDragItem = try XCTUnwrap(root.sidebarController.dragItem(for: .tab(tabId: "tab-b", pinState: .normal)))
        let tabDropped = await root.paneTreeController.handleDragItemDrop(tabDragItem, ontoPaneId: "pane-a", edge: .right)
        XCTAssertTrue(tabDropped, "PaneTree must directly accept Sidebar tab UIDragItem")
        try await eventually {
            let ids = host.workspaceSnapshot?.tabs["tab-a"]?.root.collectPanes().map(\.paneId) ?? []
            return ids.contains("pane-a") && ids.contains("pane-b")
        }

        // 2. Drag unopened catalog view (`stash`) from Sidebar directly onto `pane-a`'s bottom drop edge!
        let catalogDragItem = try XCTUnwrap(root.sidebarController.dragItem(for: .catalogView(viewId: "stash", title: "Stash")))
        let catalogDropped = await root.paneTreeController.handleDragItemDrop(catalogDragItem, ontoPaneId: "pane-a", edge: .bottom)
        XCTAssertTrue(catalogDropped, "PaneTree must directly accept Sidebar catalog view UIDragItem")
        try await eventually {
            let panes = host.workspaceSnapshot?.tabs["tab-a"]?.root.collectPanes() ?? []
            return panes.count == 3 && panes.contains(where: { $0.viewState?.context.viewId == "stash" })
        }

        // 3. Center merge drop (`edge: nil`) from another catalog view (`similar`)!
        let centerDragItem = try XCTUnwrap(root.sidebarController.dragItem(for: .catalogView(viewId: "similar", title: "Similar")))
        let centerDropped = await root.paneTreeController.handleDragItemDrop(centerDragItem, ontoPaneId: "pane-b", edge: nil)
        XCTAssertTrue(centerDropped, "PaneTree center-merge drop zone must accept Sidebar UIDragItem")
        try await eventually {
            let panes = host.workspaceSnapshot?.tabs["tab-a"]?.root.collectPanes() ?? []
            return panes.count == 4 && panes.contains(where: { $0.viewState?.context.viewId == "similar" })
        }
    }

    // MARK: P0-1 / P0-2 / P0-3 / P1-2: Secret Storage, Management Auth Detach, Read-Only Ceiling & Paired Library Wiring

    func testP0TargetConfigZeroPlaintextTokenSecureFieldReadOnlyCeilingAndManagementAuthDetach() async throws {
        let suiteName = "trove.test.p0config.\(UUID().uuidString)"
        let isolatedDefaults = try XCTUnwrap(UserDefaults(suiteName: suiteName))
        defer { isolatedDefaults.removePersistentDomain(forName: suiteName) }
        let secretStore = InMemorySecretStore()

        let pane = Pane(paneId: "pane-p0", kind: .view(ViewPaneState(sessionId: "sess-p0", context: ViewPaneContext(viewId: "recent_imports"))))
        let ws = WorkspaceSnapshot(
            workspaceId: "default", activeTabId: "tab-p0", activeFixedEntry: nil, focusedPaneId: "pane-p0",
            activeAudioPaneId: nil, iconOnlyTabs: [], normalTabs: ["tab-p0"], unpinnedTabs: [], fixedBottom: [],
            tabs: ["tab-p0": WorkspaceTab(tabId: "tab-p0", title: "Recent", pinState: .normal, kind: .independent(viewId: "recent_imports"), root: .leaf(pane))],
            closed: false
        )
        let appDriver = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: ws))
        let host = try UiHostController(appDriver: appDriver)
        self.host = host

        // Real temporary local TroveLibrary returned by pairedManagementLibraryConnector to test P1-2 wiring cleanly!
        // Note: `TroveLibrary.initializeLocal` creates `pairedTempRoot` itself with mode 0o700, so do NOT pre-create it!
        let pairedTempRoot = FileManager.default.temporaryDirectory.appendingPathComponent("trove-p1-2-paired-\(UUID().uuidString)", isDirectory: true)
        tempURLs.append(pairedTempRoot)
        try FileManager.default.createDirectory(at: pairedTempRoot, withIntermediateDirectories: true)
        var connectorInvocations: [(platformSock: String, pairingId: String)] = []
        host.pairedManagementLibraryConnector = { platformSock, _, workspaceId, _, _, pairingId in
            connectorInvocations.append((platformSock, pairingId))
            let instanceRoot = pairedTempRoot.appendingPathComponent("conn-\(connectorInvocations.count)", isDirectory: true)
            return try await TroveLibrary.initializeLocal(root: instanceRoot.path, workspaceId: workspaceId)
        }

        let root = WorkspaceRootViewController(host: host, layoutChrome: .zeroDividerNet)
        _ = try mountInWindow(root, size: CGSize(width: 960, height: 640))

        // 1. P0-1 & P0-3 & P1-2: Enter secret token + pairing + toggle readOnlyCeilingSwitch ON alongside management changes!
        let sheet1 = root.openTargetConfiguration(defaults: isolatedDefaults, secretStore: secretStore)
        sheet1.loadViewIfNeeded()
        XCTAssertTrue(sheet1.managementTokenField.isSecureTextEntry, "P0-1: token text field MUST use secure text entry")

        let secretToken = "super-secret-mgmt-token-987654"
        sheet1.platformSockField.text = "/tmp/test-platform.sock"
        sheet1.managementNodeField.text = "exec-remote-pair"
        sheet1.managementPairingField.text = "pair-remote-01"
        sheet1.managementTokenField.text = secretToken
        sheet1.localManagementSwitch.isOn = false
        sheet1.remoteManagementSwitch.isOn = true
        sheet1.readOnlyCeilingSwitch.isOn = true

        let applied1 = await sheet1.applyChanges()
        XCTAssertTrue(applied1, "Valid paired remote management attach must succeed")

        // P0-1 assertions: ZERO secret token in UserDefaults JSON; token stored ONLY in secretStore!
        let rawDefaultsJson = try XCTUnwrap(isolatedDefaults.string(forKey: TroveTargetProfile.defaultsKey))
        XCTAssertFalse(rawDefaultsJson.contains(secretToken), "P0-1: UserDefaults MUST NEVER contain plaintext managementToken")
        XCTAssertFalse(rawDefaultsJson.contains("managementToken"), "P0-1: UserDefaults JSON MUST NOT serialize a managementToken key")
        XCTAssertEqual(TroveTargetProfile.loadManagementToken(workspaceId: "default", secretStore: secretStore), secretToken)

        // P0-3 assertions: BOTH persisted profile AND live host targetStatus reflect readOnlyCeiling == true!
        let savedProfile = try XCTUnwrap(TroveTargetProfile.load(defaults: isolatedDefaults))
        XCTAssertTrue(savedProfile.readOnlyCeiling, "P0-3: persisted profile must preserve readOnlyCeiling == true")
        XCTAssertTrue(host.targetStatus?.readOnlyCeiling == true, "P0-3: live host targetStatus must have readOnlyCeiling == true after Apply")
        XCTAssertTrue(sheet1.readOnlyCeilingSwitch.isOn, "P0-3: readOnlyCeilingSwitch must remain ON after Apply")

        // P1-2 assertions: independent paired management library was connected & attached!
        XCTAssertEqual(connectorInvocations.count, 1)
        XCTAssertEqual(connectorInvocations.first?.pairingId, "pair-remote-01")
        XCTAssertNotNil(host.managementPairedLibrary, "P1-2: host must track dedicated paired management library handle")
        XCTAssertEqual(appDriver.pairedLibraryAttachments.withLock { $0.first?.nodeId }, "exec-remote-pair")
        XCTAssertEqual(appDriver.pairedLibraryAttachments.withLock { $0.first?.token }, secretToken)

        // P0-1 re-open assertion: token is NEVER echoed in plaintext; placeholder shows Configured + Clear button visible!
        let sheet2 = root.openTargetConfiguration(defaults: isolatedDefaults, secretStore: secretStore)
        sheet2.loadViewIfNeeded()
        XCTAssertTrue(sheet2.managementTokenField.isSecureTextEntry)
        XCTAssertTrue((sheet2.managementTokenField.text ?? "").isEmpty, "P0-1: saved token must NEVER be echoed back in plaintext")
        XCTAssertTrue(sheet2.managementTokenField.placeholder?.contains("Configured") == true)
        XCTAssertFalse(sheet2.clearManagementTokenButton.isHidden)

        // P0-2 error surfacing assertion: attachment failures MUST surface explicitly (never swallowed with try?)!
        appDriver.nextManagementAttachError.withLock { $0 = UiError(code: .unavailable, message: "Paired execution node unreachable") }
        let failedApply = await sheet2.applyChanges()
        XCTAssertFalse(failedApply, "P0-2: applyChanges must return false when attachment fails")
        XCTAssertTrue(sheet2.lastApplyErrorMessage?.contains("Paired execution node unreachable") == true)
        XCTAssertTrue(sheet2.statusFeedbackLabel.text?.contains("Paired execution node unreachable") == true)
        appDriver.nextManagementAttachError.withLock { $0 = nil }

        // P0-2 disable & detach assertion: turning OFF both management switches MUST close existing driver,
        // detach paired library, and make ensureManagementSession() throw!
        let activeSpy = try XCTUnwrap(appDriver.attachedManagementDrivers.withLock { $0.last })
        XCTAssertFalse(activeSpy.isClosed)
        sheet2.localManagementSwitch.isOn = false
        sheet2.remoteManagementSwitch.isOn = false
        let disabledApply = await sheet2.applyChanges()
        XCTAssertTrue(disabledApply)
        XCTAssertTrue(activeSpy.isClosed, "P0-2: disabling management MUST close existing management driver")
        XCTAssertNil(host.managementDriver, "P0-2: disabling management MUST clear cached managementDriver")
        XCTAssertNil(host.managementPairedLibrary, "P0-2: disabling management MUST close & clear managementPairedLibrary")
        XCTAssertThrowsError(try host.ensureManagementSession(), "P0-2: ensureManagementSession() MUST refuse when management is disabled")
    }

    // MARK: P1-1 & P1-3: Fresh Local Library Bootstrap (`initializeLocal`) & Startup Connection Verification

    func testP1FreshLocalLibraryBootstrapInitializesAndReopensAndVerifiesInitialConnection() async throws {
        // 1. P1-3: Connection starting in `.connecting` MUST dispatch `ConnectionIntent.connect` on startup -> `.connected`!
        let ws = WorkspaceSnapshot(
            workspaceId: "default", activeTabId: "", activeFixedEntry: nil, focusedPaneId: nil,
            activeAudioPaneId: nil, iconOnlyTabs: [], normalTabs: [], unpinnedTabs: [], fixedBottom: [], tabs: [:], closed: false
        )
        let connectingDriver = ContractConnectionDriver(initial: ConnectionSnapshot(phase: .connecting))
        let mockApp = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: ws), connection: connectingDriver)
        let mockHost = try UiHostController(appDriver: mockApp)
        try await eventually {
            mockHost.connectionSnapshot?.phase == .connected
                && connectingDriver.receivedIntentKinds.contains("connect")
        }
        _ = await mockHost.closeAll()

        // 2. P1-1: Real unprovisioned fresh temp directory bootstraps via `TroveLibrary.initializeLocal`
        //    and transitions connection out of `.connecting`, then reopens cleanly via `openExisting`!
        let tempBase = FileManager.default.temporaryDirectory.appendingPathComponent("trove-p1-1-bootstrap-\(UUID().uuidString)", isDirectory: true)
        tempURLs.append(tempBase)
        let storeDir = tempBase.appendingPathComponent("store", isDirectory: true).path
        let libraryRoot = tempBase.appendingPathComponent("library", isDirectory: true).path
        let cacheDir = tempBase.appendingPathComponent("cache", isDirectory: true).path

        let freshConfig = TroveLaunchConfiguration(
            workspaceId: "default",
            mediaCacheRoot: cacheDir,
            libraryRoot: libraryRoot,
            storeDir: storeDir,
            nodeId: "apple-test-bootstrap",
            autoCreateDefaultLocalLibrary: true
        )
        XCTAssertEqual(UiHostController.resolveBootstrapMode(configuration: freshConfig), .initializeLocal(root: libraryRoot))

        let firstHost = try await UiHostController.openDefaultOrConfigured(configuration: freshConfig)
        XCTAssertTrue(FileManager.default.fileExists(atPath: URL(fileURLWithPath: libraryRoot).appendingPathComponent("library.sqlite").path),
                      "P1-1: initializeLocal must create library.sqlite on fresh unprovisioned launch")
        try await eventually {
            firstHost.connectionSnapshot != nil && firstHost.connectionSnapshot?.phase != .connecting
        }
        let close1 = await firstHost.closeAll()
        XCTAssertTrue(close1.clean, "First bootstrap host must close cleanly: \(close1.errors)")

        // Now `library.sqlite` exists -> resolveBootstrapMode MUST select `.openExisting` and reopen cleanly!
        XCTAssertEqual(UiHostController.resolveBootstrapMode(configuration: freshConfig), .openExisting(root: libraryRoot))
        let reopenedHost = try await UiHostController.openDefaultOrConfigured(configuration: freshConfig)
        try await eventually {
            reopenedHost.connectionSnapshot != nil && reopenedHost.connectionSnapshot?.phase != .connecting
        }
        let close2 = await reopenedHost.closeAll()
        XCTAssertTrue(close2.clean, "Reopened local host must close cleanly: \(close2.errors)")
    }

    // MARK: P1-4: Bidirectional Pagination Reversal (`[1-3] -> [2-4] -> [1-3] -> [2-4]`) Never Stalls

    func testP1BidirectionalPaginationReversalDoesNotStallOnSecondForwardPass() async throws {
        let allRows: [ViewRow] = (1...256).map { idx in
            ViewRow(rowId: String(format: "row-%03d", idx), workId: "work-\(idx)", title: "Work #\(idx)")
        }
        let initialWindow = Array(allRows[0..<192]) // Pages 1-3 resident
        let viewSnap = ViewSnapshot(
            sessionId: "sess-rev",
            viewId: "recent_imports",
            title: "Recent Imports",
            generation: 1,
            phase: .ready,
            layout: .list,
            rows: initialWindow,
            hasPrevious: false,
            hasNext: true,
            residentPageCount: 3,
            totalRows: 256
        )
        let pane = Pane(paneId: "pane-rev", kind: .view(ViewPaneState(sessionId: "sess-rev", context: ViewPaneContext(viewId: "recent_imports", layout: .list))))
        let ws = WorkspaceSnapshot(
            workspaceId: "ws-rev", activeTabId: "tab-rev", activeFixedEntry: nil, focusedPaneId: "pane-rev",
            activeAudioPaneId: nil, iconOnlyTabs: [], normalTabs: ["tab-rev"], unpinnedTabs: [], fixedBottom: [],
            tabs: ["tab-rev": WorkspaceTab(tabId: "tab-rev", title: "Recent", pinState: .normal, kind: .independent(viewId: "recent_imports"), root: .leaf(pane))],
            closed: false
        )
        let viewDriver = ContractViewDriver(initial: viewSnap, pagedDataset: allRows, pageSize: 64, maxResidentPages: 3)
        let host = try UiHostController(appDriver: ContractAppDriver(workspace: ContractWorkspaceDriver(initial: ws), views: ["sess-rev": viewDriver]))
        self.host = host

        let root = WorkspaceRootViewController(host: host, layoutChrome: .zeroDividerNet)
        _ = try mountInWindow(root, size: CGSize(width: 960, height: 600))
        try await eventually { root.paneTreeController.viewPaneController(for: "pane-rev")?.currentSnapshot?.rows.count == 192 }
        let vp = try XCTUnwrap(root.paneTreeController.viewPaneController(for: "pane-rev"))

        // Step 1: [1-3] -> [2-4] (`row-065..row-256`)
        vp.compactListCollectionView.layoutIfNeeded()
        vp.compactListCollectionView.contentOffset = CGPoint(x: 0, y: max(0, vp.compactListCollectionView.contentSize.height - vp.compactListCollectionView.bounds.height))
        vp.evaluatePaginationForCurrentScroll()
        try await eventually { vp.currentSnapshot?.rows.first?.rowId == "row-065" && vp.currentSnapshot?.rows.last?.rowId == "row-256" }

        // Step 2: [2-4] -> [1-3] (`row-001..row-192`)
        vp.compactListCollectionView.layoutIfNeeded()
        vp.compactListCollectionView.contentOffset = .zero
        vp.evaluatePaginationForCurrentScroll()
        try await eventually { vp.currentSnapshot?.rows.first?.rowId == "row-001" && vp.currentSnapshot?.rows.last?.rowId == "row-192" }

        // Step 3: [1-3] -> [2-4] AGAIN! Must NOT be suppressed by stale dedup key!
        vp.compactListCollectionView.layoutIfNeeded()
        vp.compactListCollectionView.contentOffset = CGPoint(x: 0, y: max(0, vp.compactListCollectionView.contentSize.height - vp.compactListCollectionView.bounds.height))
        vp.evaluatePaginationForCurrentScroll()
        try await eventually { vp.currentSnapshot?.rows.first?.rowId == "row-065" && vp.currentSnapshot?.rows.last?.rowId == "row-256" }
    }

    // MARK: P1-5 & P1-8: Inspector Member Open Sequence Resolution & Concurrent ViewSession Coalescing

    func testP1InspectorMemberOpenResolvesFullContinuousSequenceAndConcurrentViewOpenCoalesces() async throws {
        let hitRow = ViewRow(rowId: "row-work-1", workId: "work-1", title: "Multi-Member Work")
        let viewSnap = ViewSnapshot(
            sessionId: "sess-insp-seq", viewId: "recent_imports", title: "Recent",
            layout: .list, rows: [hitRow], selection: "row-work-1"
        )
        let pane = Pane(paneId: "pane-insp-seq", kind: .view(ViewPaneState(sessionId: "sess-insp-seq", context: ViewPaneContext(viewId: "recent_imports", layout: .list))))
        let ws = WorkspaceSnapshot(
            workspaceId: "ws-p1-5", activeTabId: "tab-p1-5", activeFixedEntry: nil, focusedPaneId: "pane-insp-seq",
            activeAudioPaneId: nil, iconOnlyTabs: [], normalTabs: ["tab-p1-5"], unpinnedTabs: [], fixedBottom: [],
            tabs: ["tab-p1-5": WorkspaceTab(tabId: "tab-p1-5", title: "Recent", pinState: .normal, kind: .independent(viewId: "recent_imports"), root: .leaf(pane))],
            closed: false
        )
        let viewDriver = ContractViewDriver(initial: viewSnap)
        let appDriver = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: ws), views: ["sess-insp-seq": viewDriver])

        let m0 = MediaOpenTarget(sessionId: "sess-insp-seq", queryGeneration: 1, rowId: "row-work-1", title: "Page 1", workId: "work-1", artifactId: "a1", bindingId: "b1", fileId: "f-img-1", expectedHash: "h1", expectedSize: 100, aliasOccurrence: nil, mediaKind: .image)
        let m1 = MediaOpenTarget(sessionId: "sess-insp-seq", queryGeneration: 1, rowId: "row-work-1", title: "Page 2", workId: "work-1", artifactId: "a2", bindingId: "b2", fileId: "f-img-2", expectedHash: "h2", expectedSize: 100, aliasOccurrence: nil, mediaKind: .image)
        let m2 = MediaOpenTarget(sessionId: "sess-insp-seq", queryGeneration: 1, rowId: "row-work-1", title: "Clip 3", workId: "work-1", artifactId: "a3", bindingId: "b3", fileId: "f-vid-3", expectedHash: "h3", expectedSize: 500, aliasOccurrence: nil, mediaKind: .video)
        appDriver.sequenceProvider.withLock {
            $0 = { _, anchorMemberIdx, _ in
                (.works(groups: [WorkMediaGroup(workId: "work-1", title: "Multi-Member Work", rating100: nil, members: [m0, m1, m2])]), 0, Int(anchorMemberIdx ?? 0))
            }
        }

        let host = try UiHostController(appDriver: appDriver)
        self.host = host
        let root = WorkspaceRootViewController(host: host, layoutChrome: .zeroDividerNet)
        _ = try mountInWindow(root, size: CGSize(width: 1100, height: 640))
        try await eventually {
            root.paneTreeController.viewPaneController(for: "pane-insp-seq") != nil
                && appDriver.inspectorDrivers.withLock { !$0.isEmpty }
        }
        let vp = try XCTUnwrap(root.paneTreeController.viewPaneController(for: "pane-insp-seq"))
        let inspDriver = try XCTUnwrap(appDriver.inspectorDrivers.withLock { $0.first })
        let members = [
            InspectorMemberSummary(artifactId: "a1", bindingId: "b1", fileId: "f-img-1", title: "Page 1", mediaKind: .image, expectedHash: "h1", expectedSize: 100),
            InspectorMemberSummary(artifactId: "a2", bindingId: "b2", fileId: "f-img-2", title: "Page 2", mediaKind: .image, expectedHash: "h2", expectedSize: 100),
            InspectorMemberSummary(artifactId: "a3", bindingId: "b3", fileId: "f-vid-3", title: "Clip 3", mediaKind: .video, expectedHash: "h3", expectedSize: 500),
        ]
        try inspDriver.setSnapshot(InspectorSnapshot(
            generation: 1, phase: .ready,
            target: InspectorTarget(rowId: "row-work-1", itemId: nil, workId: "work-1", artifactId: "a1", bindingId: "b1", fileId: "f-img-1", expectedHash: "h1", expectedSize: 100),
            detail: InspectorDetail(title: "Multi-Member Work", mediaCount: 3, members: members, disambiguation: .singleWork(workId: "work-1", workTitle: "Multi-Member Work", rating100: nil)),
            canPreview: true, canRate: true, ratingDisabledReason: nil, resolvedWorkId: "work-1"
        ))
        try await eventually {
            findView(withAccessibilityId: "trove.inspector.member.f-vid-3", in: vp.inspectorController.view) != nil
        }

        // 1. P1-5: Tap member #2 (`f-vid-3`) inside Inspector -> MUST resolve full continuous Rust sequence anchored at (row-work-1, member 2, f-vid-3)!
        let memberBtn = try XCTUnwrap(findView(withAccessibilityId: "trove.inspector.member.f-vid-3", in: vp.inspectorController.view) as? UIButton)
        memberBtn.sendActions(for: .touchUpInside)
        try await eventually {
            appDriver.openMediaSequenceFromViewCount.withLock { $0 == 1 }
        }
        let anchor = try XCTUnwrap(appDriver.lastSequenceOpenAnchor.withLock { $0 })
        XCTAssertEqual(anchor.rowId, "row-work-1", "P1-5: Inspector member open must carry canonical Work rowId")
        XCTAssertEqual(anchor.memberIndex, 2, "P1-5: Inspector member open must carry anchor memberIndex")
        XCTAssertEqual(anchor.fileId, "f-vid-3", "P1-5: Inspector member open must carry anchor fileId")

        let splitMediaPane = try XCTUnwrap(host.workspaceSnapshot?.activeTab?.root.collectPanes().first(where: { $0.mediaState != nil }))
        let mediaVC = try XCTUnwrap(root.paneTreeController.mediaStageController(for: splitMediaPane.paneId))
        try await eventually { mediaVC.currentSnapshot?.currentTarget?.fileId == "f-vid-3" }
        // ← steps backward to member #1 (`f-img-2`), proving full multi-member sequence is active!
        mediaVC.performNavigatePrevItem()
        try await eventually { mediaVC.currentSnapshot?.currentTarget?.fileId == "f-img-2" }

        // 2. P1-8: Concurrent `ensureViewSession` calls for the same sessionId MUST coalesce to ONE open!
        appDriver.openViewDelayMs.withLock { $0 = 40 }
        async let openA = host.ensureViewSession(sessionId: "sess-coalesce-1", viewId: "recent_imports")
        async let openB = host.ensureViewSession(sessionId: "sess-coalesce-1", viewId: "recent_imports")
        let (snapA, snapB) = try await (openA, openB)
        XCTAssertNotNil(snapA)
        XCTAssertEqual(snapA?.sessionId, snapB?.sessionId)
        XCTAssertEqual(appDriver.openViewCallCountBySession.withLock { $0["sess-coalesce-1"] }, 1,
                       "P1-8: Concurrent ensureViewSession calls for the same sessionId MUST coalesce to a single driver open")
    }

    // MARK: P1-6 & P1-7: Delayed Async Open Preserves 01:23 Pause & Late Observation Discarded After Navigation

    func testP1DelayedAsyncMediaOpenPreserves0123PauseAndLateObservationDiscardedAfterNavigation() async throws {
        let vidBinding = MediaPaneBinding(
            title: "Long Movie", rowId: "r-movie", workId: "w-movie", artifactId: nil, bindingId: nil,
            fileId: "f-movie-1", expectedHash: "hm1", expectedSize: 900, aliasOccurrence: nil, mediaKind: .video
        )
        let mediaPane = Pane(
            paneId: "pane-p1-6",
            kind: .media(MediaPaneState(
                binding: vidBinding, positionMs: 83_000, isPlaying: false,
                wasPlayingBeforeLeave: false, playerPinned: false, volume: 1.0, userMuted: false
            ))
        )
        let ws = WorkspaceSnapshot(
            workspaceId: "ws-p1-6", activeTabId: "tab-p1-6", activeFixedEntry: nil, focusedPaneId: "pane-p1-6",
            activeAudioPaneId: nil, iconOnlyTabs: [], normalTabs: ["tab-p1-6"], unpinnedTabs: [], fixedBottom: [],
            tabs: ["tab-p1-6": WorkspaceTab(tabId: "tab-p1-6", title: "Movie", pinState: .normal, kind: .independent(viewId: "recent_imports"), root: .leaf(mediaPane))],
            closed: false
        )
        let appDriver = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: ws))
        appDriver.deferMediaOpenForNewStages.withLock { $0 = true }

        let host = try UiHostController(appDriver: appDriver)
        self.host = host
        let tree = PaneTreeContainerViewController(host: host, layoutChrome: .zeroDividerNet)
        _ = try mountInWindow(tree, size: CGSize(width: 960, height: 600))
        let mediaVC = try XCTUnwrap(tree.mediaStageController(for: "pane-p1-6"))
        let stageDriver = try XCTUnwrap(appDriver.mediaDrivers.withLock { $0["pane-p1-6"] })

        // 1. P1-6: While async media open is STILL pending (`activeMediaGeneration == nil`),
        //    `pendingInitialSeekMs` stays armed, no premature seek fires, and workspace position MUST stay 83_000 (NOT 0)!
        try await eventually { mediaVC.currentSnapshot?.currentTarget?.fileId == "f-movie-1" }
        try await Task.sleep(for: .milliseconds(50))
        XCTAssertEqual(mediaVC.pendingInitialSeekMs, 83_000, "P1-6: pendingInitialSeekMs must stay armed until media open finishes")
        XCTAssertTrue(stageDriver.seekTargets.isEmpty, "P1-6: seek must NOT dispatch before activeMediaGeneration is confirmed ready")
        XCTAssertEqual(
            host.workspaceSnapshot?.tabs["tab-p1-6"]?.root.findPane("pane-p1-6")?.mediaState?.positionMs,
            83_000,
            "P1-6: persisted 01:23 position MUST NOT be overwritten with 0 while open is in flight"
        )

        // Complete async media open -> seek(83_000) fires, pendingInitialSeekMs clears, final position is 83_000 paused!
        try stageDriver.completeDeferredMediaOpen()
        try await eventually {
            mediaVC.currentSnapshot?.positionMs == 83_000
                && mediaVC.pendingInitialSeekMs == nil
                && host.workspaceSnapshot?.tabs["tab-p1-6"]?.root.findPane("pane-p1-6")?.mediaState?.positionMs == 83_000
        }
        XCTAssertEqual(stageDriver.seekTargets, [83_000])
        XCTAssertEqual(mediaVC.currentSnapshot?.playbackState, .paused)

        // 2. P1-7: Simulate late playback observation suspended across `await` while navigation advances to `f-next-2`!
        let oldGen = try XCTUnwrap(mediaVC.currentSnapshot?.mediaGeneration)
        let newerTarget = MediaOpenTarget(
            sessionId: "ws", queryGeneration: 1, rowId: "r-next", title: "Newer Clip", workId: "w-next",
            artifactId: nil, bindingId: nil, fileId: "f-next-2", expectedHash: "hn2", expectedSize: 200,
            aliasOccurrence: nil, mediaKind: .image
        )
        stageDriver.setDeferActiveMediaOpen(false)
        stageDriver.setOnObservePositionHook {
            // During the `await observePosition` suspension, user navigates to `f-next-2` (new generation)!
            let openNew = try? UiJson.encode(MediaStageIntent.openTarget(target: newerTarget))
            if let openNew {
                _ = try? await stageDriver.dispatchJson(intentJson: openNew)
            }
        }
        await mediaVC.processPlaybackObservation(
            mediaGeneration: oldGen,
            expectedFileId: "f-movie-1",
            positionMs: 90_000,
            durationMs: 120_000,
            isPlaying: true
        )
        stageDriver.setOnObservePositionHook(nil)
        try await eventually {
            host.workspaceSnapshot?.tabs["tab-p1-6"]?.root.findPane("pane-p1-6")?.mediaState?.binding?.fileId == "f-next-2"
        }
        // Give any stale task a chance to land if unguarded, then confirm newer binding was NEVER overwritten!
        try await Task.sleep(for: .milliseconds(40))
        XCTAssertEqual(
            host.workspaceSnapshot?.tabs["tab-p1-6"]?.root.findPane("pane-p1-6")?.mediaState?.binding?.fileId,
            "f-next-2",
            "P1-7: Late playback observation for old generation MUST be discarded after navigation"
        )
    }

    // MARK: P1-10: Cooperative Quit Drains In-Flight `launchTask` & Reports Auxiliary Library Close Errors

    func testP1CooperativeQuitDrainsInFlightLaunchTaskAndReportsAuxiliaryLibraryCloseErrors() async throws {
        let scene = try XCTUnwrap(UIApplication.shared.connectedScenes.compactMap { $0 as? UIWindowScene }.first)
        let testWindow = UIWindow(windowScene: scene)
        testWindow.frame = CGRect(x: 0, y: 0, width: 800, height: 600)
        self.window = testWindow

        let sceneDelegate = TroveSceneDelegate()
        sceneDelegate.window = testWindow

        let ws = WorkspaceSnapshot(
            workspaceId: "default", activeTabId: "", activeFixedEntry: nil, focusedPaneId: nil,
            activeAudioPaneId: nil, iconOnlyTabs: [], normalTabs: [], unpinnedTabs: [], fixedBottom: [], tabs: [:], closed: false
        )
        let remoteSpy = SpyAuxiliaryLibraryHandle(firstError: "remote sync flush interrupted", cleanupErrors: ["remote WAL lock"])
        let pairedMgmtSpy = SpyAuxiliaryLibraryHandle(firstError: "paired management socket timeout")

        var createdLateHost: UiHostController?
        var factoryEntered = false
        sceneDelegate.hostFactory = { cfg in
            factoryEntered = true
            try? await Task.sleep(for: .milliseconds(80))
            let appDriver = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: ws))
            let lateHost = try UiHostController(appDriver: appDriver, launchConfiguration: cfg)
            lateHost.registerAuxiliaryCloseableLibrariesForTesting(
                remoteSync: remoteSpy,
                managementPaired: pairedMgmtSpy
            )
            createdLateHost = lateHost
            return lateHost
        }

        sceneDelegate.startLaunch(configuration: TroveLaunchConfiguration(workspaceId: "default"))
        try await eventually { factoryEntered }

        // Trigger cooperative quit WHILE launchTask is still in flight!
        let report = await sceneDelegate.cooperativeCloseAll()
        let lateHost = try XCTUnwrap(createdLateHost, "P1-10: cooperativeCloseAll must await in-flight launchTask to completion")
        XCTAssertTrue(lateHost.isClosed, "P1-10: late-arriving host must be closed cleanly")
        XCTAssertNil(sceneDelegate.hostController, "P1-10: cancelled launch must NEVER mount host after shutdown")
        XCTAssertTrue(remoteSpy.isClosed, "P1-10: remoteSyncLibrary must be closed on quit")
        XCTAssertTrue(pairedMgmtSpy.isClosed, "P1-10: managementPairedLibrary must be closed on quit")
        XCTAssertFalse(report.clean, "P1-10: auxiliary library close errors MUST surface in UiCloseReport")
        XCTAssertTrue(report.errors.contains(where: { $0.contains("remote sync flush interrupted") }))
        XCTAssertTrue(report.errors.contains(where: { $0.contains("paired management socket timeout") }))
    }

    private func findView(withAccessibilityId id: String, in root: UIView) -> UIView? {
        if root.accessibilityIdentifier == id { return root }
        for sub in root.subviews {
            if let hit = findView(withAccessibilityId: id, in: sub) { return hit }
        }
        return nil
    }

    private func eventually(
        _ predicate: @MainActor () -> Bool,
        file: StaticString = #filePath,
        line: UInt = #line
    ) async throws {
        let deadline = ContinuousClock.now + .seconds(5)
        while !predicate() {
            guard ContinuousClock.now < deadline else {
                XCTFail("Timed out waiting for UIKit workspace contract condition", file: file, line: line)
                throw NSError(domain: "WorkspaceUIKitContracts", code: 1)
            }
            try await Task.sleep(for: .milliseconds(10))
        }
    }
}
