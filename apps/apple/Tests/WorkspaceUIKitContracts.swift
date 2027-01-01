import Darwin
import Foundation
import ImageIO
import TroveFfiApple
import UIKit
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

/// Deterministic workspace driver reproducing Rust `trove_ui::workspace` layout solver math,
/// split/merge pane preservation, and ordered audio ownership requests (`mute_audio_pane` strictly before `apply_audio_state`).
private final class ContractWorkspaceDriver: ReceiptContractDriver, @unchecked Sendable {
    struct State: ContractOwnerState {
        var receipts = ContractReceipts()
        var queue: [PendingHostWork<JSONValue>] = []
        var outstanding: [HostTask] { queue.map(\.identity) }
        var completed: [String] = []
        var revision: UInt64 = 1
        var snapshot: WorkspaceSnapshot
        var lastStageUpdateJson: String?
        var resizeCommits: [Bool] = []
        var contextUpdates: [ViewPaneContext] = []
        var preview: (tabId: String, splitId: String, ratio: Double)?
    }

    private let box: LockedBox<State>
    private let revoked = LockedBox(false)
    let afterWorkspaceRevoked = LockedBox<(@MainActor @Sendable () -> Void)?>(nil)
    private let stateChannel = StreamChannel<UiSnapshotEnvelope>()
    private let factChannel = StreamChannel<UiFactEvent>()

    var instanceId: String { withOwner { $0.receipts.instanceId } }
    var currentSnapshot: WorkspaceSnapshot { withOwner { $0.snapshot } }
    var resizeCommits: [Bool] { box.withLock { $0.resizeCommits } }
    var contextUpdates: [ViewPaneContext] { box.withLock { $0.contextUpdates } }

    init(initial: WorkspaceSnapshot) {
        self.box = LockedBox(State(revision: 1, snapshot: initial))
    }

    func withOwner<Result>(_ operation: (inout State) throws -> Result) rethrows -> Result {
        try box.withLock(operation)
    }

    func publish(_ envelope: UiSnapshotEnvelope) {
        stateChannel.yield(envelope)
    }

    func makeSnapshot(s: State) throws -> UiSnapshotEnvelope {
        contractEnvelope(instanceId: s.receipts.instanceId, revision: s.revision, generation: 0,
                         json: try workspaceContractJson(s.snapshot, pending: s.queue),
                         viewRevision: s.revision - UInt64(s.completed.count),
                         pendingRevision: s.receipts.pendingRevision)
    }

    func observe() throws -> any UiObservedStreamDriver {
        ContractObservedStream(initial: try snapshot(), updates: stateChannel.stream(), facts: factChannel.stream())
    }

    func snapshot() throws -> UiSnapshotEnvelope {
        try box.withLock { try makeSnapshot(s: $0) }
    }

    func consume(_ task: HostTask, reply: [String: Any], state s: inout State) throws -> Bool {
        guard let first = s.queue.first, first.identity == task,
              reply["kind"] as? String == "directive_completed",
              case let .object(work) = first.work,
              case let .string(kind) = work["kind"],
              reply["directive_kind"] as? String == kind,
              case let .string(target) = work[kind == "clone_view_session" ? "to_session_id" : "pane_id"],
              reply["target"] as? String == target else { return false }
        s.queue.removeFirst()
        s.completed.append(kind)
        return true
    }

    func states() -> UniFfiStream<UiSnapshotEnvelope> { stateChannel.stream() }
    func facts() -> UniFfiStream<UiFactEvent> { factChannel.stream() }

    func dispatchJson(intentJson: String) async throws -> UiSnapshotEnvelope {
        try dispatchWorkspace(intentJson: intentJson, coordinatorOpensMedia: false)
    }

    func dispatchWorkspace(intentJson: String, coordinatorOpensMedia: Bool) throws -> UiSnapshotEnvelope {
        let obj = try JSONSerialization.jsonObject(with: Data(intentJson.utf8)) as? [String: Any] ?? [:]
        let kind = obj["kind"] as? String ?? ""

        var directives: [String] = []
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
                        directives.append(#"{"kind":"mute_audio_pane","pane_id":"\#(prev)"}"#)
                    }
                    activeAudioPaneId = paneId
                    let effectiveMuted = media.userMuted
                    directives.append(#"{"kind":"apply_audio_state","pane_id":"\#(paneId)","volume":\#(media.volume),"effective_muted":\#(effectiveMuted ? "true" : "false")}"#)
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
                        directives.append(#"{"kind":"apply_audio_state","pane_id":"\#(paneId)","volume":\#(vol),"effective_muted":\#(muted ? "true" : "false")}"#)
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
                   let commit = obj["commit"] as? Bool,
                   let tab = tabs[tabId]
                {
                    s.resizeCommits.append(commit)
                    s.preview = commit ? nil : (tabId, splitId, ratio)
                    guard commit else { break }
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
                    s.contextUpdates.append(ctx)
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
                    if let existingMedia = tab.root.collectPanes().first(where: { $0.mediaState?.playerPinned == false }) {
                        let updatedRoot = Self.updateMediaPane(in: tab.root, paneId: existingMedia.paneId) { media in
                            MediaPaneState(
                                binding: binding,
                                positionMs: 0,
                                isPlaying: binding.mediaKind.supportsAudio,
                                wasPlayingBeforeLeave: false,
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
                        if binding.mediaKind.supportsAudio {
                            activeAudioPaneId = existingMedia.paneId
                        }
                        if !coordinatorOpensMedia {
                            let bindingJson = try UiJson.encode(binding)
                            directives.append(#"{"kind":"open_media_in_pane","tab_id":"\#(tabId)","pane_id":"\#(existingMedia.paneId)","media":\#(bindingJson)}"#)
                        }
                    } else {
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
                        directives.append(#"{"kind":"clone_view_session","from_session_id":"\#(viewState.sessionId)","to_session_id":"\#(clonedSessionId)","context":\#(ctxJson)}"#)
                        if !coordinatorOpensMedia {
                            let bindingJson = try UiJson.encode(binding)
                            directives.append(#"{"kind":"open_media_in_pane","tab_id":"\#(newTabId)","pane_id":"\#(mediaPaneId)","media":\#(bindingJson)}"#)
                        }
                    }
                }

            case "update_media_stage_state":
                guard let raw = obj["media_generation"] as? String, U64StringCodec.parse(raw) != nil else {
                    throw UiError(code: .invalidArgument, message: "Expected a decimal media_generation")
                }
                s.lastStageUpdateJson = intentJson
                if let tabId = obj["tab_id"] as? String,
                   let paneId = obj["pane_id"] as? String,
                   let mediaKindRaw = obj["media_kind"] as? String,
                   let mediaKind = MediaItemKind(rawValue: mediaKindRaw),
                   let tab = tabs[tabId]
                {
                    let posMs = (obj["position_ms"] as? UInt64) ?? UInt64((obj["position_ms"] as? Int) ?? 0)
                    let isPlaying = (obj["is_playing"] as? Bool) ?? false
                    let activateAudio = (obj["activate_audio"] as? Bool) ?? false
                    let positionIsExplicit = (obj["position_is_explicit"] as? Bool) ?? false
                    let restorePending = (obj["restore_pending"] as? Bool) ?? false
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
                        let effectivePosition: UInt64
                        if posMs == 0 && media.positionMs > 0 && (restorePending || !positionIsExplicit) && (decodedBinding?.fileId == media.binding?.fileId || decodedBinding == nil) {
                            effectivePosition = media.positionMs
                        } else {
                            effectivePosition = posMs
                        }
                        return MediaPaneState(
                            binding: decodedBinding ?? media.binding,
                            positionMs: effectivePosition,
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
                            directives.append(#"{"kind":"mute_audio_pane","pane_id":"\#(prev)"}"#)
                        }
                        activeAudioPaneId = paneId
                        directives.append(#"{"kind":"apply_audio_state","pane_id":"\#(paneId)","volume":\#(updatedVolume),"effective_muted":\#(updatedUserMuted ? "true" : "false")}"#)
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

            case "close_tab":
                if let tabId = obj["tab_id"] as? String,
                   let tab = tabs[tabId],
                   tab.pinState == .unpinned || tab.isSplitTab
                {
                    tabs.removeValue(forKey: tabId)
                    normal.removeAll { $0 == tabId }
                    unpinned.removeAll { $0 == tabId }
                    if activeTabId == tabId,
                       let fallbackId = (normal + iconOnly + unpinned).first(where: { tabs[$0] != nil })
                    {
                        activeTabId = fallbackId
                        focusedPaneId = tabs[fallbackId]?.root.collectPanes().first?.paneId
                    }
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
            let oldQueue = s.queue
            let panes = tabs.values.flatMap { $0.root.collectPanes() }
            let alive = Set(panes.map(\.paneId))
            let sessions = Set(panes.compactMap { pane -> String? in
                if case let .view(view) = pane.kind { return view.sessionId }
                return nil
            })
            s.queue.removeAll { pending in
                guard !closed, case let .object(work) = pending.work else { return true }
                if case let .string(pane) = work["pane_id"] { return !alive.contains(pane) }
                if case let .string(view) = work["to_session_id"] { return !sessions.contains(view) }
                return false
            }
            for json in directives {
                let work = try UiJson.decode(JSONValue.self, from: json)
                s.queue.append(s.receipts.issue(work))
            }
            if oldQueue != s.queue { s.receipts.pendingRevision += 1 }
            return try makeSnapshot(s: s)
        }
        stateChannel.yield(envelope)
        return envelope
    }

    func computeLayoutJson(width: Double, height: Double, chromeJson: String?) throws -> String {
        // compute_layout_json reads PublishedSession::current_view after each UIKit layout.
        if revoked.withLock({ $0 }) { throw UiFfiError.Closed }
        let chrome: LayoutChrome
        if let chromeJson {
            chrome = try UiJson.decode(LayoutChrome.self, from: chromeJson)
        } else {
            chrome = .net
        }
        let (ws, preview) = box.withLock { ($0.snapshot, $0.preview) }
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

        var root = activeTab.root
        if let preview, preview.tabId == activeTab.tabId {
            root = Self.updatingSplitRatio(in: root, splitId: preview.splitId, ratio: preview.ratio)
        }
        Self.solve(
            node: root,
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
        revoked.withLock { $0 = true }
        stateChannel.finish()
        factChannel.finish()
        let hook = afterWorkspaceRevoked.withLock { value in
            defer { value = nil }
            return value
        }
        await hook?()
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

/// Deterministic view driver implementing list columns, narrow compact auto-collapse preserving wide prefs,
/// column drilldown + ancestor collapse, and inline search + Esc restore.
private final class ContractViewDriver: @unchecked Sendable {
    let instanceId = UUID().uuidString
    private let events = ContractEventCursor()
    let onMediaOpenReady = LockedBox<(@Sendable (MediaOpenTarget) async -> Void)?>(nil)
    struct State {
        var revision: UInt64 = 1
        var snapshot: ViewSnapshot
        var unpublishedSnapshot: ViewSnapshot?
        var persistedWideColumns: [ListColumnSpec]
        var preSearchSelection: String?
        var preSearchAnchor: ViewAnchor?
        var preSearchLayout: ViewLayout = .list
        var preSearchColumnNavigator: ColumnNavigatorSnapshot?
        var preSearchRows: [ViewRow] = []
        var receivedIntents: [String] = []
        var openedRowIds: [String] = []
        var receivedRemovedFromFilterPatches: [Bool] = []
        var rerandomizeCount: Int = 0
        var pagedDataset: [ViewRow] = []
        var searchPagedDataset: [ViewRow] = []
        var columnPagedDatasets: [Int: [ViewRow]] = [:]
        var columnWindowStartPage: [Int: Int] = [:]
        var columnWindowPageCount: [Int: Int] = [:]
        var pageSize: Int = 64
        var maxResidentPages: Int = 3
        var windowStartPage: Int = 0
        var windowPageCount: Int = 1
        var searchWindowStartPage: Int = 0
        var searchWindowPageCount: Int = 1
        var reportedViewportAnchors: [(firstVisibleRowId: String?, visibleCount: Int, pixelOffset: Double?)] = []
        var latestViewportAnchor: ViewportAnchorState?
        var reRandomizeRuleRequests: [(commandId: String, ruleKey: String?, scope: [String]?, orderIndex: Int?, expectedVersion: ItemVersion?)] = []
        var nextReRandomizeConflictMessage: String?
        var resetColumnToPage1OnExitSearch: Bool = false
        var columnRestoreTargets: [ColumnAnchorRestoreTarget] = []
        var columnRestoreReady: [Int: ReadyColumnAnchor] = [:]
        var columnRestoreRounds: UInt8 = 0
        var onRerandomized: (@Sendable (Int) -> Void)?
    }

    private static func computeRenderedGroups(sections: [SectionSnapshot], rows: [ViewRow]) -> [RenderedRowGroup] {
        guard !rows.isEmpty else { return [] }
        guard !sections.isEmpty else {
            return [RenderedRowGroup(id: "flat", flatRowOffset: 0, rowCount: UInt64(rows.count))]
        }
        var sectionByPath: [[String]: SectionSnapshot] = [:]
        for sec in sections { sectionByPath[sec.path] = sec }
        if !rows.contains(where: { !$0.groupPath.isEmpty }) {
            let level0 = sections.filter { $0.level == 0 }
            let leaf = sections.first(where: { $0.level > 0 }) ?? sections.first
            let ancestors = (leaf?.level ?? 0) > 0 ? Array(level0.prefix(1)) : []
            return [RenderedRowGroup(
                id: leaf?.path.joined(separator: "/") ?? "section-0",
                groupPath: leaf?.path ?? [],
                ancestorHeaders: ancestors,
                header: leaf,
                flatRowOffset: 0,
                rowCount: UInt64(rows.count)
            )]
        }
        var result: [RenderedRowGroup] = []
        var emittedAncestors: [Int: [String]] = [:]
        var idx = 0
        while idx < rows.count {
            let groupPath = rows[idx].groupPath
            let start = idx
            while idx < rows.count && rows[idx].groupPath == groupPath { idx += 1 }
            let count = idx - start
            var ancestors: [SectionSnapshot] = []
            if groupPath.count > 1 {
                for pLen in 1..<groupPath.count {
                    let prefix = Array(groupPath.prefix(pLen))
                    let lvl = pLen - 1
                    if emittedAncestors[lvl] != prefix, let anc = sectionByPath[prefix] {
                        ancestors.append(anc)
                        emittedAncestors[lvl] = prefix
                    }
                }
            }
            let leaf = sectionByPath[groupPath] ?? (groupPath.isEmpty ? nil : SectionSnapshot(
                sectionId: groupPath.joined(separator: "/"),
                level: max(0, groupPath.count - 1),
                label: groupPath.last ?? "",
                path: groupPath,
                continuedFromPrevious: false,
                totalItems: UInt64(count)
            ))
            let secId = groupPath.isEmpty ? "ungrouped-\(result.count)" : "\(groupPath.joined(separator: "/"))#\(result.count)"
            result.append(RenderedRowGroup(
                id: secId, groupPath: groupPath, ancestorHeaders: ancestors,
                header: leaf, flatRowOffset: UInt64(start), rowCount: UInt64(count)
            ))
        }
        return result
    }

    private static func withRenderedGroups(_ snapshot: ViewSnapshot) -> ViewSnapshot {
        if !snapshot.renderedGroups.isEmpty || snapshot.rows.isEmpty { return snapshot }
        return ViewSnapshot(
            sessionId: snapshot.sessionId, viewId: snapshot.viewId, title: snapshot.title,
            sourceKind: snapshot.sourceKind, generation: snapshot.generation, revision: snapshot.revision,
            readVersion: snapshot.readVersion, definitionVersion: snapshot.definitionVersion,
            phase: snapshot.phase, capabilities: snapshot.capabilities, readOnlyCeiling: snapshot.readOnlyCeiling,
            layout: snapshot.layout, path: snapshot.path,
            activeSortField: snapshot.activeSortField, activeSortDirection: snapshot.activeSortDirection,
            sections: snapshot.sections,
            renderedGroups: computeRenderedGroups(sections: snapshot.sections, rows: snapshot.rows),
            rows: snapshot.rows, selection: snapshot.selection, anchor: snapshot.anchor,
            hasPrevious: snapshot.hasPrevious, hasNext: snapshot.hasNext,
            residentPageCount: snapshot.residentPageCount, totalRows: snapshot.totalRows,
            pendingActions: snapshot.pendingActions, refreshNotice: snapshot.refreshNotice,
            search: snapshot.search, columnNavigator: snapshot.columnNavigator,
            columnAnchorRestore: snapshot.columnAnchorRestore, listColumns: snapshot.listColumns,
            resolvedMedia: snapshot.resolvedMedia, mediaError: snapshot.mediaError,
            lastRefreshError: snapshot.lastRefreshError, batchContext: snapshot.batchContext,
            randomOrderRules: snapshot.randomOrderRules
        )
    }

    private let box: LockedBox<State>
    private let streamId = UUID().uuidString
    private let stateChannel = StreamChannel<UiRowFrame>()
    private let factChannel = StreamChannel<UiFactEvent>()

    init(
        initial: ViewSnapshot,
        pagedDataset: [ViewRow] = [],
        searchPagedDataset: [ViewRow] = [],
        columnPagedDatasets: [Int: [ViewRow]] = [:],
        pageSize: Int = 64,
        maxResidentPages: Int = 3
    ) {
        let initialWithGroups = Self.withRenderedGroups(initial)
        var colStart: [Int: Int] = [:]
        var colCount: [Int: Int] = [:]
        if let nav = initialWithGroups.columnNavigator {
            for col in nav.columns {
                colStart[col.columnIndex] = col.windowStartIndex
                colCount[col.columnIndex] = max(1, (col.rows.count + pageSize - 1) / pageSize)
            }
        }
        self.box = LockedBox(State(
            revision: 1,
            snapshot: initialWithGroups,
            persistedWideColumns: initialWithGroups.listColumns.visibleColumns,
            pagedDataset: pagedDataset,
            searchPagedDataset: searchPagedDataset,
            columnPagedDatasets: columnPagedDatasets,
            columnWindowStartPage: colStart,
            columnWindowPageCount: colCount,
            pageSize: pageSize,
            maxResidentPages: maxResidentPages,
            windowStartPage: 0,
            windowPageCount: pagedDataset.isEmpty ? 1 : max(1, (initial.rows.count + pageSize - 1) / pageSize)
        ))
    }

    var reportedViewportAnchors: [(firstVisibleRowId: String?, visibleCount: Int, pixelOffset: Double?)] {
        box.withLock { $0.reportedViewportAnchors }
    }

    let viewportReplyGate = LockedBox<(row: String, stream: AsyncStream<Void>)?>(nil)

    var reRandomizeRuleRequests: [(commandId: String, ruleKey: String?, scope: [String]?, orderIndex: Int?, expectedVersion: ItemVersion?)] {
        box.withLock { $0.reRandomizeRuleRequests }
    }

    func setNextReRandomizeConflictMessage(_ message: String?) {
        box.withLock { $0.nextReRandomizeConflictMessage = message }
    }

    func setResetColumnToPage1OnExitSearch(_ reset: Bool) {
        box.withLock { $0.resetColumnToPage1OnExitSearch = reset }
    }

    func setViewportAnchor(
        firstVisibleRowId: String?,
        visibleRowIds: [String],
        pixelOffset: Double?
    ) async throws -> UiSnapshotEnvelope {
        let env: UiSnapshotEnvelope = try box.withLock { s in
            s.receivedIntents.append("set_viewport_anchor")
            s.reportedViewportAnchors.append((firstVisibleRowId, visibleRowIds.count, pixelOffset))
            if let first = firstVisibleRowId, !first.isEmpty {
                let px = pixelOffset ?? s.latestViewportAnchor?.pixelOffset ?? 0.0
                s.latestViewportAnchor = ViewportAnchorState(firstVisibleRowId: first, pixelOffset: px)
            }
            s.revision += 1
            return contractEnvelope(instanceId: instanceId, revision: s.revision, generation: s.snapshot.generation, json: try UiJson.encode(s.snapshot), eventCursor: events.current)
        }
        emitRows(env)
        if let gate = viewportReplyGate.withLock({ $0 }), gate.row == firstVisibleRowId {
            for await _ in gate.stream { break }
        }
        return env
    }

    func viewportAnchorJson() throws -> String? {
        try box.withLock { s in
            guard let anchor = s.latestViewportAnchor else { return nil }
            return try UiJson.encode(anchor)
        }
    }

    var persistedWideColumns: [ListColumnSpec] {
        box.withLock { $0.persistedWideColumns }
    }

    var openedRowIds: [String] { box.withLock { $0.openedRowIds } }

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

    // Keep viewport replies on the delivered page while synchronous reads see the writer's new page.
    func stageSnapshot(_ next: ViewSnapshot) {
        box.withLock { $0.unpublishedSnapshot = next }
    }

    func pushCustomSnapshot(_ transform: (ViewSnapshot) -> ViewSnapshot) throws {
        let env: UiSnapshotEnvelope = try box.withLock { s in
            s.revision += 1
            s.unpublishedSnapshot = nil
            s.snapshot = Self.withRenderedGroups(transform(s.snapshot))
            return contractEnvelope(instanceId: instanceId, revision: s.revision, generation: s.snapshot.generation, json: try UiJson.encode(s.snapshot), eventCursor: events.current)
        }
        emitRows(env)
    }

    func snapshot() throws -> UiSnapshotEnvelope {
        try box.withLock { s in
            let current = s.unpublishedSnapshot ?? s.snapshot
            return contractEnvelope(instanceId: instanceId, revision: s.revision, generation: current.generation, json: try UiJson.encode(current), eventCursor: events.current)
        }
    }

    func emitRows(_ snapshot: UiSnapshotEnvelope, base: UInt64? = nil, lists: [UiRowBatch] = []) {
        stateChannel.yield(UiRowFrame(sessionId: streamId, base: base, snapshot: snapshot, lists: lists))
    }

    func rowUpdates() -> UniFfiStream<UiRowFrame> { stateChannel.stream() }
    func facts() -> UniFfiStream<UiFactEvent> { factChannel.stream() }

    func observePane() throws -> any UiObservedStreamDriver {
        ContractObservedStream(
            initial: try snapshot(),
            updates: UniFfiStream(AsyncStream { $0.finish() }),
            facts: factChannel.stream()
        )
    }

    func observeRows() throws -> any UiObservedRowStreamDriver {
        let env = try snapshot()
        return ContractObservedRowStream(
            initial: UiRowFrame(sessionId: streamId, base: nil, snapshot: env, lists: []),
            updates: stateChannel.stream()
        )
    }

    func dispatchJson(intentJson: String) async throws -> UiSnapshotEnvelope {
        let obj = try JSONSerialization.jsonObject(with: Data(intentJson.utf8)) as? [String: Any] ?? [:]
        let kind = obj["kind"] as? String ?? ""
        if kind == "run_action" {
            let actionKey = obj["action_key"] as? String ?? ""
            let rowId = obj["row_id"] as? String
            let commandId = obj["command_id"] as? String ?? UUIDv7.generate()
            let payloadJson: String? = obj["payload"].flatMap { val in
                guard !(val is NSNull), let data = try? JSONSerialization.data(withJSONObject: val) else { return nil }
                return String(decoding: data, as: UTF8.self)
            }
            return try await runActionJson(actionKey: actionKey, rowId: rowId, commandId: commandId, payloadJson: payloadJson)
        }

        var emittedFacts: [UiFactEvent] = []
        var readyMediaTarget: MediaOpenTarget?
        let env: UiSnapshotEnvelope = try box.withLock { s in
            s.receivedIntents.append(kind)
            if kind == "apply_refresh", let next = s.unpublishedSnapshot {
                let normalized = Self.withRenderedGroups(next)
                s.revision += 1
                s.snapshot = normalized
                s.unpublishedSnapshot = nil
                return contractEnvelope(instanceId: instanceId, revision: s.revision, generation: normalized.generation, json: try UiJson.encode(normalized), eventCursor: events.current)
            }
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
            var readOnlyCeiling = snap.readOnlyCeiling
            var definitionVersion = snap.definitionVersion
            var randomOrderRules = snap.randomOrderRules
            var title = snap.title

            // Paged lists use the first visible row accepted before the intent.
            if !s.pagedDataset.isEmpty, let first = s.latestViewportAnchor?.firstVisibleRowId,
               kind == "request_page" || kind == "enter_search" {
                anchor = ViewAnchor(rowId: first, lastKnownKeys: nil)
            }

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

            case "targeted_work_invalidated", "targeted_work_invalidated_versioned":
                if let removed = obj["removed_from_filter"] as? Bool {
                    s.receivedRemovedFromFilterPatches.append(removed)
                }

            case "restore_context":
                if let rawLayout = obj["layout"] as? String, let parsed = ViewLayout(rawValue: rawLayout) {
                    layout = parsed
                }
                if let sel = obj["selection"] as? String {
                    selection = sel
                }
                if let anchorRow = obj["anchor"] as? String {
                    anchor = ViewAnchor(rowId: anchorRow, lastKnownKeys: nil)
                }

            case "update_search_text", "submit_search":
                let text = obj["text"] as? String ?? search.queryText
                search = SearchUiState(
                    isActive: !text.isEmpty,
                    inputExpanded: kind == "update_search_text" || search.inputExpanded,
                    queryText: text,
                    readiness: .ready,
                    restoreContext: search.restoreContext
                )
                if text == "__no_hits__" {
                    phase = .empty
                } else if search.isActive && !s.searchPagedDataset.isEmpty {
                    s.searchWindowStartPage = 0
                    s.searchWindowPageCount = 1
                    let endIdx = min(s.searchPagedDataset.count, s.pageSize)
                    rows = Array(s.searchPagedDataset[0..<endIdx])
                    hasPrevious = false
                    hasNext = endIdx < s.searchPagedDataset.count
                    residentPageCount = 1
                    phase = rows.isEmpty ? .empty : .ready
                    if layout == .column {
                        let searchCol = ColumnState(
                            columnIndex: 0,
                            title: "Search: \(search.queryText)",
                            path: [],
                            generation: snap.generation,
                            rows: rows,
                            selection: selection,
                            hasMore: hasNext,
                            hasPrev: hasPrevious,
                            windowStartIndex: 0,
                            residentPageCount: 1,
                            anchor: anchor,
                            loading: false
                        )
                        colNav = ColumnNavigatorSnapshot(
                            breadcrumbCollapsedAncestors: [],
                            visibleColumnIndices: [0],
                            columns: [searchCol],
                            inspectorFile: nil
                        )
                    }
                }

            case "open_media":
                if let rowId = obj["row_id"] as? String,
                   let row = rows.first(where: { $0.rowId == rowId })
                {
                    s.openedRowIds.append(rowId)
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
                    readyMediaTarget = target
                    emittedFacts.append(events.next(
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
                    // Priority 0 and 1 columns stay visible even below their combined minimum width.
                    let isCompact = width < cols.minWideWidth
                    cols = ListColumnsLayoutSnapshot(
                        isCompact: isCompact,
                        showStickyHeader: !isCompact,
                        availableWidth: width,
                        minWideWidth: cols.minWideWidth,
                        visibleColumns: isCompact ? s.persistedWideColumns.filter { $0.compactPriority <= 1 } : s.persistedWideColumns,
                        overflowToInspector: isCompact ? s.persistedWideColumns.filter { $0.compactPriority > 1 }.map(\.fieldKey) : []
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
                    s.preSearchColumnNavigator = colNav
                    s.preSearchRows = rows
                }
                search = SearchUiState(isActive: search.isActive, inputExpanded: true, queryText: search.queryText, readiness: search.readiness, restoreContext: nil)

            case "set_visible":
                if let first = obj["first_visible_row_id"] as? String, rows.contains(where: { $0.rowId == first }) {
                    anchor = ViewAnchor(rowId: first, lastKnownKeys: nil)
                }

            case "exit_search":
                search = SearchUiState(isActive: false, inputExpanded: false, queryText: "", readiness: .ready, restoreContext: nil)
                selection = s.preSearchSelection
                anchor = s.preSearchAnchor
                layout = s.preSearchLayout
                if let savedCols = s.preSearchColumnNavigator {
                    if s.resetColumnToPage1OnExitSearch {
                        // Simulate real Rust ExitSearch resetting deep active column back to Page 1 (rows 0..<pageSize)!
                        let resetCols: [ColumnState] = savedCols.columns.map { col in
                            if let dataset = s.columnPagedDatasets[col.columnIndex], !dataset.isEmpty {
                                s.columnWindowStartPage[col.columnIndex] = 0
                                s.columnWindowPageCount[col.columnIndex] = 1
                                let firstEnd = min(dataset.count, s.pageSize)
                                return ColumnState(
                                    columnIndex: col.columnIndex, title: col.title, path: col.path,
                                    directoryKey: col.directoryKey, generation: col.generation + 1,
                                    rows: Array(dataset[0..<firstEnd]),
                                    selection: col.selection,
                                    cursor: firstEnd < dataset.count ? "cursor-\(firstEnd)" : nil,
                                    hasMore: firstEnd < dataset.count,
                                    prevCursor: nil, hasPrev: false,
                                    windowStartIndex: 0, residentPageCount: 1,
                                    anchor: col.anchor, loading: false
                                )
                            }
                            return col
                        }
                        colNav = ColumnNavigatorSnapshot(
                            breadcrumbCollapsedAncestors: savedCols.breadcrumbCollapsedAncestors,
                            visibleColumnIndices: savedCols.visibleColumnIndices,
                            columns: resetCols,
                            inspectorFile: savedCols.inspectorFile
                        )
                    } else {
                        colNav = savedCols
                    }
                }
                if !s.pagedDataset.isEmpty {
                    // Keep the hits until the test delivers the relocated page.
                    phase = .loading
                } else {
                    if !s.preSearchRows.isEmpty { rows = s.preSearchRows }
                    phase = .ready
                }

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

            case "column_request_page", "column_request_prev_page":
                let colIdx = (obj["column_index"] as? Int) ?? 0
                let isPrev = (kind == "column_request_prev_page")
                if search.isActive && colIdx == 0 && !s.searchPagedDataset.isEmpty {
                    let totalPages = max(1, (s.searchPagedDataset.count + s.pageSize - 1) / s.pageSize)
                    if isPrev {
                        if s.searchWindowStartPage > 0 {
                            s.searchWindowStartPage -= 1
                            s.searchWindowPageCount = min(s.maxResidentPages, totalPages - s.searchWindowStartPage)
                        }
                    } else {
                        let nextEnd = min(totalPages, s.searchWindowStartPage + s.searchWindowPageCount + 1)
                        if nextEnd > s.searchWindowStartPage + s.searchWindowPageCount {
                            if nextEnd - s.searchWindowStartPage > s.maxResidentPages {
                                s.searchWindowStartPage = nextEnd - s.maxResidentPages
                                s.searchWindowPageCount = s.maxResidentPages
                            } else {
                                s.searchWindowPageCount = nextEnd - s.searchWindowStartPage
                            }
                        }
                    }
                    let startIdx = s.searchWindowStartPage * s.pageSize
                    let endIdx = min(s.searchPagedDataset.count, (s.searchWindowStartPage + s.searchWindowPageCount) * s.pageSize)
                    rows = Array(s.searchPagedDataset[startIdx..<endIdx])
                    hasPrevious = s.searchWindowStartPage > 0
                    hasNext = endIdx < s.searchPagedDataset.count
                    residentPageCount = s.searchWindowPageCount
                    let searchCol = ColumnState(
                        columnIndex: 0,
                        title: "Search: \(search.queryText)",
                        path: [],
                        generation: snap.generation,
                        rows: rows,
                        selection: selection,
                        hasMore: hasNext,
                        hasPrev: hasPrevious,
                        windowStartIndex: s.searchWindowStartPage,
                        residentPageCount: s.searchWindowPageCount,
                        anchor: anchor,
                        loading: false
                    )
                    colNav = ColumnNavigatorSnapshot(
                        breadcrumbCollapsedAncestors: [],
                        visibleColumnIndices: [0],
                        columns: [searchCol],
                        inspectorFile: nil
                    )
                } else if let nav = colNav,
                          let dataset = s.columnPagedDatasets[colIdx],
                          !dataset.isEmpty,
                          let pos = nav.columns.firstIndex(where: { $0.columnIndex == colIdx })
                {
                    let totalPages = max(1, (dataset.count + s.pageSize - 1) / s.pageSize)
                    var startPage = s.columnWindowStartPage[colIdx] ?? 0
                    var pageCount = s.columnWindowPageCount[colIdx] ?? 1
                    if isPrev {
                        if startPage > 0 {
                            startPage -= 1
                            pageCount = min(s.maxResidentPages, totalPages - startPage)
                        }
                    } else {
                        let nextEnd = min(totalPages, startPage + pageCount + 1)
                        if nextEnd > startPage + pageCount {
                            if nextEnd - startPage > s.maxResidentPages {
                                startPage = nextEnd - s.maxResidentPages
                                pageCount = s.maxResidentPages
                            } else {
                                pageCount = nextEnd - startPage
                            }
                        }
                    }
                    s.columnWindowStartPage[colIdx] = startPage
                    s.columnWindowPageCount[colIdx] = pageCount
                    let startIdx = startPage * s.pageSize
                    let endIdx = min(dataset.count, (startPage + pageCount) * s.pageSize)
                    let oldCol = nav.columns[pos]
                    let updatedCol = ColumnState(
                        columnIndex: oldCol.columnIndex,
                        title: oldCol.title,
                        path: oldCol.path,
                        directoryKey: oldCol.directoryKey,
                        generation: oldCol.generation,
                        rows: Array(dataset[startIdx..<endIdx]),
                        selection: oldCol.selection,
                        cursor: endIdx < dataset.count ? "cursor-\(endIdx)" : nil,
                        hasMore: endIdx < dataset.count,
                        prevCursor: startPage > 0 ? "prev-\(startPage)" : nil,
                        hasPrev: startPage > 0,
                        windowStartIndex: startPage,
                        residentPageCount: pageCount,
                        anchor: oldCol.anchor,
                        loading: false
                    )
                    var updatedCols = nav.columns
                    updatedCols[pos] = updatedCol
                    colNav = ColumnNavigatorSnapshot(
                        breadcrumbCollapsedAncestors: nav.breadcrumbCollapsedAncestors,
                        visibleColumnIndices: nav.visibleColumnIndices,
                        columns: updatedCols,
                        inspectorFile: nav.inspectorFile
                    )
                }

            case "re_randomize_rule":
                let commandId = (obj["command_id"] as? String) ?? "cmd-rerand"
                let ruleKey = obj["rule_key"] as? String
                let scope = obj["scope"] as? [String]
                let orderIndex = obj["order_index"] as? Int
                let expectedVersion: ItemVersion?
                if let verObj = obj["expected_version"],
                   !(verObj is NSNull),
                   let data = try? JSONSerialization.data(withJSONObject: verObj)
                {
                    expectedVersion = try? JSONDecoder().decode(ItemVersion.self, from: data)
                } else {
                    expectedVersion = nil
                }
                s.reRandomizeRuleRequests.append((commandId, ruleKey, scope, orderIndex, expectedVersion))
                if let conflictMsg = s.nextReRandomizeConflictMessage {
                    s.nextReRandomizeConflictMessage = nil
                    let errJson = try UiJson.encode(UiError(code: .conflict, message: conflictMsg))
                    emittedFacts.append(events.next(
                        kind: "action_failed",
                        json: #"{"session_id":"\#(snap.sessionId)","command_id":"\#(commandId)","action_key":"view.rerandomize","error":\#(errJson)}"#
                    ))
                } else if snap.readOnlyCeiling {
                    let errJson = try UiJson.encode(UiError(code: .permissionDenied, message: "Read-only ceiling blocks re-randomize"))
                    emittedFacts.append(events.next(
                        kind: "action_failed",
                        json: #"{"session_id":"\#(snap.sessionId)","command_id":"\#(commandId)","action_key":"view.rerandomize","error":\#(errJson)}"#
                    ))
                } else {
                    s.rerandomizeCount += 1
                    rows = Array(rows.reversed())
                    emittedFacts.append(events.next(
                        kind: "view_re_randomized",
                        json: #"{"session_id":"\#(snap.sessionId)","view_id":"\#(snap.viewId)","command_id":"\#(commandId)","scope":\#(try UiJson.encode(scope ?? [])),"new_seed":"seed-\#(s.rerandomizeCount)","new_version":[]}"#
                    ))
                }

            case "set_read_only_ceiling":
                readOnlyCeiling = (obj["read_only"] as? Bool) ?? false

            case "definition_versioned_refreshed":
                if let verObj = obj["definition_version"],
                   !(verObj is NSNull),
                   let data = try? JSONSerialization.data(withJSONObject: verObj),
                   let decodedVer = try? JSONDecoder().decode(ItemVersion.self, from: data)
                {
                    definitionVersion = decodedVer
                }
                if let specObj = obj["spec"],
                   !(specObj is NSNull),
                   let data = try? JSONSerialization.data(withJSONObject: specObj),
                   let decodedSpec = try? UiJson.decode(ViewSpec.self, from: String(decoding: data, as: UTF8.self))
                {
                    title = decodedSpec.name
                    var extractedRules: [RandomOrderRuleDescriptor] = []
                    for (idx, order) in decodedSpec.query.orders.enumerated() {
                        if case let .random(seed) = order.kind {
                            let scope = order.scope
                            let fp = String(seed.prefix(16))
                            extractedRules.append(RandomOrderRuleDescriptor(
                                ruleKey: "scope:\(scope.joined(separator: "/")):seed:\(fp)",
                                orderIndex: idx,
                                scope: scope,
                                seedFingerprint: fp
                            ))
                        }
                    }
                    if !extractedRules.isEmpty {
                        randomOrderRules = extractedRules
                    }
                }

            case "begin_column_anchor_restore":
                if let rawTargets = obj["targets"],
                   let data = try? JSONSerialization.data(withJSONObject: rawTargets),
                   let decoded = try? JSONDecoder().decode([ColumnAnchorRestoreTarget].self, from: data)
                {
                    s.columnRestoreTargets = decoded
                    s.columnRestoreReady = [:]
                    s.columnRestoreRounds = 0
                }

            case "acknowledge_column_anchor_applied":
                if let colIdx = obj["column_index"] as? Int {
                    s.columnRestoreReady.removeValue(forKey: colIdx)
                }

            case "cancel_column_anchor_restore":
                s.columnRestoreTargets = []
                s.columnRestoreReady = [:]
                s.columnRestoreRounds = 0

            default:
                break
            }

            // Sink 7: Bounded Rust-modeled column-anchor cascade recovery (up to 16 rounds).
            if !search.isActive, phase != .loading, var nav = colNav, !s.columnRestoreTargets.isEmpty {
                var remaining: [ColumnAnchorRestoreTarget] = []
                for target in s.columnRestoreTargets {
                    let targetColIdx = target.columnIndex.map(Int.init)
                    guard let pos = nav.columns.firstIndex(where: { col in
                        if ViewPaneViewController.rustColumnIdentityKey(for: col) == target.directoryIdentityKey {
                            return true
                        }
                        if col.directoryKey == nil, let tIdx = targetColIdx {
                            return col.columnIndex == tIdx
                        }
                        return false
                    }) else {
                        remaining.append(target)
                        continue
                    }
                    let colIdx = nav.columns[pos].columnIndex
                    var col = nav.columns[pos]
                    if let targetRowId = target.rowId, !targetRowId.isEmpty {
                        while !col.rows.contains(where: { $0.rowId == targetRowId })
                            && col.hasMore && s.columnRestoreRounds < 16,
                            let dataset = s.columnPagedDatasets[colIdx], !dataset.isEmpty
                        {
                            s.columnRestoreRounds += 1
                            s.receivedIntents.append("column_request_page")
                            let totalPages = max(1, (dataset.count + s.pageSize - 1) / s.pageSize)
                            var startPage = s.columnWindowStartPage[colIdx] ?? 0
                            var pageCount = s.columnWindowPageCount[colIdx] ?? 1
                            let nextEnd = min(totalPages, startPage + pageCount + 1)
                            if nextEnd > startPage + pageCount {
                                if nextEnd - startPage > s.maxResidentPages {
                                    startPage = nextEnd - s.maxResidentPages
                                    pageCount = s.maxResidentPages
                                } else {
                                    pageCount = nextEnd - startPage
                                }
                            } else { break }
                            s.columnWindowStartPage[colIdx] = startPage
                            s.columnWindowPageCount[colIdx] = pageCount
                            let startIdx = startPage * s.pageSize
                            let endIdx = min(dataset.count, (startPage + pageCount) * s.pageSize)
                            col = ColumnState(
                                columnIndex: col.columnIndex, title: col.title, path: col.path,
                                directoryKey: col.directoryKey, generation: col.generation,
                                rows: Array(dataset[startIdx..<endIdx]),
                                selection: col.selection, hasMore: endIdx < dataset.count,
                                hasPrev: startPage > 0, windowStartIndex: startPage,
                                residentPageCount: pageCount, anchor: col.anchor, loading: false
                            )
                            var colsArr = nav.columns
                            colsArr[pos] = col
                            nav = ColumnNavigatorSnapshot(
                                breadcrumbCollapsedAncestors: nav.breadcrumbCollapsedAncestors,
                                visibleColumnIndices: nav.visibleColumnIndices,
                                columns: colsArr,
                                inspectorFile: nav.inspectorFile
                            )
                            colNav = nav
                        }
                        let found = col.rows.contains(where: { $0.rowId == targetRowId })
                        s.columnRestoreReady[colIdx] = ReadyColumnAnchor(
                            columnIndex: UInt64(colIdx),
                            directoryIdentityKey: target.directoryIdentityKey,
                            rowId: targetRowId,
                            pixelOffsetPx: target.pixelOffsetPx,
                            fallback: !found
                        )
                    } else {
                        s.columnRestoreReady[colIdx] = ReadyColumnAnchor(
                            columnIndex: UInt64(colIdx),
                            directoryIdentityKey: target.directoryIdentityKey,
                            rowId: nil,
                            pixelOffsetPx: target.pixelOffsetPx,
                            fallback: false
                        )
                    }
                }
                s.columnRestoreTargets = remaining
            }
            let columnAnchorRestore: ColumnAnchorRestoreSnapshot? =
                (!s.columnRestoreTargets.isEmpty || !s.columnRestoreReady.isEmpty)
                    ? ColumnAnchorRestoreSnapshot(
                        pendingCount: UInt64(s.columnRestoreTargets.count),
                        roundsUsed: s.columnRestoreRounds,
                        maxRounds: 16,
                        readyAnchors: s.columnRestoreReady.keys.sorted().compactMap { s.columnRestoreReady[$0] }
                    )
                    : nil

            snap = ViewSnapshot(
                sessionId: snap.sessionId, viewId: snap.viewId, title: title, sourceKind: snap.sourceKind,
                generation: snap.generation, revision: s.revision + 1, readVersion: snap.readVersion,
                definitionVersion: definitionVersion,
                phase: phase, capabilities: snap.capabilities, readOnlyCeiling: readOnlyCeiling,
                layout: layout, path: snap.path,
                activeSortField: activeSortField, activeSortDirection: activeSortDirection,
                sections: snap.sections,
                renderedGroups: Self.computeRenderedGroups(sections: snap.sections, rows: rows),
                rows: rows, selection: selection, anchor: anchor,
                hasPrevious: hasPrevious, hasNext: hasNext,
                residentPageCount: residentPageCount, totalRows: snap.totalRows,
                pendingActions: snap.pendingActions, refreshNotice: snap.refreshNotice,
                search: search, columnNavigator: colNav,
                columnAnchorRestore: columnAnchorRestore, listColumns: cols,
                resolvedMedia: snap.resolvedMedia, mediaError: snap.mediaError,
                lastRefreshError: snap.lastRefreshError,
                batchContext: snap.batchContext,
                randomOrderRules: randomOrderRules
            )
            s.revision += 1
            s.snapshot = snap
            return contractEnvelope(instanceId: instanceId, revision: s.revision, generation: snap.generation, json: try UiJson.encode(snap), eventCursor: events.current)
        }
        emitRows(env)
        for f in emittedFacts { factChannel.yield(f) }
        if let target = readyMediaTarget, let bridge = onMediaOpenReady.withLock({ $0 }) {
            await bridge(target)
        }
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
                emittedFacts.append(events.next(
                    kind: "action_requested",
                    json: #"{"session_id":"\#(snap.sessionId)","action_key":"view.rerandomize","command_id":"\#(commandId)"}"#
                ))
                if snap.readOnlyCeiling {
                    let errJson = try UiJson.encode(UiError(code: .permissionDenied, message: "Read-only ceiling blocks re-randomize"))
                    emittedFacts.append(events.next(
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
                    emittedFacts.append(events.next(
                        kind: "view_re_randomized",
                        json: #"{"session_id":"\#(snap.sessionId)","view_id":"\#(snap.viewId)","command_id":"\#(commandId)","scope":[],"new_seed":"seed-\#(nextRerandCount)","new_version":[]}"#
                    ))
                }
            } else {
                let rowPart = rowId.map { #","row_id":\#((try? UiJson.encode($0)) ?? "\"\"")"# } ?? ""
                emittedFacts.append(events.next(
                    kind: "action_requested",
                    json: #"{"session_id":"\#(snap.sessionId)","action_key":"\#(actionKey)","command_id":"\#(commandId)"\#(rowPart)}"#
                ))
            }
            s.revision += 1
            s.snapshot = snap
            return contractEnvelope(instanceId: instanceId, revision: s.revision, generation: snap.generation, json: try UiJson.encode(snap), eventCursor: events.current)
        }
        emitRows(env)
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
            return contractEnvelope(instanceId: instanceId, revision: s.revision, generation: updated.generation, json: try UiJson.encode(updated), eventCursor: events.current)
        }
        emitRows(env)
        return env
    }

    func close() async throws -> UiCloseReport {
        stateChannel.finish()
        factChannel.finish()
        return UiCloseReport(clean: true, errors: [])
    }
}

private final class ContractInspectorDriver: @unchecked Sendable {
    let instanceId = UUID().uuidString
    private let events = ContractEventCursor()
    let beforeWriteDecision = LockedBox<(@Sendable () async -> Void)?>(nil)
    private let box: LockedBox<(UInt64, InspectorSnapshot)>
    let selectedTargets = LockedBox<[InspectorTarget]>([])
    private let stateChannel = StreamChannel<UiSnapshotEnvelope>()
    private let factChannel = StreamChannel<UiFactEvent>()

    init(initial: InspectorSnapshot = .init()) {
        self.box = LockedBox((1, initial))
    }

    func setSnapshot(_ next: InspectorSnapshot) throws {
        let env: UiSnapshotEnvelope = try box.withLock { pair in
            pair.0 += 1
            pair.1 = next
            return contractEnvelope(instanceId: instanceId, revision: pair.0, generation: next.generation, json: try UiJson.encode(next), eventCursor: events.current)
        }
        stateChannel.yield(env)
    }

    /// Replay a delayed stream update without rolling back the authoritative writer.
    func replay(_ snapshot: InspectorSnapshot) throws {
        let revision = box.withLock { $0.0 }
        stateChannel.yield(contractEnvelope(
            instanceId: instanceId, revision: revision + 1, generation: snapshot.generation, json: try UiJson.encode(snapshot), eventCursor: events.current
        ))
    }

    func snapshot() throws -> UiSnapshotEnvelope {
        try box.withLock { pair in
            contractEnvelope(instanceId: instanceId, revision: pair.0, generation: pair.1.generation, json: try UiJson.encode(pair.1), eventCursor: events.current)
        }
    }

    func states() -> UniFfiStream<UiSnapshotEnvelope> { stateChannel.stream() }
    func facts() -> UniFfiStream<UiFactEvent> { factChannel.stream() }

    func observe() throws -> any UiObservedStreamDriver {
        ContractObservedStream(initial: try snapshot(), updates: stateChannel.stream(), facts: factChannel.stream())
    }

    func dispatchJson(intentJson: String) async throws -> UiSnapshotEnvelope {
        let obj = try JSONSerialization.jsonObject(with: Data(intentJson.utf8)) as? [String: Any] ?? [:]
        let kind = obj["kind"] as? String ?? ""
        var emittedFacts: [UiFactEvent] = []

        let env: UiSnapshotEnvelope = try box.withLock { pair in
            var cur = pair.1
            switch kind {
            case "select":
                if let target = obj["target"] {
                    let data = try JSONSerialization.data(withJSONObject: target)
                    let decoded = try UiJson.decode(InspectorTarget.self, from: String(decoding: data, as: UTF8.self))
                    selectedTargets.withLock { $0.append(decoded) }
                }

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
                        previousRating100: cur.detail?.rating100,
                        targetId: workId,
                        bindingId: cur.resolvedBindingId ?? cur.detail?.disambiguation.resolvedBindingId ?? cur.target?.bindingId,
                        expectedVersion: cur.detail?.expectedVersion,
                        actionKey: actionKey,
                        params: paramsVal
                    )
                    let payload: [String: JSONValue] = [
                        "kind": .string("write_prepared"),
                        "frozen": try UiJson.decode(JSONValue.self, from: try UiJson.encode(frozen)),
                    ]
                    emittedFacts.append(events.next(kind: "write_prepared", json: try UiJson.encode(payload)))
                } else {
                    let reason = cur.ratingDisabledReason ?? "rating_blocked"
                    let payload: [String: JSONValue] = [
                        "kind": .string("write_rejected"),
                        "action_key": .string(actionKey),
                        "reason": .string(reason),
                    ]
                    emittedFacts.append(events.next(kind: "write_rejected", json: try UiJson.encode(payload)))
                }

            case "work_rating_updated":
                if let workId = obj["work_id"] as? String, let detail = cur.detail {
                    let newRating: Int64? = (obj["new_rating100"] as? Int64)
                        ?? (obj["new_rating100"] as? Int).map(Int64.init)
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
                            resolvedBindingId: cur.resolvedBindingId,
                            activeUndoToken: cur.activeUndoToken,
                            consumedUndoCommandIds: cur.consumedUndoCommandIds
                        )
                    }
                }

            case "offer_undo_token":
                if let tokObj = obj["token"],
                   let data = try? JSONSerialization.data(withJSONObject: tokObj),
                   let token = try? JSONDecoder().decode(UndoToken.self, from: data),
                   !cur.consumedUndoCommandIds.contains(token.originalCommandId)
                {
                    cur = InspectorSnapshot(
                        generation: cur.generation, phase: cur.phase, target: cur.target, detail: cur.detail,
                        canPreview: cur.canPreview, canRate: cur.canRate, ratingDisabledReason: cur.ratingDisabledReason,
                        resolvedWorkId: cur.resolvedWorkId,
                        resolvedArtifactId: cur.resolvedArtifactId,
                        resolvedBindingId: cur.resolvedBindingId,
                        activeUndoToken: token,
                        consumedUndoCommandIds: cur.consumedUndoCommandIds
                    )
                }

            case "mark_undo_consumed":
                if let origId = obj["original_command_id"] as? String {
                    var consumed = cur.consumedUndoCommandIds
                    if !consumed.contains(origId) { consumed.append(origId) }
                    let nextActive = (cur.activeUndoToken?.originalCommandId == origId) ? nil : cur.activeUndoToken
                    cur = InspectorSnapshot(
                        generation: cur.generation, phase: cur.phase, target: cur.target, detail: cur.detail,
                        canPreview: cur.canPreview, canRate: cur.canRate, ratingDisabledReason: cur.ratingDisabledReason,
                        resolvedWorkId: cur.resolvedWorkId,
                        resolvedArtifactId: cur.resolvedArtifactId,
                        resolvedBindingId: cur.resolvedBindingId,
                        activeUndoToken: nextActive,
                        consumedUndoCommandIds: consumed
                    )
                }

            case "sync_consumed_undos":
                if let ids = obj["original_command_ids"] as? [String] {
                    var consumed = cur.consumedUndoCommandIds
                    for id in ids where !consumed.contains(id) { consumed.append(id) }
                    let nextActive: UndoToken? = cur.activeUndoToken.flatMap { consumed.contains($0.originalCommandId) ? nil : $0 }
                    cur = InspectorSnapshot(
                        generation: cur.generation, phase: cur.phase, target: cur.target, detail: cur.detail,
                        canPreview: cur.canPreview, canRate: cur.canRate, ratingDisabledReason: cur.ratingDisabledReason,
                        resolvedWorkId: cur.resolvedWorkId,
                        resolvedArtifactId: cur.resolvedArtifactId,
                        resolvedBindingId: cur.resolvedBindingId,
                        activeUndoToken: nextActive,
                        consumedUndoCommandIds: consumed
                    )
                }

            default:
                break
            }
            pair.0 += 1
            pair.1 = cur
            return contractEnvelope(instanceId: instanceId, revision: pair.0, generation: cur.generation, json: try UiJson.encode(cur), eventCursor: events.current)
        }
        stateChannel.yield(env)
        for f in emittedFacts { factChannel.yield(f) }
        guard kind == "prepare_write_action" else { return env }
        if let pause = beforeWriteDecision.withLock({ $0 }) { await pause() }
        let facts = emittedFacts.map(\.json).joined(separator: ",")
        let decision = #"{"admission":"applied","facts":[\#(facts)],"view_revision":\#(env.viewRevision),"pending_revision":0}"#
        return contractEnvelope(instanceId: instanceId, revision: env.revision, generation: env.generation, json: env.json,
                                eventCursor: env.eventCursor, decisionJson: decision)
    }

    func close() async throws -> UiCloseReport {
        stateChannel.finish()
        factChannel.finish()
        return UiCloseReport(clean: true, errors: [])
    }
}

private final class ContractActionCenterDriver: @unchecked Sendable {
    let instanceId = UUID().uuidString
    private let events = ContractEventCursor()
    let onRatingCommittedFact = LockedBox<(@Sendable (WorkRatingCommittedFact) async -> Void)?>(nil)
    struct CommittedReceipt: Sendable, Equatable {
        let commandId: String
        let workId: String
        let previousRating100: Int64?
        let newRating100: Int64?
        let confirmedVersion: ItemVersion
    }

    struct State {
        var revision: UInt64 = 1
        var snapshot: ActionCenterSnapshot = .init()
        var dispatchedRateCount: Int = 0
        var lastRatingIntent: String?
        var lastUndoVersion: ItemVersion?
        var consumedUndoIds: Set<String> = []
        var rejectedUndoCount: Int = 0
        var workRatings: [String: Int64?] = [:]
        var workVersionCounters: [String: UInt32] = [:]
        var enforceOccVersions: Bool = false
        var deferNextUndoCompletion: Bool = false
        var deferredUndo: (cmdId: String, token: UndoToken)?
        var committedReceipts: [CommittedReceipt] = []
        var rowActionDispatches: [(rowId: String, actionKey: String, commandId: String, payloadJson: String?)] = []
        var onRatingCommitted: (@Sendable (String, Int64?) -> Void)?
    }

    private let box = LockedBox(State())
    private let stateChannel = StreamChannel<UiSnapshotEnvelope>()
    private let factChannel = StreamChannel<UiFactEvent>()

    var dispatchedRateCount: Int { box.withLock { $0.dispatchedRateCount } }
    var lastRatingIntent: String? { box.withLock { $0.lastRatingIntent } }
    var lastUndoVersion: ItemVersion? { box.withLock { $0.lastUndoVersion } }
    var rejectedUndoCount: Int { box.withLock { $0.rejectedUndoCount } }
    var committedReceipts: [CommittedReceipt] { box.withLock { $0.committedReceipts } }
    var rowActionDispatches: [(rowId: String, actionKey: String, commandId: String, payloadJson: String?)] {
        box.withLock { $0.rowActionDispatches }
    }

    func restorePendingRating() {
        let record = ActionRecord(
            commandId: "original", category: .workWrite, actionKey: "work.rate", targetEntityId: "work",
            idempotentReconcilable: true, status: .unknownAwaitingReconcile(reason: "restored_after_restart"),
            createdAtMs: 1, updatedAtMs: 1
        )
        box.withLock {
            $0.snapshot = ActionCenterSnapshot(
                commands: [record.commandId: record], activeByEntity: [record.targetEntityId: record.commandId],
                unresolvedCount: 1
            )
        }
    }

    func setWorkState(workId: String, rating100: Int64?, versionCounter: UInt32, enforceOcc: Bool = true) {
        box.withLock { s in
            s.workRatings[workId] = rating100
            s.workVersionCounters[workId] = versionCounter
            s.enforceOccVersions = enforceOcc
        }
    }

    func currentRating(for workId: String) -> Int64? {
        box.withLock { $0.workRatings[workId] ?? nil }
    }

    func currentVersion(for workId: String) -> ItemVersion {
        let counter = box.withLock { $0.workVersionCounters[workId] ?? 1 }
        return [ItemPeerVersion(peerId: "18446744073709551615", counter: counter)]
    }

    func setOnRatingCommitted(_ handler: (@Sendable (String, Int64?) -> Void)?) {
        box.withLock { $0.onRatingCommitted = handler }
    }

    func setDeferNextUndoCompletion(_ deferCompletion: Bool) {
        box.withLock { $0.deferNextUndoCompletion = deferCompletion }
    }

    /// Completes a previously deferred Pending Undo command, transitioning it to Succeeded & clearing `latestUndo` (P1-7).
    func completeDeferredUndo() throws {
        var factsToEmit: [UiFactEvent] = []
        var ratingCommitEvent: (String, Int64?)?
        var ratingCallback: (@Sendable (String, Int64?) -> Void)?
        let env: UiSnapshotEnvelope? = try box.withLock { s -> UiSnapshotEnvelope? in
            guard let pending = s.deferredUndo else { return nil }
            s.deferredUndo = nil
            ratingCallback = s.onRatingCommitted
            let token = pending.token
            let cmdId = pending.cmdId
            s.consumedUndoIds.insert(token.originalCommandId)
            s.lastUndoVersion = token.confirmedVersion
            let prevRating = s.workRatings[token.workId] ?? nil
            s.workRatings[token.workId] = token.restoreRating100
            let nextCounter = (s.workVersionCounters[token.workId] ?? 1) + 1
            s.workVersionCounters[token.workId] = nextCounter
            let confirmedVer: ItemVersion = [ItemPeerVersion(peerId: "18446744073709551615", counter: nextCounter)]
            ratingCommitEvent = (token.workId, token.restoreRating100)
            let verJson = try UiJson.encode(confirmedVer)
            let restoreJson = token.restoreRating100.map { "\($0)" } ?? "null"
            let receipt = try UiJson.decode(
                CommandReceipt.self,
                from: #"{"command_id":"\#(cmdId)","confirmed_version":\#(verJson),"new_rating100":\#(restoreJson),"rating_cleared":\#(token.restoreRating100 == nil ? "true" : "false")}"#
            )
            var cmds = s.snapshot.commands
            cmds[cmdId] = ActionRecord(
                commandId: cmdId, category: .workWrite, actionKey: "work.undoRating",
                targetEntityId: token.workId, idempotentReconcilable: true,
                status: .succeeded(receipt: receipt),
                createdAtMs: 1_000, updatedAtMs: 1_010
            )
            s.snapshot = ActionCenterSnapshot(commands: cmds, latestUndo: nil)
            let prevJson = prevRating.map { "\($0)" } ?? "null"
            factsToEmit.append(events.next(
                kind: "work_rating_committed",
                json: #"{"command_id":"\#(cmdId)","work_id":"\#(token.workId)","previous_rating100":\#(prevJson),"new_rating100":\#(restoreJson),"confirmed_version":\#(verJson),"retain_playback":true}"#
            ))
            s.revision += 1
            return contractEnvelope(instanceId: instanceId, revision: s.revision, generation: 1, json: try UiJson.encode(s.snapshot), eventCursor: events.current)
        }
        if let ev = ratingCommitEvent { ratingCallback?(ev.0, ev.1) }
        if let env { stateChannel.yield(env) }
        for f in factsToEmit {
            factChannel.yield(f)
            if f.kind == "work_rating_committed",
               let decoded = try? UiJson.decode(WorkRatingCommittedFact.self, from: f.json),
               let bridge = onRatingCommittedFact.withLock({ $0 })
            {
                Task { await bridge(decoded) }
            }
        }
    }

    func snapshot() throws -> UiSnapshotEnvelope {
        try box.withLock { s in
            contractEnvelope(instanceId: instanceId, revision: s.revision, generation: 1, json: try UiJson.encode(s.snapshot), eventCursor: events.current)
        }
    }
    func states() -> UniFfiStream<UiSnapshotEnvelope> { stateChannel.stream() }
    func facts() -> UniFfiStream<UiFactEvent> { factChannel.stream() }

    func observe() throws -> any UiObservedStreamDriver {
        ContractObservedStream(initial: try snapshot(), updates: stateChannel.stream(), facts: factChannel.stream())
    }

    func dispatchViewRowActionDriver(
        view: ContractViewDriver,
        target: UiRowActionTarget,
        actionKey: String,
        commandId: String,
        payloadJson: String?
    ) async throws -> UiSnapshotEnvelope {
        let rowId = target.rowId
        let viewSnap = try UiJson.decode(ViewSnapshot.self, from: try view.snapshot().json)
        if viewSnap.readOnlyCeiling {
            throw UiError(code: .permissionDenied, message: "Cannot execute row action \(actionKey) while read-only")
        }
        guard let row = viewSnap.rows.first(where: { $0.rowId == rowId }) else {
            throw UiError(code: .notFound, message: "Row \(rowId) not found")
        }
        let binding = try target.bindingJson.map { try UiJson.decode(RowBinding.self, from: $0) }
        guard row.itemId == target.itemId, row.workId == target.workId, row.binding == binding else {
            throw UiError(code: .versionChanged, message: "Row target changed")
        }
        guard let action = row.availableActions.first(where: { $0.key == actionKey && $0.enabled }) else {
            throw UiError(code: .permissionDenied, message: "Action \(actionKey) is not enabled on row \(rowId)")
        }
        box.withLock { $0.rowActionDispatches.append((rowId, actionKey, commandId, payloadJson)) }

        guard let workId = row.workId else {
            throw UiError(code: .invalidArgument, message: "Row \(rowId) has no bound Work")
        }

        let input: WorkRatingInput
        if actionKey == "work.clearRating" || actionKey == "work.clear_rating" {
            input = .clear
        } else if let payloadJson, !payloadJson.isEmpty,
                  let obj = try? JSONSerialization.jsonObject(with: Data(payloadJson.utf8)) as? [String: Any]
        {
            if (obj["clear"] as? Bool) == true {
                input = .clear
            } else if let stars = obj["stars"] as? Int, stars >= 1 && stars <= 5 {
                input = .stars(stars: UInt8(stars))
            } else if let exact = obj["rating100"] as? Int64 {
                input = .exact(rating100: exact)
            } else if let exact = obj["rating100"] as? Int {
                input = .exact(rating100: Int64(exact))
            } else {
                throw UiError(code: .invalidArgument, message: "Missing explicit rating value")
            }
        } else if let preset = action.input, let stars = UInt8(preset.trimmingCharacters(in: .whitespacesAndNewlines)), (1...5).contains(stars) {
            input = .stars(stars: stars)
        } else {
            throw UiError(code: .invalidArgument, message: "rating action requires explicit stars or clear input")
        }

        let rateIntent = ActionIntent.rateWork(
            commandId: commandId,
            workId: workId,
            bindingId: row.binding?.bindingId,
            expectedVersion: row.workVersion,
            previousRating100: row.currentRating100,
            input: input,
            activeFilterMayExclude: false
        )
        return try await dispatchJson(intentJson: try UiJson.encode(rateIntent))
    }

    func dispatchJson(intentJson: String) async throws -> UiSnapshotEnvelope {
        let obj = try JSONSerialization.jsonObject(with: Data(intentJson.utf8)) as? [String: Any] ?? [:]
        let kind = obj["kind"] as? String ?? ""
        var factsToEmit: [UiFactEvent] = []
        var ratingCommitEvent: (String, Int64?)?
        var ratingCallback: (@Sendable (String, Int64?) -> Void)?

        let env: UiSnapshotEnvelope = try box.withLock { s in
            ratingCallback = s.onRatingCommitted
            switch kind {
            case "reconcile_pending":
                if s.snapshot.unresolvedCount > 0 {
                    s.snapshot = ActionCenterSnapshot()
                }
            case "rate_work":
                let cmdId = obj["command_id"] as? String ?? "cmd"
                let workId = obj["work_id"] as? String ?? ""
                let prevRating: Int64?
                if let explicitPrev = obj["previous_rating100"] as? Int64 {
                    prevRating = explicitPrev
                } else if let explicitPrevInt = obj["previous_rating100"] as? Int {
                    prevRating = Int64(explicitPrevInt)
                } else {
                    prevRating = s.workRatings[workId] ?? nil
                }

                // OCC check when enabled and expected_version is provided.
                if s.enforceOccVersions,
                   let verObj = obj["expected_version"],
                   !(verObj is NSNull),
                   let vData = try? JSONSerialization.data(withJSONObject: verObj),
                   let expectedVer = try? JSONDecoder().decode(ItemVersion.self, from: vData),
                   let expectedCounter = expectedVer.first?.counter,
                   let liveCounter = s.workVersionCounters[workId],
                   expectedCounter != liveCounter
                {
                    factsToEmit.append(events.next(
                        kind: "conflict_requires_reload",
                        json: #"{"command_id":"\#(cmdId)","target_entity_id":"\#(workId)","reason":"Concurrent update changed Work version (expected \#(expectedCounter), live \#(liveCounter)); reload required"}"#
                    ))
                    s.revision += 1
                    return contractEnvelope(revision: s.revision, generation: 1, json: try UiJson.encode(s.snapshot), eventCursor: events.current)
                }

                s.dispatchedRateCount += 1
                s.lastRatingIntent = intentJson
                let inputObj = obj["input"] as? [String: Any] ?? [:]
                let newRating: Int64?
                if (inputObj["kind"] as? String) == "stars", let stars = inputObj["stars"] as? Int {
                    newRating = Int64(stars * 20)
                } else if (inputObj["kind"] as? String) == "exact", let exact = inputObj["rating100"] as? Int {
                    newRating = Int64(exact)
                } else {
                    newRating = nil
                }
                s.workRatings[workId] = newRating
                let nextCounter = (s.workVersionCounters[workId] ?? UInt32(s.dispatchedRateCount - 1)) + 1
                s.workVersionCounters[workId] = nextCounter
                ratingCommitEvent = (workId, newRating)
                let confirmedVer: ItemVersion = [ItemPeerVersion(peerId: "18446744073709551615", counter: nextCounter)]
                s.committedReceipts.append(CommittedReceipt(
                    commandId: cmdId,
                    workId: workId,
                    previousRating100: prevRating,
                    newRating100: newRating,
                    confirmedVersion: confirmedVer
                ))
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
                factsToEmit.append(events.next(
                    kind: "work_rating_committed",
                    json: #"{"command_id":"\#(cmdId)","work_id":"\#(workId)","previous_rating100":\#(prevJson),"new_rating100":\#(newRatingJson),"confirmed_version":\#(verJson),"retain_playback":true}"#
                ))

            case "dispatch_undo":
                let cmdId = obj["new_command_id"] as? String ?? "cmd-undo"
                if let tokenDict = obj["undo_token"],
                   let data = try? JSONSerialization.data(withJSONObject: tokenDict),
                   let token = try? JSONDecoder().decode(UndoToken.self, from: data)
                {
                    if s.consumedUndoIds.contains(token.originalCommandId) {
                        s.rejectedUndoCount += 1
                        let errJson = try UiJson.encode(UiError(
                            code: .conflict,
                            message: "Undo token for \(token.originalCommandId) was already consumed"
                        ))
                        factsToEmit.append(events.next(
                            kind: "command_rejected",
                            json: #"{"command_id":"\#(cmdId)","action_key":"work.undoRating","error":\#(errJson)}"#
                        ))
                        s.revision += 1
                        return contractEnvelope(revision: s.revision, generation: 1, json: try UiJson.encode(s.snapshot), eventCursor: events.current)
                    }
                    if s.enforceOccVersions,
                       let tokenCounter = token.confirmedVersion.first?.counter,
                       let liveCounter = s.workVersionCounters[token.workId],
                       tokenCounter != liveCounter
                    {
                        s.snapshot = ActionCenterSnapshot(latestUndo: nil)
                        factsToEmit.append(events.next(
                            kind: "conflict_requires_reload",
                            json: #"{"command_id":"\#(cmdId)","target_entity_id":"\#(token.workId)","reason":"Work version changed before Undo (expected \#(tokenCounter), live \#(liveCounter)); reload required"}"#
                        ))
                        s.revision += 1
                        return contractEnvelope(revision: s.revision, generation: 1, json: try UiJson.encode(s.snapshot), eventCursor: events.current)
                    }
                    if s.deferNextUndoCompletion {
                        // P1-7: Simulate real Rust async Undo enqueue — command is `.pending` and `latestUndo`
                        // remains populated until terminal receipt arrives!
                        s.deferNextUndoCompletion = false
                        s.deferredUndo = (cmdId, token)
                        var cmds = s.snapshot.commands
                        cmds[cmdId] = ActionRecord(
                            commandId: cmdId, category: .workWrite, actionKey: "work.undoRating",
                            targetEntityId: token.workId, idempotentReconcilable: true,
                            status: .pending, createdAtMs: 1_000, updatedAtMs: 1_000
                        )
                        s.snapshot = ActionCenterSnapshot(
                            commands: cmds,
                            activeByEntity: [token.workId: cmdId],
                            unresolvedCount: 1,
                            latestUndo: s.snapshot.latestUndo
                        )
                        s.revision += 1
                        return contractEnvelope(revision: s.revision, generation: 1, json: try UiJson.encode(s.snapshot), eventCursor: events.current)
                    }
                    s.consumedUndoIds.insert(token.originalCommandId)
                    s.lastUndoVersion = token.confirmedVersion
                    let prevRating = s.workRatings[token.workId] ?? nil
                    s.workRatings[token.workId] = token.restoreRating100
                    let nextCounter = (s.workVersionCounters[token.workId] ?? 1) + 1
                    s.workVersionCounters[token.workId] = nextCounter
                    let confirmedVer: ItemVersion = [ItemPeerVersion(peerId: "18446744073709551615", counter: nextCounter)]
                    ratingCommitEvent = (token.workId, token.restoreRating100)
                    // Consuming undo clears `latestUndo` and NEVER mints an undo-of-undo token (A06)!
                    s.snapshot = ActionCenterSnapshot(latestUndo: nil)
                    let restoreJson = token.restoreRating100.map { "\($0)" } ?? "null"
                    let prevJson = prevRating.map { "\($0)" } ?? "null"
                    let verJson = try UiJson.encode(confirmedVer)
                    factsToEmit.append(events.next(
                        kind: "work_rating_committed",
                        json: #"{"command_id":"\#(cmdId)","work_id":"\#(token.workId)","previous_rating100":\#(prevJson),"new_rating100":\#(restoreJson),"confirmed_version":\#(verJson),"retain_playback":true}"#
                    ))
                }

            default:
                break
            }
            s.revision += 1
            return contractEnvelope(instanceId: instanceId, revision: s.revision, generation: 1, json: try UiJson.encode(s.snapshot), eventCursor: events.current)
        }

        if let ev = ratingCommitEvent {
            ratingCallback?(ev.0, ev.1)
        }
        stateChannel.yield(env)
        for f in factsToEmit {
            factChannel.yield(f)
            if f.kind == "work_rating_committed",
               let decoded = try? UiJson.decode(WorkRatingCommittedFact.self, from: f.json),
               let bridge = onRatingCommittedFact.withLock({ $0 })
            {
                await bridge(decoded)
            }
        }
        return env
    }

    func close() async throws -> UiCloseReport {
        stateChannel.finish()
        factChannel.finish()
        return UiCloseReport(clean: true, errors: [])
    }
}

// Exercise the same ordered native close requests in tests that attach
// actual playback backends without exposing the fixture's mutable state.
func makeContractMediaStageDriver(paneId: String) -> ContractMediaStageDriver {
    ContractMediaStageDriver(paneId: paneId)
}

/// Acknowledge stop, surface release and backend closure in order. The
/// concrete host owns the underlying playback and native resource cleanup.
final class ContractMediaStageDriver: ReceiptContractDriver, @unchecked Sendable {
    struct State: ContractOwnerState {
        var receipts = ContractReceipts()
        var outstanding: [HostTask] { snapshot.pendingWork.map(\.identity) }
        var revision: UInt64 = 1
        var snapshot: MediaStageSnapshot
        var completedReplies: [String] = []
        var deferReadDrain = false
        var coalesceTerminalState = false
        var terminalReport: MediaStageCloseReport?
        var closeCalls = 0
        var nativeHostAttached = true
        var finishAfterAudio: (@Sendable () async -> Void)?
        var endStateStreamAfterAudio = false
        var endStreamWithoutTerminalSnapshot = false
        var closeWatchdogSeconds: Int? = 30
        var lastBackendClosedAcknowledged: Bool?
        var skippedRustReaderClose: Bool = false
        var sequence: MediaSequence?
        var groupIndex: Int = 0
        var memberIndex: Int = 0
        var deferActiveMediaOpen: Bool = false
        var seekTargets: [UInt64] = []
        var pendingExplicitSeekTargetMs: UInt64? = nil
        var restoreTargetPositions: [UInt64] = []
        var restoreSettledCalls: [(generation: UInt64, positionMs: UInt64)] = []
        var firstNavigationGate: AsyncStream<Void>?
        var holdNavigationReply = false
        var deferNextItem = false
        var beforeNextObservation: (@MainActor @Sendable () -> Void)?
        var navigationEntries: [String] = []
        var reducedNavigation: [String] = []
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
            snapshot: MediaStageSnapshot(paneId: paneId, openId: UUID().uuidString),
            deferActiveMediaOpen: deferActiveMediaOpen
        ))
    }

    var completedReplies: [String] { box.withLock { $0.completedReplies } }
    var lastBackendClosedAcknowledged: Bool? { box.withLock { $0.lastBackendClosedAcknowledged } }
    var skippedRustReaderClose: Bool { box.withLock { $0.skippedRustReaderClose } }
    var seekTargets: [UInt64] { box.withLock { $0.seekTargets } }
    var restoreTargetPositions: [UInt64] { box.withLock { $0.restoreTargetPositions } }
    var restoreSettledCalls: [(generation: UInt64, positionMs: UInt64)] { box.withLock { $0.restoreSettledCalls } }

    func coalesceTerminalState() {
        box.withLock { $0.coalesceTerminalState = true }
    }

    func deferReadDrain() {
        box.withLock { $0.deferReadDrain = true }
    }

    func finishReadDrain() throws {
        let env = try box.withLock { s in
            let cur = s.snapshot
            XCTAssertEqual(cur.closePhase, .drainingReads)
            // A late audio command must not run alongside the teardown work.
            let stale = s.receipts.issue(MediaStageWork.applyAudio(paneId: paneId, volume: 0.13, userMuted: false), generation: cur.mediaGeneration)
            let stop = s.receipts.issue(MediaStageWork.stopAudio(paneId: paneId, mediaGeneration: nil), generation: 0)
            s.snapshot = MediaStageSnapshot(
                paneId: paneId, openId: cur.openId, mediaGeneration: cur.mediaGeneration, currentTarget: cur.currentTarget,
                closePhase: .stoppingAudio, pendingWork: [stale, stop]
            )
            s.revision += 1
            s.receipts.pendingRevision += 1
            return try makeSnapshot(s: s)
        }
        stateChannel.yield(env)
    }

    func setDeferActiveMediaOpen(_ deferOpen: Bool) {
        box.withLock { $0.deferActiveMediaOpen = deferOpen }
    }

    func setOnObservePositionHook(_ hook: (@Sendable () async -> Void)?) {
        box.withLock { $0.onObservePositionHook = hook }
    }

    /// Simulates Rust finishing async media open (`MediaOpened` + `SeekCompleted`) while KEEPING
    /// `restorePendingPositionMs` armed until real playback settles via `restorePositionSettled` (B05 / S3A P1-5)!
    func completeDeferredMediaOpen() throws {
        let env: UiSnapshotEnvelope = try box.withLock { s in
            let cur = s.snapshot
            let ready = MediaStageSnapshot(
                paneId: cur.paneId, openId: cur.openId,
                mediaGeneration: cur.mediaGeneration,
                currentTarget: cur.currentTarget,
                groupIndex: cur.groupIndex,
                memberIndex: cur.memberIndex,
                playbackState: cur.playbackState,
                playbackIntent: cur.playbackIntent,
                positionMs: cur.restorePendingPositionMs ?? cur.positionMs,
                restorePendingPositionMs: cur.restorePendingPositionMs,
                positionIsExplicit: cur.positionIsExplicit,
                durationMs: cur.durationMs,
                volume: cur.volume,
                userMuted: cur.userMuted,
                closePhase: cur.closePhase,
                activeMediaGeneration: cur.mediaGeneration,
                pendingWork: cur.pendingWork
            )
            s.revision += 1
            s.snapshot = ready
            return contractEnvelope(revision: s.revision, generation: ready.mediaGeneration, json: try UiJson.encode(ready))
        }
        stateChannel.yield(env)
    }

    /// Simulates Rust `MediaOpenFailed` while preserving `restorePendingPositionMs` (B05)!
    func simulateMediaOpenFailed(message: String = "Simulated open failure") throws {
        let env: UiSnapshotEnvelope = try box.withLock { s in
            let cur = s.snapshot
            let failed = MediaStageSnapshot(
                paneId: cur.paneId, openId: cur.openId,
                mediaGeneration: cur.mediaGeneration,
                currentTarget: cur.currentTarget,
                groupIndex: cur.groupIndex,
                memberIndex: cur.memberIndex,
                playbackState: .error(error: MediaStageError(kind: .unavailable, message: message, errorId: nil, canRetryInPlace: true)),
                playbackIntent: cur.playbackIntent,
                positionMs: cur.restorePendingPositionMs ?? cur.positionMs,
                restorePendingPositionMs: cur.restorePendingPositionMs,
                positionIsExplicit: cur.positionIsExplicit,
                durationMs: cur.durationMs,
                volume: cur.volume,
                userMuted: cur.userMuted,
                closePhase: cur.closePhase,
                activeMediaGeneration: nil,
                pendingWork: cur.pendingWork
            )
            s.revision += 1
            s.snapshot = failed
            return contractEnvelope(revision: s.revision, generation: failed.mediaGeneration, json: try UiJson.encode(failed))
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

    func emitRetireNativeMedia(generation: UInt64) throws {
        let env: UiSnapshotEnvelope = try box.withLock { s in
            let work = s.receipts.issue(MediaStageWork.retireNativeMedia(paneId: paneId, generation: generation), generation: generation)
            var cur = s.snapshot
            cur = MediaStageSnapshot(
                paneId: cur.paneId, openId: cur.openId, mediaGeneration: cur.mediaGeneration, currentTarget: cur.currentTarget,
                playbackState: cur.playbackState, playbackIntent: cur.playbackIntent,
                positionMs: cur.positionMs, durationMs: cur.durationMs,
                volume: cur.volume, userMuted: cur.userMuted,
                closePhase: cur.closePhase, pendingWork: [work]
            )
            s.revision += 1
            if cur.pendingWork != s.snapshot.pendingWork { s.receipts.pendingRevision += 1 }
            s.snapshot = cur
            return try makeSnapshot(s: s)
        }
        stateChannel.yield(env)
    }

    func withOwner<Result>(_ operation: (inout State) throws -> Result) rethrows -> Result {
        try box.withLock(operation)
    }

    func publish(_ envelope: UiSnapshotEnvelope) {
        if withOwner({ $0.endStreamWithoutTerminalSnapshot && $0.terminalReport != nil }) {
            stateChannel.finish()
            return
        }
        stateChannel.yield(envelope)
    }

    func finishStateStreamCleanly() {
        stateChannel.finish()
    }

    var instanceId: String { withOwner { $0.receipts.instanceId } }

    func makeSnapshot(s: State) throws -> UiSnapshotEnvelope {
        contractEnvelope(instanceId: s.receipts.instanceId, revision: s.revision, generation: s.snapshot.mediaGeneration,
                         json: try UiJson.encode(s.snapshot), pendingRevision: s.receipts.pendingRevision)
    }

    func snapshot() throws -> UiSnapshotEnvelope {
        try box.withLock { try makeSnapshot(s: $0) }
    }

    func states() -> UniFfiStream<UiSnapshotEnvelope> { stateChannel.stream() }
    func facts() -> UniFfiStream<UiFactEvent> { factChannel.stream() }

    func signalDeliveryGap() {
        factChannel.yield(UiFactEvent(cursor: 1, kind: "delivery_gap", json: "{}"))
    }

    func observe() throws -> any UiObservedStreamDriver {
        let hook = withOwner { state in
            defer { state.beforeNextObservation = nil }
            return state.beforeNextObservation
        }
        if let hook { MainActor.assumeIsolated { hook() } }
        return ContractObservedStream(initial: try snapshot(), updates: stateChannel.stream(), facts: factChannel.stream())
    }

    func activeMedia() -> TroveLibraryMedia? { nil }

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
            if kind.hasPrefix("navigate_") {
                let expected = try XCTUnwrap(obj["expected_open_id"] as? String)
                guard expected == cur.openId else { return try makeSnapshot(s: s) }
                s.reducedNavigation.append(kind)
            }
            switch kind {
            case "open_target":
                if let targetObj = obj["target"],
                   let data = try? JSONSerialization.data(withJSONObject: targetObj),
                   let target = try? UiJson.decode(MediaOpenTarget.self, from: String(decoding: data, as: UTF8.self))
                {
                    s.sequence = .flat(items: [target])
                    s.groupIndex = 0
                    s.memberIndex = 0
                    s.pendingExplicitSeekTargetMs = nil
                    let nextGen = cur.mediaGeneration + 1
                    cur = MediaStageSnapshot(
                        paneId: cur.paneId, openId: UUID().uuidString, mediaGeneration: nextGen, currentTarget: target,
                        playbackState: target.mediaKind.supportsAudio ? .playing : .paused,
                        playbackIntent: target.mediaKind.supportsAudio ? .playing : .paused,
                        positionMs: 0, durationMs: cur.durationMs,
                        volume: cur.volume, userMuted: cur.userMuted, closePhase: cur.closePhase,
                        activeMediaGeneration: s.deferActiveMediaOpen ? nil : nextGen,
                        pendingWork: cur.pendingWork
                    )
                }
            case "restore_target":
                if let targetObj = obj["target"],
                   let data = try? JSONSerialization.data(withJSONObject: targetObj),
                   let target = try? UiJson.decode(MediaOpenTarget.self, from: String(decoding: data, as: UTF8.self))
                {
                    let posMs = (obj["position_ms"] as? UInt64) ?? UInt64((obj["position_ms"] as? Int) ?? 0)
                    s.restoreTargetPositions.append(posMs)
                    s.sequence = .flat(items: [target])
                    s.groupIndex = 0
                    s.memberIndex = 0
                    s.pendingExplicitSeekTargetMs = nil
                    let nextGen = cur.mediaGeneration + 1
                    cur = MediaStageSnapshot(
                        paneId: cur.paneId, openId: UUID().uuidString, mediaGeneration: nextGen, currentTarget: target,
                        playbackState: .paused, playbackIntent: .paused,
                        positionMs: posMs,
                        restorePendingPositionMs: posMs > 0 ? posMs : nil,
                        positionIsExplicit: false,
                        durationMs: cur.durationMs,
                        volume: cur.volume, userMuted: cur.userMuted, closePhase: cur.closePhase,
                        activeMediaGeneration: s.deferActiveMediaOpen ? nil : nextGen,
                        pendingWork: cur.pendingWork
                    )
                }
            case "arm_restore_position":
                let posMs = (obj["position_ms"] as? UInt64) ?? UInt64((obj["position_ms"] as? Int) ?? 0)
                cur = MediaStageSnapshot(
                    paneId: cur.paneId, openId: cur.openId, mediaGeneration: cur.mediaGeneration, currentTarget: cur.currentTarget,
                    playbackState: cur.playbackState, playbackIntent: cur.playbackIntent,
                    positionMs: posMs > 0 ? posMs : cur.positionMs,
                    restorePendingPositionMs: posMs > 0 ? posMs : nil,
                    positionIsExplicit: false,
                    durationMs: cur.durationMs,
                    volume: cur.volume, userMuted: cur.userMuted, closePhase: cur.closePhase,
                    activeMediaGeneration: cur.activeMediaGeneration,
                    pendingWork: cur.pendingWork
                )
            case "restore_position_settled":
                let obsGen = (obj["media_generation"] as? UInt64) ?? UInt64((obj["media_generation"] as? Int) ?? 0)
                let posMs = (obj["position_ms"] as? UInt64) ?? UInt64((obj["position_ms"] as? Int) ?? 0)
                s.restoreSettledCalls.append((obsGen, posMs))
                // Match Rust MediaStageSession exactly: ignore late RestorePositionSettled once restore guard
                // was already disarmed (e.g. by explicit user Seek(0))!
                if obsGen == cur.mediaGeneration && cur.restorePendingPositionMs != nil {
                    cur = MediaStageSnapshot(
                        paneId: cur.paneId, openId: cur.openId, mediaGeneration: cur.mediaGeneration, currentTarget: cur.currentTarget,
                        playbackState: cur.playbackState, playbackIntent: cur.playbackIntent,
                        positionMs: posMs,
                        restorePendingPositionMs: nil,
                        positionIsExplicit: cur.positionIsExplicit,
                        durationMs: cur.durationMs,
                        volume: cur.volume, userMuted: cur.userMuted, closePhase: cur.closePhase,
                        activeMediaGeneration: cur.activeMediaGeneration,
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
                        paneId: cur.paneId, openId: UUID().uuidString, mediaGeneration: nextGen, currentTarget: tgt,
                        playbackState: autoPlay ? .playing : .paused,
                        playbackIntent: autoPlay ? .playing : .paused,
                        positionMs: 0, durationMs: cur.durationMs,
                        volume: cur.volume, userMuted: cur.userMuted, closePhase: cur.closePhase,
                        activeMediaGeneration: s.deferActiveMediaOpen ? nil : nextGen,
                        pendingWork: cur.pendingWork
                    )
                }
            case "navigate_next_item":
                if s.deferNextItem {
                    s.deferNextItem = false
                    break
                }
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
                        paneId: cur.paneId, openId: cur.openId, mediaGeneration: nextGen, currentTarget: tgt,
                        playbackState: autoPlay ? .playing : .paused,
                        playbackIntent: autoPlay ? .playing : .paused,
                        positionMs: 0, durationMs: cur.durationMs,
                        volume: cur.volume, userMuted: cur.userMuted, closePhase: cur.closePhase,
                        activeMediaGeneration: s.deferActiveMediaOpen ? nil : nextGen,
                        pendingWork: cur.pendingWork
                    )
                }
            case "navigate_prev_item":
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
                        paneId: cur.paneId, openId: cur.openId, mediaGeneration: nextGen, currentTarget: tgt,
                        playbackState: autoPlay ? .playing : .paused,
                        playbackIntent: autoPlay ? .playing : .paused,
                        positionMs: 0, durationMs: cur.durationMs,
                        volume: cur.volume, userMuted: cur.userMuted, closePhase: cur.closePhase,
                        activeMediaGeneration: s.deferActiveMediaOpen ? nil : nextGen,
                        pendingWork: cur.pendingWork
                    )
                }
            case "navigate_next_work":
                if let seq = s.sequence, s.groupIndex + 1 < Self.groupCount(in: seq) {
                    s.groupIndex += 1
                    s.memberIndex = 0
                    let tgt = Self.target(in: seq, groupIndex: s.groupIndex, memberIndex: s.memberIndex)
                    let autoPlay = tgt?.mediaKind.supportsAudio ?? false
                    let nextGen = cur.mediaGeneration + 1
                    cur = MediaStageSnapshot(
                        paneId: cur.paneId, openId: cur.openId, mediaGeneration: nextGen, currentTarget: tgt,
                        playbackState: autoPlay ? .playing : .paused,
                        playbackIntent: autoPlay ? .playing : .paused,
                        positionMs: 0, durationMs: cur.durationMs,
                        volume: cur.volume, userMuted: cur.userMuted, closePhase: cur.closePhase,
                        activeMediaGeneration: s.deferActiveMediaOpen ? nil : nextGen,
                        pendingWork: cur.pendingWork
                    )
                }
            case "navigate_prev_work":
                if let seq = s.sequence, s.groupIndex > 0 {
                    s.groupIndex -= 1
                    s.memberIndex = 0
                    let tgt = Self.target(in: seq, groupIndex: s.groupIndex, memberIndex: s.memberIndex)
                    let autoPlay = tgt?.mediaKind.supportsAudio ?? false
                    let nextGen = cur.mediaGeneration + 1
                    cur = MediaStageSnapshot(
                        paneId: cur.paneId, openId: cur.openId, mediaGeneration: nextGen, currentTarget: tgt,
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
                    paneId: cur.paneId, openId: cur.openId, mediaGeneration: cur.mediaGeneration, currentTarget: cur.currentTarget,
                    playbackState: .paused, playbackIntent: .paused,
                    positionMs: cur.positionMs, durationMs: cur.durationMs,
                    volume: cur.volume, userMuted: cur.userMuted, closePhase: cur.closePhase,
                    activeMediaGeneration: cur.activeMediaGeneration,
                    pendingWork: cur.pendingWork
                )
            case "play":
                cur = MediaStageSnapshot(
                    paneId: cur.paneId, openId: cur.openId, mediaGeneration: cur.mediaGeneration, currentTarget: cur.currentTarget,
                    playbackState: .playing, playbackIntent: .playing,
                    positionMs: cur.positionMs, durationMs: cur.durationMs,
                    volume: cur.volume, userMuted: cur.userMuted, closePhase: cur.closePhase,
                    activeMediaGeneration: cur.activeMediaGeneration,
                    pendingWork: cur.pendingWork
                )
            case "seek":
                let targetMs = (obj["target_ms"] as? UInt64) ?? UInt64((obj["target_ms"] as? Int) ?? 0)
                s.seekTargets.append(targetMs)
                s.pendingExplicitSeekTargetMs = targetMs
                cur = MediaStageSnapshot(
                    paneId: cur.paneId, openId: cur.openId, mediaGeneration: cur.mediaGeneration, currentTarget: cur.currentTarget,
                    playbackState: cur.playbackState, playbackIntent: cur.playbackIntent,
                    positionMs: targetMs,
                    targetPositionMs: targetMs,
                    restorePendingPositionMs: nil,
                    positionIsExplicit: true,
                    explicitSeekEpoch: cur.explicitSeekEpoch + 1,
                    firstFrameRendered: cur.firstFrameRendered,
                    durationMs: cur.durationMs,
                    volume: cur.volume, userMuted: cur.userMuted,
                    audioOwner: cur.audioOwner, effectiveMuted: cur.effectiveMuted,
                    closePhase: cur.closePhase,
                    activeMediaGeneration: cur.activeMediaGeneration,
                    pendingWork: cur.pendingWork
                )
            case "first_frame_rendered":
                let gen = (obj["media_generation"] as? UInt64) ?? UInt64((obj["media_generation"] as? Int) ?? 0)
                if gen == cur.mediaGeneration {
                    cur = MediaStageSnapshot(
                        paneId: cur.paneId, openId: cur.openId, mediaGeneration: cur.mediaGeneration, currentTarget: cur.currentTarget,
                        playbackState: cur.playbackState, playbackIntent: cur.playbackIntent,
                        positionMs: cur.positionMs, targetPositionMs: cur.targetPositionMs,
                        restorePendingPositionMs: cur.restorePendingPositionMs,
                        positionIsExplicit: cur.positionIsExplicit,
                        explicitSeekEpoch: cur.explicitSeekEpoch,
                        firstFrameRendered: true,
                        durationMs: cur.durationMs,
                        volume: cur.volume, userMuted: cur.userMuted,
                        audioOwner: cur.audioOwner, effectiveMuted: cur.effectiveMuted,
                        closePhase: cur.closePhase,
                        activeMediaGeneration: cur.activeMediaGeneration,
                        pendingWork: cur.pendingWork
                    )
                }
            case "set_audio_ownership":
                let isOwner = (obj["is_owner"] as? Bool) ?? true
                let coordMuted = (obj["muted_by_coordinator"] as? Bool) ?? false
                cur = MediaStageSnapshot(
                    paneId: cur.paneId, openId: cur.openId, mediaGeneration: cur.mediaGeneration, currentTarget: cur.currentTarget,
                    playbackState: cur.playbackState, playbackIntent: cur.playbackIntent,
                    positionMs: cur.positionMs, targetPositionMs: cur.targetPositionMs,
                    restorePendingPositionMs: cur.restorePendingPositionMs,
                    positionIsExplicit: cur.positionIsExplicit,
                    explicitSeekEpoch: cur.explicitSeekEpoch,
                    firstFrameRendered: cur.firstFrameRendered,
                    durationMs: cur.durationMs,
                    volume: cur.volume, userMuted: cur.userMuted,
                    audioOwner: isOwner, effectiveMuted: cur.userMuted || !isOwner || coordMuted,
                    closePhase: cur.closePhase,
                    activeMediaGeneration: cur.activeMediaGeneration,
                    pendingWork: cur.pendingWork
                )
            case "observe_position":
                let obsGen = (obj["media_generation"] as? UInt64) ?? UInt64((obj["media_generation"] as? Int) ?? 0)
                if obsGen == cur.mediaGeneration {
                    let posMs = (obj["position_ms"] as? UInt64) ?? UInt64((obj["position_ms"] as? Int) ?? 0)
                    // Gate 1 (Sink 8): mirror Rust `MediaStageSession::pending_explicit_seek_target_ms`.
                    // Discard pre-seek observations until playback reaches the explicit target within 1500ms,
                    // then clear the one-shot gate so subsequent playback (2x/4x, chapter jumps) advances freely!
                    if let explicitTarget = s.pendingExplicitSeekTargetMs {
                        let diff = posMs >= explicitTarget ? (posMs - explicitTarget) : (explicitTarget - posMs)
                        if diff > 1_500 {
                            break
                        }
                        s.pendingExplicitSeekTargetMs = nil
                    }
                    let keepPending = cur.restorePendingPositionMs != nil && posMs == 0
                    let nextPos = keepPending ? (cur.restorePendingPositionMs ?? cur.positionMs) : posMs
                    cur = MediaStageSnapshot(
                        paneId: cur.paneId, openId: cur.openId, mediaGeneration: cur.mediaGeneration, currentTarget: cur.currentTarget,
                        playbackState: cur.playbackState, playbackIntent: cur.playbackIntent,
                        positionMs: nextPos,
                        targetPositionMs: nextPos,
                        restorePendingPositionMs: keepPending ? cur.restorePendingPositionMs : nil,
                        positionIsExplicit: cur.positionIsExplicit,
                        explicitSeekEpoch: cur.explicitSeekEpoch,
                        firstFrameRendered: cur.firstFrameRendered,
                        durationMs: cur.durationMs,
                        volume: cur.volume, userMuted: cur.userMuted,
                        audioOwner: cur.audioOwner, effectiveMuted: cur.effectiveMuted,
                        closePhase: cur.closePhase,
                        activeMediaGeneration: cur.activeMediaGeneration,
                        pendingWork: cur.pendingWork
                    )
                }
            case "set_user_muted":
                let muted = obj["muted"] as? Bool ?? false
                cur = MediaStageSnapshot(
                    paneId: cur.paneId, openId: cur.openId, mediaGeneration: cur.mediaGeneration, currentTarget: cur.currentTarget,
                    playbackState: cur.playbackState, playbackIntent: cur.playbackIntent,
                    positionMs: cur.positionMs, durationMs: cur.durationMs,
                    volume: cur.volume, userMuted: muted, audioOwner: cur.audioOwner,
                    closePhase: cur.closePhase, pendingWork: cur.pendingWork
                )
            case "toggle_play_pause":
                let nextPlaying = cur.playbackIntent != .playing
                cur = MediaStageSnapshot(
                    paneId: cur.paneId, openId: cur.openId, mediaGeneration: cur.mediaGeneration, currentTarget: cur.currentTarget,
                    playbackState: nextPlaying ? .playing : .paused,
                    playbackIntent: nextPlaying ? .playing : .paused,
                    positionMs: cur.positionMs, durationMs: cur.durationMs,
                    volume: cur.volume, userMuted: cur.userMuted, closePhase: cur.closePhase, pendingWork: cur.pendingWork
                )
            case "close":
                if case .idle = cur.closePhase {
                    let pending = s.deferReadDrain ? [] : [s.receipts.issue(MediaStageWork.stopAudio(paneId: paneId, mediaGeneration: nil), generation: 0)]
                    cur = MediaStageSnapshot(
                        paneId: cur.paneId, openId: cur.openId, mediaGeneration: cur.mediaGeneration, currentTarget: cur.currentTarget,
                        playbackState: .paused, playbackIntent: .paused,
                        positionMs: cur.positionMs, durationMs: cur.durationMs,
                        volume: cur.volume, userMuted: cur.userMuted,
                        closePhase: s.deferReadDrain ? .drainingReads : .stoppingAudio,
                        pendingWork: pending
                    )
                }
            default:
                break
            }
            s.revision += 1
            if cur.pendingWork != s.snapshot.pendingWork { s.receipts.pendingRevision += 1 }
            s.snapshot = cur
            return try makeSnapshot(s: s)
        }
        stateChannel.yield(env)
        return env
    }

    func consume(_ task: HostTask, reply obj: [String: Any], state s: inout State) throws -> Bool {
        guard let request = s.snapshot.pendingWork.first(where: { $0.identity == task }),
              let kind = obj["kind"] as? String else { return false }
        switch (request.work, kind) {
        case let (.retireNativeMedia(_, generation), "native_media_retired"):
            let replyGen: UInt64? = (obj["generation"] as? String).flatMap(U64StringCodec.parse)
                ?? (obj["generation"] as? UInt64)
                ?? (obj["generation"] as? Int).flatMap { $0 >= 0 ? UInt64($0) : nil }
            guard replyGen == generation else { return false }
        case (.stopAudio, "audio_stopped"), (.releaseSurfaces, "surfaces_released"):
            break
        case (.awaitBackendClose, "backend_closed"):
            guard obj["acknowledged"] is Bool else { return false }
        default:
            return false
        }
        s.completedReplies.append(kind)
        var cur = s.snapshot
        switch kind {
        case "native_media_retired":
            cur = MediaStageSnapshot(
                paneId: cur.paneId, openId: cur.openId, mediaGeneration: cur.mediaGeneration + 1, currentTarget: cur.currentTarget,
                playbackState: .paused, playbackIntent: .paused,
                closePhase: cur.closePhase, pendingWork: []
            )
        case "audio_stopped":
            let nextWork = s.receipts.issue(MediaStageWork.releaseSurfaces(paneId: paneId), generation: 0)
            cur = MediaStageSnapshot(
                paneId: cur.paneId, openId: cur.openId, mediaGeneration: cur.mediaGeneration, currentTarget: cur.currentTarget,
                playbackState: .paused, playbackIntent: .paused,
                closePhase: .releasingSurfaces, pendingWork: [nextWork]
            )
        case "surfaces_released":
            let nextWork = s.receipts.issue(MediaStageWork.awaitBackendClose(paneId: paneId), generation: 0)
            cur = MediaStageSnapshot(
                paneId: cur.paneId, openId: cur.openId, mediaGeneration: cur.mediaGeneration, currentTarget: cur.currentTarget,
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
                paneId: cur.paneId, openId: cur.openId, mediaGeneration: cur.mediaGeneration, currentTarget: cur.currentTarget,
                playbackState: .paused, playbackIntent: .paused,
                closePhase: .closed(report: report), pendingWork: []
            )
        default:
            break
        }
        if kind == "backend_closed", s.coalesceTerminalState, case let .closed(report) = cur.closePhase {
            // Workspace shutdown can finish the watch before Swift observes the closed snapshot.
            s.terminalReport = report
            s.snapshot = MediaStageSnapshot(
                paneId: cur.paneId, openId: cur.openId, mediaGeneration: cur.mediaGeneration, currentTarget: cur.currentTarget,
                playbackState: .paused, playbackIntent: .paused,
                closePhase: .awaitingRustClose, pendingWork: []
            )
            return true
        }
        s.snapshot = cur
        return true
    }

    func close() async throws -> UiCloseReport {
        // Subscribe BEFORE inspecting state so no transition after reading `original` can be missed.
        let states = stateChannel.stream()
        let original = withOwner { state in
            state.closeCalls += 1
            return state.snapshot.closePhase
        }
        defer {
            stateChannel.finish()
            factChannel.finish()
        }
        if case let .closed(report) = original { return closeReport(report) }
        if let report = withOwner({ $0.terminalReport }) { return closeReport(report) }
        // Rust initiates Close if necessary, then owns the deadline for all
        // native acknowledgements. Tests can inject an explicit deadline event.
        if case .idle = original {
            guard withOwner({ $0.nativeHostAttached }) else {
                return UiCloseReport(clean: false, errors: ["No native stage to acknowledge close"])
            }
            _ = try await dispatchJson(intentJson: UiJson.encode(MediaStageIntent.close))
        }
        // Re-check after dispatch in case close completed synchronously before stream iteration.
        let postDispatch = withOwner { ($0.snapshot.closePhase, $0.terminalReport) }
        if case let .closed(report) = postDispatch.0 { return closeReport(report) }
        if case .awaitingRustClose = postDispatch.0, let report = postDispatch.1 {
            return closeReport(report)
        }
        let hasInjectedTimeout = withOwner { $0.finishAfterAudio != nil }
        let watchdogSeconds = withOwner { $0.closeWatchdogSeconds }
        return try await withThrowingTaskGroup(of: UiCloseReport.self) { group in
            group.addTask {
                for try await frame in states {
                    let view = try UiJson.decode(MediaStageSnapshot.self, from: frame.json)
                    if case let .closed(report) = view.closePhase { return self.closeReport(report) }
                    if case .awaitingRustClose = view.closePhase, let report = self.withOwner({ $0.terminalReport }) {
                        self.stateChannel.finish()
                        return self.closeReport(report)
                    }
                    if case .releasingSurfaces = view.closePhase, let timeout = self.withOwner({ $0.finishAfterAudio }) {
                        if self.withOwner({ $0.endStateStreamAfterAudio }) { self.stateChannel.finish() }
                        await timeout()
                        return UiCloseReport(clean: false, errors: ["Deadline reached awaiting surface release"])
                    }
                }
                if let report = self.withOwner({ $0.terminalReport }) { return self.closeReport(report) }
                return UiCloseReport(clean: false, errors: ["Media stream ended"])
            }
            if !hasInjectedTimeout, let watchdogSeconds {
                group.addTask {
                    try await Task.sleep(for: .seconds(watchdogSeconds))
                    return UiCloseReport(clean: false, errors: ["Deadline reached awaiting host acknowledgements"])
                }
            }
            let result = try await group.next() ?? UiCloseReport(clean: false, errors: ["Media stream ended"])
            group.cancelAll()
            return result
        }
    }

    private func closeReport(_ report: MediaStageCloseReport) -> UiCloseReport {
        let errors = (report.readErrors + report.backendErrors + report.cleanupErrors).map(\.message)
        return UiCloseReport(clean: report.isClean, errors: errors)
    }
}

private protocol ContractThumbnailBackend: AnyObject, Sendable {
    var instanceId: String { get }
    func snapshotEnvelope() throws -> UiSnapshotEnvelope
    func observeStream() throws -> any UiObservedStreamDriver
    func dispatchThumbnailsJson(intentJson: String) async throws -> String
    func pendingWorkJson() throws -> String
    func completeThumbnailWorkJson(task: UiTaskRef, replyJson: String) async throws -> String
    func acknowledgeThumbnailWork(task: UiTaskRef) throws -> Bool
    func acknowledgeThumbnailBatch(tasks: [UiTaskRef]) throws -> UInt32
    func workDisposition(task: UiTaskRef) throws -> UiWorkDisposition
    func reconcileWork() async throws -> UiWorkState
    func close() async throws -> UiCloseReport
}

private final class ContractThumbnailsDriver: ContractThumbnailBackend, ReceiptContractDriver, @unchecked Sendable {
    struct State: ContractOwnerState {
        var receipts = ContractReceipts()
        var revision: UInt64 = 1
        var generation: UInt64 = 0
        var viewport = ""
        var decodedKeys: [ThumbnailKey] = []
        var visible: [ThumbnailKey] = []
        var prefetch: [ThumbnailKey] = []
        var paneViewports: [String: (visible: [ThumbnailRequest], prefetch: [ThumbnailRequest])] = [:]
        var ready: [OutputLease] = []
        var released: [String] = []
        var evictedKeys: [ThumbnailKey] = []
        var requireAllLeasesReleasedOnClose = false
        var closed = false
        var pendingWork: [PendingThumbnailWork] = []
        var outstanding: [HostTask] { pendingWork.map(\.identity) }
    }

    private let box = LockedBox(State())
    private let stateChannel = StreamChannel<UiSnapshotEnvelope>()
    private let factChannel = StreamChannel<UiFactEvent>()

    var instanceId: String { withOwner { $0.receipts.instanceId } }
    var decodedKeys: [ThumbnailKey] { box.withLock { $0.decodedKeys } }

    func withOwner<Result>(_ operation: (inout State) throws -> Result) rethrows -> Result {
        try box.withLock(operation)
    }

    func enqueueEvictCacheEntry(_ key: ThumbnailKey) throws {
        let env: UiSnapshotEnvelope = try box.withLock { s in
            s.pendingWork.append(s.receipts.issue(ThumbnailWork.evictCacheEntry(key: key), generation: s.generation))
            s.receipts.pendingRevision += 1
            s.revision += 1
            return try makeSnapshot(s: s)
        }
        stateChannel.yield(env)
    }

    func signalDeliveryGap() {
        factChannel.yield(UiFactEvent(cursor: 1, kind: "delivery_gap", json: "{}"))
    }

    func publish(_ envelope: UiSnapshotEnvelope) {
        stateChannel.yield(envelope)
    }

    func makeSnapshot(s: State) throws -> UiSnapshotEnvelope {
        let pendingJson = try UiJson.encode(s.pendingWork)
        let visibleCount = s.pendingWork.filter { if case .decodeThumbnail(_, _, .visible, _) = $0.work { return true }; return false }.count
        let prefetchCount = s.pendingWork.filter { if case .decodeThumbnail(_, _, .prefetch, _) = $0.work { return true }; return false }.count
        let bytes = s.ready.reduce(UInt64.zero) { $0 + $1.decodedBytes }
        let json = """
        {"viewport_id":\(try UiJson.encode(s.viewport)),"generation":"\(s.generation)",
         "budget":{"max_active_players":2,"max_concurrent_decodes":4,"max_visible_output_leases":32,"max_decoded_pixel_bytes":67108864,"max_cache_bytes":268435456,"cache_low_watermark_bytes":134217728},
         "active_players":0,"visible_keys":\(try UiJson.encode(s.visible)),"prefetch_keys":\(try UiJson.encode(s.prefetch)),
         "active_pane_ids":\(try UiJson.encode(s.paneViewports.keys.sorted())),
         "ready_leases":\(try UiJson.encode(s.ready)),"in_flight_visible":\(visibleCount),"in_flight_prefetch":\(prefetchCount),
         "decoded_pixel_bytes":\(bytes),"cache_bytes":0,"cancelled_obsolete_count":0,"late_discarded_count":0,
         "closed":\(s.closed),"pending_work":\(pendingJson)}
        """
        return contractEnvelope(instanceId: s.receipts.instanceId, revision: s.revision, generation: s.generation, json: json,
                                pendingRevision: s.receipts.pendingRevision)
    }

    func snapshot() throws -> UiSnapshotEnvelope {
        try box.withLock { try makeSnapshot(s: $0) }
    }

    func snapshotEnvelope() throws -> UiSnapshotEnvelope { try snapshot() }

    func states() -> UniFfiStream<UiSnapshotEnvelope> { stateChannel.stream() }
    func facts() -> UniFfiStream<UiFactEvent> { factChannel.stream() }

    func observeStream() throws -> any UiObservedStreamDriver {
        ContractObservedStream(initial: try snapshot(), updates: stateChannel.stream(), facts: factChannel.stream())
    }

    func dispatchThumbnailsJson(intentJson: String) async throws -> String {
        try contractDecisionJson(from: try await dispatchJson(intentJson: intentJson))
    }

    func completeThumbnailWorkJson(task: UiTaskRef, replyJson: String) async throws -> String {
        let res = try await completeWorkJson(task: task, replyJson: replyJson)
        let admission: String
        switch res.disposition {
        case .accepted, .duplicate: admission = "applied"
        case .busy: admission = "busy"
        case .invalidReply: admission = "invalid_reply"
        default: admission = "stale"
        }
        return try contractDecisionJson(from: res.state.snapshot, admission: admission)
    }

    func acknowledgeThumbnailWork(task: UiTaskRef) throws -> Bool {
        try acknowledgeWork(task: task)
    }

    func acknowledgeThumbnailBatch(tasks: [UiTaskRef]) throws -> UInt32 {
        var count: UInt32 = 0
        for t in tasks where try acknowledgeWork(task: t) { count &+= 1 }
        return count
    }

    func dispatchJson(intentJson: String) async throws -> UiSnapshotEnvelope {
        let obj = try JSONSerialization.jsonObject(with: Data(intentJson.utf8)) as? [String: Any] ?? [:]
        let kind = obj["kind"] as? String ?? ""
        let env: UiSnapshotEnvelope = try box.withLock { s in
            guard !s.closed,
                  kind == "set_viewport" || kind == "set_pane_viewport" || kind == "remove_pane_viewport" || kind == "close"
            else { return try makeSnapshot(s: s) }
            func requests(_ name: String) throws -> [ThumbnailRequest] {
                let data = try JSONSerialization.data(withJSONObject: obj[name] ?? [])
                return try JSONDecoder().decode([ThumbnailRequest].self, from: data)
            }
            let viewport: String
            let generation: UInt64
            let visible: [ThumbnailRequest]
            let prefetch: [ThumbnailRequest]
            func parseGen(_ raw: Any?) -> UInt64? {
                if let s = raw as? String { return U64StringCodec.parse(s) }
                if let u = raw as? UInt64 { return u }
                if let i = raw as? Int, i >= 0 { return UInt64(i) }
                return nil
            }
            if kind == "set_pane_viewport" {
                let paneId = obj["pane_id"] as? String ?? "pane"
                let reqVisible = try requests("visible")
                let reqPrefetch = reqVisible.isEmpty ? [] : try requests("prefetch")
                s.paneViewports[paneId] = (visible: reqVisible, prefetch: reqPrefetch)
                var mergedVisible: [ThumbnailRequest] = []
                var mergedPrefetch: [ThumbnailRequest] = []
                var seenV: Set<ThumbnailKey> = []
                var seenP: Set<ThumbnailKey> = []
                for pid in s.paneViewports.keys.sorted() {
                    guard let entry = s.paneViewports[pid] else { continue }
                    for r in entry.visible where seenV.insert(r.key).inserted { mergedVisible.append(r) }
                    for r in entry.prefetch where !seenV.contains(r.key) && seenP.insert(r.key).inserted { mergedPrefetch.append(r) }
                }
                viewport = s.viewport.isEmpty ? "coordinator" : s.viewport
                generation = max(s.generation + 1, parseGen(obj["generation"]) ?? (s.generation + 1))
                visible = mergedVisible
                prefetch = mergedPrefetch
            } else if kind == "remove_pane_viewport" {
                let paneId = obj["pane_id"] as? String ?? "pane"
                s.paneViewports.removeValue(forKey: paneId)
                var mergedVisible: [ThumbnailRequest] = []
                var mergedPrefetch: [ThumbnailRequest] = []
                var seenV: Set<ThumbnailKey> = []
                var seenP: Set<ThumbnailKey> = []
                for pid in s.paneViewports.keys.sorted() {
                    guard let entry = s.paneViewports[pid] else { continue }
                    for r in entry.visible where seenV.insert(r.key).inserted { mergedVisible.append(r) }
                    for r in entry.prefetch where !seenV.contains(r.key) && seenP.insert(r.key).inserted { mergedPrefetch.append(r) }
                }
                viewport = s.viewport.isEmpty ? "coordinator" : s.viewport
                generation = s.generation + 1
                visible = mergedVisible
                prefetch = mergedPrefetch
            } else {
                viewport = obj["viewport_id"] as? String ?? s.viewport
                generation = parseGen(obj["generation"]) ?? s.generation
                if viewport == s.viewport, generation < s.generation { return try makeSnapshot(s: s) }
                visible = try requests("visible")
                prefetch = visible.isEmpty ? [] : try requests("prefetch")
                if kind == "close" || visible.isEmpty { s.paneViewports.removeAll() }
            }
            let old = s.pendingWork
            s.closed = kind == "close"
            s.generation = generation
            s.viewport = viewport
            s.visible = visible.map(\.key)
            s.prefetch = prefetch.map(\.key)
            let wanted = Set(s.visible + s.prefetch)
            var next = old.filter {
                if case let .decodeThumbnail(_, _, _, request) = $0.work { return wanted.contains(request.key) }
                return true
            }
            for lease in s.ready where !wanted.contains(lease.key) {
                next.append(s.receipts.issue(ThumbnailWork.releaseLease(leaseId: lease.leaseId, key: lease.key)))
            }
            s.ready.removeAll { !wanted.contains($0.key) }
            var scheduled = Set(s.ready.map(\.key))
            for task in next {
                if case let .decodeThumbnail(_, _, _, request) = task.work { scheduled.insert(request.key) }
            }
            for request in visible + prefetch where scheduled.insert(request.key).inserted {
                next.append(s.receipts.issue(ThumbnailWork.decodeThumbnail(
                    viewportId: viewport, generation: generation,
                    priority: s.visible.contains(request.key) ? .visible : .prefetch, request: request
                ), generation: generation))
            }
            s.pendingWork = next
            if old != next { s.receipts.pendingRevision += 1 }
            s.revision += 1
            return try makeSnapshot(s: s)
        }
        stateChannel.yield(env)
        return env
    }

    func consume(_ task: HostTask, reply: [String: Any], state s: inout State) throws -> Bool {
        guard let index = s.pendingWork.firstIndex(where: { $0.identity == task }),
              let kind = reply["kind"] as? String else { return false }
        func suppliedKey() throws -> ThumbnailKey? {
            guard let key = reply["key"] else { return nil }
            return try JSONDecoder().decode(ThumbnailKey.self, from: JSONSerialization.data(withJSONObject: key))
        }
        switch s.pendingWork[index].work {
        case let .decodeThumbnail(_, generation, _, request):
            let replyGen: UInt64? = (reply["generation"] as? String).flatMap(U64StringCodec.parse)
                ?? (reply["generation"] as? UInt64)
                ?? (reply["generation"] as? Int).flatMap { $0 >= 0 ? UInt64($0) : nil }
            guard try suppliedKey() == request.key, replyGen == generation else { return false }
            if kind == "decoded" {
                guard let lease = reply["lease_id"] as? String, !lease.isEmpty,
                      let bytes = reply["decoded_bytes"] as? UInt64,
                      !s.ready.contains(where: { $0.leaseId == lease }) else { return false }
                s.decodedKeys.append(request.key)
                s.ready.append(OutputLease(leaseId: lease, key: request.key, decodedBytes: bytes, generation: generation))
            } else if kind != "decode_failed" || reply["error"] == nil { return false }
        case let .releaseLease(id, _):
            guard kind == "lease_released", reply["lease_id"] as? String == id else { return false }
            s.released.append(id)
        case let .evictCacheEntry(key):
            guard kind == "cache_evicted", try suppliedKey() == key else { return false }
            s.evictedKeys.append(key)
        }
        s.pendingWork.remove(at: index)
        return true
    }

    func close() async throws -> UiCloseReport {
        let errors: [String] = withOwner { s in
            s.closed = true
            guard s.requireAllLeasesReleasedOnClose else { return [] }
            var errs: [String] = []
            if !s.pendingWork.isEmpty {
                errs.append("Thumbnail pending work remained undrained on close: \(s.pendingWork.count)")
            }
            if !s.receipts.accepted.isEmpty {
                errs.append("Thumbnail work receipts remained unacknowledged on close: \(s.receipts.accepted.count)")
            }
            return errs
        }
        stateChannel.finish()
        factChannel.finish()
        return UiCloseReport(clean: errors.isEmpty, errors: errors)
    }
}

private final class ContractConnectionDriver: @unchecked Sendable {
    let instanceId = UUID().uuidString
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
            return try? contractEnvelope(instanceId: instanceId, revision: s.revision, generation: 1, json: UiJson.encode(snapshot))
        }
        if let env { stateChannel.yield(env) }
    }

    func emitFact(_ fact: UiFactEvent) {
        factChannel.yield(fact)
    }

    func snapshot() throws -> UiSnapshotEnvelope {
        try box.withLock { contractEnvelope(instanceId: instanceId, revision: $0.revision, generation: 1, json: try UiJson.encode($0.snapshot)) }
    }
    func states() -> UniFfiStream<UiSnapshotEnvelope> { stateChannel.stream() }
    func facts() -> UniFfiStream<UiFactEvent> { factChannel.stream() }

    func observe() throws -> any UiObservedStreamDriver {
        ContractObservedStream(initial: try snapshot(), updates: stateChannel.stream(), facts: factChannel.stream())
    }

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
            return contractEnvelope(instanceId: instanceId, revision: s.revision, generation: 1, json: try UiJson.encode(s.snapshot))
        }
        stateChannel.yield(env)
        return env
    }

    func recordLocalWriteJson(
        commitId: String,
        localVersionJson: String,
        remoteSyncConfigured: Bool?
    ) async throws -> UiSnapshotEnvelope {
        let env: UiSnapshotEnvelope = try box.withLock { s in
            let cur = s.snapshot
            let ver = (try? UiJson.decode(ItemVersion.self, from: localVersionJson)) ?? [ItemPeerVersion(peerId: "1", counter: 1)]
            var commits = cur.syncCommits
            let state: SyncCommitState = (remoteSyncConfigured ?? (cur.phase != .connected)) ? .pendingSync(localVersion: ver) : .localSaved(localVersion: ver)
            commits[commitId] = SyncCommitRecord(commitId: commitId, state: state, updatedAtMs: 1_000)
            s.snapshot = ConnectionSnapshot(
                nodeId: cur.nodeId, workspaceId: cur.workspaceId, routeGeneration: cur.routeGeneration,
                phase: cur.phase, capabilities: cur.capabilities,
                remoteConfirmedWatermark: cur.remoteConfirmedWatermark,
                syncCommits: commits, reconcilingCommands: cur.reconcilingCommands,
                lastError: cur.lastError, closed: false
            )
            s.revision += 1
            return contractEnvelope(instanceId: instanceId, revision: s.revision, generation: 1, json: try UiJson.encode(s.snapshot))
        }
        stateChannel.yield(env)
        return env
    }

    func pollRemoteWatermarks() async throws -> [String] {
        var promoted: [String] = []
        let env: UiSnapshotEnvelope = try box.withLock { s in
            let cur = s.snapshot
            guard cur.phase == .connected else {
                return contractEnvelope(instanceId: instanceId, revision: s.revision, generation: 1, json: try UiJson.encode(cur))
            }
            var commits = cur.syncCommits
            for (cid, rec) in commits {
                if case let .pendingSync(localVer) = rec.state {
                    commits[cid] = SyncCommitRecord(
                        commitId: cid,
                        state: .remoteConfirmed(localVersion: localVer, confirmedWatermark: "wm-confirmed-1"),
                        updatedAtMs: rec.updatedAtMs + 1
                    )
                    promoted.append(cid)
                }
            }
            s.snapshot = ConnectionSnapshot(
                nodeId: cur.nodeId, workspaceId: cur.workspaceId, routeGeneration: cur.routeGeneration,
                phase: cur.phase, capabilities: cur.capabilities,
                remoteConfirmedWatermark: "wm-confirmed-1",
                syncCommits: commits, reconcilingCommands: cur.reconcilingCommands,
                lastError: nil, closed: false
            )
            s.revision += 1
            return contractEnvelope(instanceId: instanceId, revision: s.revision, generation: 1, json: try UiJson.encode(s.snapshot))
        }
        if !promoted.isEmpty { stateChannel.yield(env) }
        return promoted
    }

    func close() async throws -> UiCloseReport { stateChannel.finish(); factChannel.finish(); return UiCloseReport(clean: true, errors: []) }
}

private final class SpyManagementDriver: UiManagementDriver, @unchecked Sendable {
    let label: String
    private let stateChannel = StreamChannel<UiRowFrame>()
    private let factChannel = StreamChannel<UiFactEvent>()
    private let closedBox = LockedBox(false)

    init(label: String) {
        self.label = label
    }

    var isClosed: Bool { closedBox.withLock { $0 } }

    func snapshot() throws -> UiSnapshotEnvelope {
        contractEnvelope(revision: 1, generation: 1, json: try UiJson.encode(ManagementSnapshot()))
    }
    func rowUpdates() -> UniFfiStream<UiRowFrame> { stateChannel.stream() }
    func facts() -> UniFfiStream<UiFactEvent> { factChannel.stream() }
    func dispatchJson(intentJson: String) async throws -> UiSnapshotEnvelope { try snapshot() }
    func dispatchSubscriptionJson(intentJson: String) async throws -> UiSnapshotEnvelope { try snapshot() }
    func refreshSubscriptionClock() async throws -> UiSnapshotEnvelope { try snapshot() }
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

/// Shared in-memory Save-As ledger mirroring Rust `SaveAsLedgerStore`'s exact wire format (`ExportedSaveAsLedgerWire`)
/// for F03 timeout/reopen/restart tests.
private final class ContractSaveAsLedgerStore: @unchecked Sendable {
    struct KeyWire: Codable {
        let workspace_id: String
        let source_item_id: String?
    }

    struct RecordWire: Codable {
        let key: KeyWire
        let command: PendingSaveAsCommand
        let seq: UInt64
    }

    struct ExportedLedgerWire: Codable {
        let version: UInt32
        let library_identity: String
        let workspace_id: String
        let entries: [RecordWire]
    }

    struct State {
        var libraryIdentity: String = "contract-test"
        var workspaceId: String = "default"
        var entriesBySource: [String: PendingSaveAsCommand] = [:]
        var createdByCommandId: [String: ViewRecord] = [:]
        var simulateTimeoutOnce: Bool = false
        var simulateSaveFailedOnceMessage: String?
        var simulateLateCommitOnTimeoutOnce: Bool = false
        var simulateForeignReceipt = false
        var requiredCheckpointPath: String?
        var rejectedCheckpoints = 0
        var useBuiltinKeyPrefix: Bool = false
        var reconcileCallCount: Int = 0
        var retryCallCount: Int = 0
        var saveAsCallCount: Int = 0
        var recordedCommandIds: [String] = []
    }

    let box: LockedBox<State>

    init(libraryIdentity: String = "contract-test", workspaceId: String = "default") {
        var initial = State()
        initial.libraryIdentity = libraryIdentity
        initial.workspaceId = workspaceId
        self.box = LockedBox(initial)
    }

    func exportJson() throws -> String {
        try box.withLock { s in
            let records = s.entriesBySource.enumerated().map { idx, pair in
                let rawKey = s.useBuiltinKeyPrefix && !pair.key.hasPrefix("builtin:") ? "builtin:\(pair.key)" : pair.key
                return RecordWire(
                    key: KeyWire(workspace_id: s.workspaceId, source_item_id: rawKey),
                    command: pair.value,
                    seq: UInt64(idx + 1)
                )
            }
            let wire = ExportedLedgerWire(
                version: 1,
                library_identity: s.libraryIdentity,
                workspace_id: s.workspaceId,
                entries: records
            )
            return try UiJson.encode(wire)
        }
    }

    func restoreJson(_ json: String) throws {
        let decoded = try UiJson.decode(ExportedLedgerWire.self, from: json)
        try box.withLock { s in
            if decoded.library_identity != s.libraryIdentity || decoded.workspace_id != s.workspaceId {
                throw UiError(code: .permissionDenied, message: "pending save-as ledger belongs to a different library or workspace")
            }
            for rec in decoded.entries {
                if let rawSource = rec.key.source_item_id ?? rec.command.sourceItemId {
                    let normalized = rawSource.hasPrefix("builtin:") ? String(rawSource.dropFirst("builtin:".count)) : rawSource
                    s.entriesBySource[normalized] = rec.command
                }
            }
        }
    }

    var createdViews: [ViewRecord] {
        box.withLock { Array($0.createdByCommandId.values) }
    }
}

private final class ContractSaveAsEditorDriver: UiViewEditorDriver, @unchecked Sendable {
    private let events = ContractEventCursor()
    private let sourceViewId: String
    private let ledger: ContractSaveAsLedgerStore
    private let factChannel = StreamChannel<UiFactEvent>()
    private let stateChannel = StreamChannel<UiSnapshotEnvelope>()
    private let localPending = LockedBox<PendingSaveAsCommand?>(nil)
    private let currentPhase = LockedBox<ViewEditorPhase>(.editing)
    private let receipt = LockedBox<SavedAsReceipt?>(nil)
    private let revision = LockedBox<UInt64>(2)

    init(sourceViewId: String, ledger: ContractSaveAsLedgerStore = ContractSaveAsLedgerStore()) {
        self.sourceViewId = sourceViewId
        self.ledger = ledger
        let existing = ledger.box.withLock { $0.entriesBySource[sourceViewId] }
        self.localPending.withLock { $0 = existing }
    }

    func snapshot() throws -> UiSnapshotEnvelope {
        let pending = localPending.withLock { $0 }
        let phase = currentPhase.withLock { $0 }
        let rev = revision.withLock { $0 }
        let snap = ViewEditorSnapshot(
            originalItemId: sourceViewId,
            phase: phase,
            draft: ViewSpec(name: pending?.newName ?? "Editor Draft", source: .works, presentation: ViewPresentation(layout: .list)),
            permissions: EditorPermissions(canWriteViews: true, canPublishMounts: false),
            pendingSaveAs: pending,
            savedAsReceipt: receipt.withLock { $0 }
        )
        return contractEnvelope(revision: rev, generation: 1, json: try UiJson.encode(snap), eventCursor: events.current)
    }
    func states() -> UniFfiStream<UiSnapshotEnvelope> { stateChannel.stream() }
    func facts() -> UniFfiStream<UiFactEvent> { factChannel.stream() }

    func pendingSaveAsJson() throws -> String? {
        let pending = localPending.withLock { $0 } ?? ledger.box.withLock { $0.entriesBySource[sourceViewId] }
        guard let pending else { return nil }
        return try UiJson.encode(pending)
    }

    private func executeSaveAs(_ command: PendingSaveAsCommand) throws -> UiSnapshotEnvelope {
        localPending.withLock { $0 = command }
        currentPhase.withLock { $0 = .saving }
        let (keepPending, failure, skipEvent, foreign) = ledger.box.withLock { state in
            state.recordedCommandIds.append(command.commandId)
            defer {
                state.simulateTimeoutOnce = false
                state.simulateSaveFailedOnceMessage = nil
                state.simulateLateCommitOnTimeoutOnce = false
            }
            return (state.simulateTimeoutOnce, state.simulateSaveFailedOnceMessage,
                    state.simulateLateCommitOnTimeoutOnce, state.simulateForeignReceipt)
        }
        if keepPending {
            let env = try snapshot()
            stateChannel.yield(env)
            return env
        }
        if foreign {
            let record = ledger.box.withLock { state in
                let record = state.createdByCommandId["another-command"] ?? ViewRecord(
                    itemId: "view-new-\(sourceViewId)-\(state.createdByCommandId.count + 1)", spec: command.spec, enabled: true
                )
                state.createdByCommandId["another-command"] = record
                return record
            }
            // Capture the envelope carrying our own `command.commandId` in `pendingSaveAs` BEFORE
            // clearing `localPending`, then emit the foreign receipt fact asynchronously so
            // `saveViewAsNew` rejects the mismatched receipt cleanly.
            let initialEnv = try snapshot()
            localPending.withLock { $0 = nil }
            _ = ledger.box.withLock { $0.entriesBySource.removeValue(forKey: sourceViewId) }
            let recordJson = try UiJson.encode(record)
            let factJson = #"{"kind":"saved_as_new_view","command_id":"another-command","item_id":"\#(record.itemId)","record":\#(recordJson),"open_unpinned_tab":true}"#
            let fact = events.next(kind: "saved_as_new_view", json: factJson)
            Task { [factChannel] in
                factChannel.yield(fact)
            }
            return initialEnv
        }
        localPending.withLock { $0 = nil }
        _ = ledger.box.withLock { $0.entriesBySource.removeValue(forKey: sourceViewId) }
        if let failure {
            currentPhase.withLock { $0 = .error(error: UiError(code: .permissionDenied, message: failure)) }
            let env = try snapshot()
            stateChannel.yield(env)
            return env
        }
        let id = command.commandId
        let record = ledger.box.withLock { state in
            let record = state.createdByCommandId[id] ?? ViewRecord(
                itemId: "view-new-\(sourceViewId)-\(state.createdByCommandId.count + 1)", spec: command.spec, enabled: true
            )
            state.createdByCommandId[id] = record
            return record
        }
        receipt.withLock { $0 = SavedAsReceipt(commandId: id, record: record) }
        currentPhase.withLock { $0 = .saved }
        let env = try snapshot()
        if !skipEvent {
            stateChannel.yield(env)
            let recordJson = try UiJson.encode(record)
            let factJson = #"{"kind":"saved_as_new_view","command_id":"\#(id)","item_id":"\#(record.itemId)","record":\#(recordJson),"open_unpinned_tab":true}"#
            factChannel.yield(events.next(kind: "saved_as_new_view", json: factJson))
        }
        return env
    }

    /// P1-01: Strictly receipt-only reconciliation — NEVER auto-creates a view!
    func reconcilePendingSaveAs() async throws -> UiSnapshotEnvelope {
        let lookup = ledger.box.withLock { state -> (PendingSaveAsCommand?, ViewRecord?) in
            state.reconcileCallCount += 1
            guard let command = state.entriesBySource[sourceViewId] else { return (nil, nil) }
            return (command, state.createdByCommandId[command.commandId])
        }
        guard let command = lookup.0 else { return try snapshot() }
        if let existingRecord = lookup.1 {
            // ConfirmedApplied: receipt exists on server — settle cleanly without creating a duplicate!
            localPending.withLock { $0 = nil }
            _ = ledger.box.withLock { $0.entriesBySource.removeValue(forKey: sourceViewId) }
            receipt.withLock { $0 = SavedAsReceipt(commandId: command.commandId, record: existingRecord) }
            currentPhase.withLock { $0 = .saved }
            revision.withLock { $0 += 1 }
            let env = try snapshot()
            stateChannel.yield(env)
            let recordJson = try UiJson.encode(existingRecord)
            let factJson = #"{"kind":"saved_as_new_view","command_id":"\#(command.commandId)","item_id":"\#(existingRecord.itemId)","record":\#(recordJson),"open_unpinned_tab":true}"#
            factChannel.yield(events.next(kind: "saved_as_new_view", json: factJson))
            return env
        }
        // ConfirmedNotApplied: preserve pending command awaiting explicit user retry (ZERO views created!).
        revision.withLock { $0 += 1 }
        let dispatchEnv = try snapshot()
        let updatedPending = PendingSaveAsCommand(
            commandId: command.commandId,
            sourceItemId: command.sourceItemId,
            newName: command.newName,
            spec: command.spec,
            awaitingReconcile: true,
            reason: "confirmed_not_applied_awaiting_retry"
        )
        localPending.withLock { $0 = updatedPending }
        ledger.box.withLock { $0.entriesBySource[sourceViewId] = updatedPending }
        currentPhase.withLock { $0 = .editing }
        revision.withLock { $0 += 1 }
        let settledEnv = try snapshot()
        Task { [stateChannel] in
            stateChannel.yield(settledEnv)
        }
        return dispatchEnv
    }

    /// P1-01: Explicit user-triggered retry reusing the preserved `command_id`.
    func retryPendingSaveAs() async throws -> UiSnapshotEnvelope {
        guard let command = ledger.box.withLock({ state -> PendingSaveAsCommand? in
            state.retryCallCount += 1
            return state.entriesBySource[sourceViewId]
        }) else { return try snapshot() }
        revision.withLock { $0 += 1 }
        return try executeSaveAs(command)
    }

    func dispatchJson(intentJson: String) async throws -> UiSnapshotEnvelope {
        let obj = try JSONSerialization.jsonObject(with: Data(intentJson.utf8)) as? [String: Any] ?? [:]
        let kind = obj["kind"] as? String ?? ""
        if kind == "reconcile_pending_save_as" { return try await reconcilePendingSaveAs() }
        if kind == "retry_pending_save_as" { return try await retryPendingSaveAs() }
        guard kind == "save_as" else { return try snapshot() }
        let name = (obj["new_name"] as? String) ?? "Copy"
        let command = ledger.box.withLock { state in
            state.saveAsCallCount += 1
            let pending = state.entriesBySource[sourceViewId] ?? PendingSaveAsCommand(
                commandId: "saveas-cmd-\(UUIDv7.generate())",
                sourceItemId: state.useBuiltinKeyPrefix ? nil : sourceViewId,
                newName: name,
                spec: ViewSpec(name: name, source: .works, presentation: ViewPresentation(layout: .list)),
                awaitingReconcile: true, reason: "in_flight_save_as"
            )
            state.entriesBySource[sourceViewId] = pending
            return pending
        }
        return try executeSaveAs(command)
    }

    func close() async throws -> UiCloseReport {
        if let pending = localPending.withLock({ $0 }) {
            ledger.box.withLock { s in
                s.entriesBySource[sourceViewId] = PendingSaveAsCommand(
                    commandId: pending.commandId,
                    sourceItemId: pending.sourceItemId,
                    newName: pending.newName,
                    spec: pending.spec,
                    awaitingReconcile: true,
                    reason: pending.reason ?? "retained_on_close"
                )
            }
        }
        stateChannel.finish()
        factChannel.finish()
        return UiCloseReport(clean: true, errors: [])
    }
}

private final class ContractCoordinatorDriver: ContractCoordinatorStub, @unchecked Sendable {
    private unowned let app: ContractAppDriver
    private let inspectorsByPane = LockedBox<[String: ContractInspectorDriver]>([:])

    init(app: ContractAppDriver) {
        self.app = app
        app.actionCenter.onRatingCommittedFact.withLock {
            $0 = { [weak self] committed in
                await self?.broadcastRatingCommitted(committed)
            }
        }
    }

    private func paneLookup(_ paneId: String) -> (tabId: String, pane: Pane)? {
        let ws = app.workspace.currentSnapshot
        for tab in ws.tabs.values {
            if let pane = tab.root.findPane(paneId) {
                return (tab.tabId, pane)
            }
        }
        return nil
    }

    private func ensureViewDriver(for paneId: String) -> ContractViewDriver {
        let found = paneLookup(paneId)
        let sessionId = found?.pane.viewState?.sessionId ?? "sess-\(paneId)"
        let viewId = found?.pane.viewState?.context.viewId ?? "recent_imports"
        let ctx = found?.pane.viewState?.context
        let driver: ContractViewDriver = app.viewDrivers.withLock { map in
            if let existing = map[sessionId] { return existing }
            if let ctx {
                app.openedContextPayloads.withLock {
                    $0[sessionId] = ViewOpenContextPayload(
                        layout: ctx.layout,
                        columnPath: ctx.columnPath,
                        queryOverrideJson: ctx.queryOverrideJson,
                        selection: ctx.selection,
                        anchor: ctx.anchor,
                        searchQuery: ctx.searchQuery
                    )
                }
            }
            let searchState: SearchUiState
            if let q = ctx?.searchQuery, !q.isEmpty {
                searchState = SearchUiState(isActive: true, inputExpanded: false, queryText: q, readiness: .ready, restoreContext: nil)
            } else {
                searchState = SearchUiState()
            }
            let created = ContractViewDriver(initial: ViewSnapshot(
                sessionId: sessionId,
                viewId: viewId,
                title: viewId,
                layout: ctx?.layout ?? .list,
                rows: [
                    ViewRow(rowId: "row-hit-1", workId: "work-1", title: "Cyberpunk Hit 1"),
                    ViewRow(rowId: "row-hit-2", workId: "work-2", title: "Cyberpunk Hit 2"),
                ],
                selection: ctx?.selection,
                anchor: ctx?.anchor,
                search: searchState
            ))
            map[sessionId] = created
            return created
        }
        driver.onMediaOpenReady.withLock { existing in
            if existing == nil {
                existing = { [weak self] target in
                    guard let self else { return }
                    let tabId = self.paneLookup(paneId)?.tabId ?? self.app.workspace.currentSnapshot.activeTabId
                    if let targetJson = try? UiJson.encode(target) {
                        _ = try? await self.openMediaFromViewJson(tabId: tabId, viewPaneId: paneId, targetJson: targetJson)
                    }
                }
            }
        }
        return driver
    }

    private func ensureInspectorDriver(for paneId: String) -> ContractInspectorDriver {
        inspectorsByPane.withLock { map in
            if let existing = map[paneId] { return existing }
            let created = ContractInspectorDriver()
            map[paneId] = created
            app.inspectorDrivers.withLock { $0.append(created) }
            app.inspectorDriversByPane.withLock { $0[paneId] = created }
            return created
        }
    }

    private func ensureMediaDriver(for paneId: String) -> ContractMediaStageDriver {
        let deferOpen = app.deferMediaOpenForNewStages.withLock { $0 }
        let workspace = app.workspace.currentSnapshot
        return app.mediaDrivers.withLock { map in
            if let existing = map[paneId] { return existing }
            let created = ContractMediaStageDriver(paneId: paneId, deferActiveMediaOpen: deferOpen)
            // The stage stream and workspace audio directives must start from the same pane state.
            if let media = workspace.tabs.values.lazy.compactMap({ $0.root.findPane(paneId)?.mediaState }).first {
                created.withOwner {
                    $0.snapshot = MediaStageSnapshot(
                        paneId: paneId, openId: $0.snapshot.openId, volume: media.volume, userMuted: media.userMuted,
                        audioOwner: workspace.activeAudioPaneId == paneId
                    )
                }
            }
            map[paneId] = created
            return created
        }
    }

    private func broadcastRatingCommitted(_ committed: WorkRatingCommittedFact) async {
        let inspectors = inspectorsByPane.withLock { Array($0.values) }
        if let inspJson = try? UiJson.encode(InspectorIntent.workRatingUpdated(
            workId: committed.workId,
            newRating100: committed.newRating100,
            newVersion: committed.confirmedVersion
        )) {
            for insp in inspectors {
                _ = try? await insp.dispatchJson(intentJson: inspJson)
            }
        }
    }

    func workspaceInstanceId() -> String { app.workspace.instanceId }
    func connectionInstanceId() -> String { app.connection.instanceId }
    func actionCenterInstanceId() -> String { app.actionCenter.instanceId }
    func thumbnailsInstanceId() -> String { app.activeThumbnails.instanceId }
    private func requireActivePane(_ paneId: String) throws {
        if app.pendingPane.withLock({ $0 == paneId }) || app.closedLibraryPendingPane.withLock({ $0 == paneId }) {
            throw UiFfiError.NotFound(message: "Pane is not active")
        }
    }
    func viewPaneInstanceId(paneId: String) throws -> String {
        try requireActivePane(paneId)
        return ensureViewDriver(for: paneId).instanceId
    }
    func mediaStageInstanceId(paneId: String) throws -> String {
        try requireActivePane(paneId)
        return ensureMediaDriver(for: paneId).instanceId
    }
    func inspectorPaneInstanceId(paneId: String) throws -> String { ensureInspectorDriver(for: paneId).instanceId }

    func workspaceSnapshotEnvelope() throws -> UiSnapshotEnvelope { try app.workspace.snapshot() }
    func connectionSnapshotEnvelope() throws -> UiSnapshotEnvelope { try app.connection.snapshot() }
    func actionCenterSnapshotEnvelope() throws -> UiSnapshotEnvelope { try app.actionCenter.snapshot() }
    func thumbnailsSnapshotEnvelope() throws -> UiSnapshotEnvelope { try app.activeThumbnails.snapshotEnvelope() }
    func viewSnapshotEnvelope(paneId: String) throws -> UiSnapshotEnvelope { try ensureViewDriver(for: paneId).snapshot() }
    func mediaStageSnapshotEnvelope(paneId: String) throws -> UiSnapshotEnvelope { try ensureMediaDriver(for: paneId).snapshot() }
    func inspectorSnapshotEnvelope(paneId: String) throws -> UiSnapshotEnvelope { try ensureInspectorDriver(for: paneId).snapshot() }

    func observeWorkspaceStream() throws -> any UiObservedStreamDriver { try app.workspace.observe() }
    func observeConnectionStream() throws -> any UiObservedStreamDriver { try app.connection.observe() }
    func observeActionCenterStream() throws -> any UiObservedStreamDriver { try app.actionCenter.observe() }
    func observeThumbnailsStream() throws -> any UiObservedStreamDriver { try app.activeThumbnails.observeStream() }
    func observeViewPaneStream(paneId: String) throws -> any UiObservedStreamDriver { try ensureViewDriver(for: paneId).observePane() }

    func observeViewRowsStream(paneId: String) throws -> any UiObservedRowStreamDriver {
        try requireActivePane(paneId)
        let sessionId = paneLookup(paneId)?.pane.viewState?.sessionId ?? "sess-\(paneId)"
        app.openViewCallCountBySession.withLock { $0[sessionId, default: 0] += 1 }
        if let err = app.nextOpenError.withLock({ val -> UiError? in
            defer { val = nil }
            return val
        }) {
            throw err
        }
        return try ensureViewDriver(for: paneId).observeRows()
    }

    func observeMediaStageStream(paneId: String) throws -> any UiObservedStreamDriver { try ensureMediaDriver(for: paneId).observe() }
    func observeInspectorStream(paneId: String) throws -> any UiObservedStreamDriver { try ensureInspectorDriver(for: paneId).observe() }

    func reconcilePanesJson() async throws -> String {
        let delay = app.openViewDelayMs.withLock { $0 }
        if delay > 0 {
            try await Task.sleep(for: .milliseconds(Int(delay)))
        }
        let ws = app.workspace.currentSnapshot
        // Rust resolves new view references before spawning any pane or publishing rows.
        if let pending = app.closedLibraryPendingPane.withLock({ $0 }),
           paneLookup(pending)?.pane.viewState != nil {
            let beforeFailure = app.beforeClosedResolution.withLock { hook in
                defer { hook = nil }
                return hook
            }
            await beforeFailure?()
            throw UiFfiError.Closed
        }
        app.pendingPane.withLock { $0 = nil }
        var spawnedViews: [String] = []
        var spawnedMedia: [String] = []
        for tab in ws.tabs.values {
            for pane in tab.root.collectPanes() {
                if let vs = pane.viewState {
                    let already = app.viewDrivers.withLock { $0[vs.sessionId] != nil }
                    _ = ensureViewDriver(for: pane.paneId)
                    _ = ensureInspectorDriver(for: pane.paneId)
                    if !already { spawnedViews.append(pane.paneId) }
                } else if pane.mediaState != nil {
                    let already = app.mediaDrivers.withLock { $0[pane.paneId] != nil }
                    _ = ensureMediaDriver(for: pane.paneId)
                    if !already { spawnedMedia.append(pane.paneId) }
                }
            }
        }
        return try contractReconcileSummaryJson(
            spawnedViewPanes: spawnedViews,
            spawnedMediaPanes: spawnedMedia
        )
    }

    func computeLayoutJson(width: Double, height: Double, chromeJson: String?) throws -> String {
        try app.workspace.computeLayoutJson(width: width, height: height, chromeJson: chromeJson)
    }

    func dispatchWorkspaceJson(intentJson: String) async throws -> String {
        let previous = app.workspace.currentSnapshot.activeAudioPaneId
        let envelope = try await app.workspace.dispatchJson(intentJson: intentJson)
        let owner = app.workspace.currentSnapshot.activeAudioPaneId
        if previous != owner {
            // Mirror the coordinator's AudioOwnerChanged route as well as the ordered host directives.
            let drivers = app.mediaDrivers.withLock { $0 }
            for (id, driver) in drivers {
                let intent = MediaStageIntent.setAudioOwnership(isOwner: id == owner, mutedByCoordinator: id != owner)
                _ = try await driver.dispatchJson(intentJson: UiJson.encode(intent))
            }
        }
        return try contractDecisionJson(from: envelope)
    }

    func dispatchConnectionJson(intentJson: String) async throws -> String {
        try contractDecisionJson(from: try await app.connection.dispatchJson(intentJson: intentJson))
    }

    func dispatchActionJson(intentJson: String) async throws -> String {
        try contractDecisionJson(from: try await app.actionCenter.dispatchJson(intentJson: intentJson))
    }

    func dispatchThumbnailsJson(intentJson: String) async throws -> String {
        try await app.activeThumbnails.dispatchThumbnailsJson(intentJson: intentJson)
    }

    func dispatchViewJson(paneId: String, intentJson: String) async throws -> String {
        try requireActivePane(paneId)
        let env = try await ensureViewDriver(for: paneId).dispatchJson(intentJson: intentJson)
        return try contractDecisionJson(from: env)
    }

    func dispatchViewRowActionInPane(
        paneId: String,
        target: UiRowActionTarget,
        actionKey: String,
        commandId: String,
        payloadJson: String?
    ) async throws -> String {
        let view = ensureViewDriver(for: paneId)
        let env = try await app.actionCenter.dispatchViewRowActionDriver(
            view: view,
            target: target,
            actionKey: actionKey,
            commandId: commandId,
            payloadJson: payloadJson
        )
        return try contractDecisionJson(from: env)
    }

    // Observe admission on the same executor as the keyboard handlers, before the async reducer.
    @MainActor
    func dispatchMediaStageJson(paneId: String, intentJson: String) async throws -> String {
        let driver = ensureMediaDriver(for: paneId)
        if let obj = try JSONSerialization.jsonObject(with: Data(intentJson.utf8)) as? [String: Any],
           let kind = obj["kind"] as? String, kind.hasPrefix("navigate_") {
            let gate = driver.withOwner { state in
                state.navigationEntries.append(kind)
                defer { state.firstNavigationGate = nil }
                return state.firstNavigationGate
            }
            if let gate {
                if driver.withOwner({ $0.holdNavigationReply }) {
                    let env = try await driver.dispatchJson(intentJson: intentJson)
                    for await _ in gate {}
                    return try contractDecisionJson(from: env)
                }
                for await _ in gate {}
            }
        }
        let env = try await driver.dispatchJson(intentJson: intentJson)
        return try contractDecisionJson(from: env)
    }

    func dispatchInspectorJson(paneId: String, intentJson: String) async throws -> String {
        let env = try await ensureInspectorDriver(for: paneId).dispatchJson(intentJson: intentJson)
        var rawFacts: [String] = []
        var admission = "applied"
        if let decJson = env.decisionJson,
           let dec = try? UiJson.decode(InspectorWriteDecision.self, from: decJson)
        {
            for fact in dec.facts {
                switch fact {
                case let .writePrepared(frozen):
                    if case let .object(dict) = frozen.params,
                       case let .string(expectedWorkId) = dict["keyboard_work_id"],
                       expectedWorkId != frozen.targetId
                    {
                        admission = "stale"
                        continue
                    }
                    if case let .object(dict) = frozen.params,
                       let rawKbBinding = dict["keyboard_binding_id"]
                    {
                        let expectedBinding: String?
                        switch rawKbBinding {
                        case let .string(b): expectedBinding = b
                        case .null: expectedBinding = nil
                        default: expectedBinding = nil
                        }
                        if expectedBinding != frozen.bindingId {
                            admission = "stale"
                            continue
                        }
                    }
                    let input: WorkRatingInput
                    if frozen.actionKey == "work.clearRating" || frozen.actionKey == "work.clear_rating" {
                        input = .clear
                    } else if case let .object(dict) = frozen.params, let rawStars = dict["stars"] {
                        switch rawStars {
                        case let .uint(stars): input = .stars(stars: UInt8(stars))
                        case let .int(stars) where stars > 0: input = .stars(stars: UInt8(stars))
                        default: input = .clear
                        }
                    } else {
                        input = .clear
                    }
                    let exclude: Bool = {
                        if case let .object(dict) = frozen.params,
                           case let .bool(flag) = dict["active_filter_may_exclude"] { return flag }
                        return false
                    }()
                    let rateIntent = ActionIntent.rateWork(
                        commandId: UUIDv7.generate(),
                        workId: frozen.targetId,
                        bindingId: frozen.bindingId,
                        expectedVersion: frozen.expectedVersion ?? [],
                        previousRating100: frozen.previousRating100,
                        input: input,
                        activeFilterMayExclude: exclude
                    )
                    _ = try await app.actionCenter.dispatchJson(intentJson: try UiJson.encode(rateIntent))
                case let .writeRejected(actionKey, reason):
                    let rej: [String: JSONValue] = [
                        "kind": .string("write_rejected"),
                        "action_key": .string(actionKey),
                        "reason": .string(reason),
                    ]
                    if let encoded = try? UiJson.encode(rej) { rawFacts.append(encoded) }
                case .closed, .unknown:
                    break
                }
            }
        }
        return try contractDecisionJson(from: env, admission: admission, factsJson: rawFacts)
    }

    func viewSetViewportAnchor(
        paneId: String,
        firstVisibleRowId: String?,
        visibleRowIds: [String],
        pixelOffset: Double?
    ) async throws -> String {
        let env = try await ensureViewDriver(for: paneId).setViewportAnchor(
            firstVisibleRowId: firstVisibleRowId,
            visibleRowIds: visibleRowIds,
            pixelOffset: pixelOffset
        )
        return try contractDecisionJson(from: env)
    }

    func viewViewportAnchorJson(paneId: String) throws -> String? {
        try ensureViewDriver(for: paneId).viewportAnchorJson()
    }

    func openMediaFromViewJson(tabId: String, viewPaneId: String, targetJson: String) async throws -> String? {
        let target = try UiJson.decode(MediaOpenTarget.self, from: targetJson)
        let wsIntent = WorkspaceIntent.doubleClickMedia(tabId: tabId, paneId: viewPaneId, media: target.asPaneBinding)
        // OpenCoordinatorMedia routes directly to the stage without a second Swift open directive.
        let wsEnv = try app.workspace.dispatchWorkspace(intentJson: UiJson.encode(wsIntent), coordinatorOpensMedia: true)
        let wsSnap = try UiJson.decode(WorkspaceSnapshot.self, from: wsEnv.json)
        let mediaPane = wsSnap.tabs[tabId]?.root.collectPanes().first(where: { $0.mediaState != nil })
            ?? wsSnap.activeTab?.root.collectPanes().first(where: { $0.mediaState != nil })
        guard let mediaPaneId = mediaPane?.paneId else { return nil }
        let stage = ensureMediaDriver(for: mediaPaneId)
        if let provider = app.sequenceProvider.withLock({ $0 }) {
            let inspSnap = try? UiJson.decode(
                InspectorSnapshot.self,
                from: try ensureInspectorDriver(for: viewPaneId).snapshot().json
            )
            let memberIdx: UInt32? = inspSnap?.detail?.members
                .firstIndex(where: { $0.fileId == target.fileId })
                .map(UInt32.init)
                ?? target.aliasOccurrence.flatMap { UInt32($0) }
            app.openMediaSequenceFromViewCount.withLock { $0 += 1 }
            app.lastSequenceOpenAnchor.withLock { $0 = (target.rowId, memberIdx, target.fileId) }
            let (seq, gIdx, mIdx) = provider(target.rowId, memberIdx, target.fileId)
            _ = try await stage.dispatchJson(intentJson: try UiJson.encode(
                MediaStageIntent.openSequence(sequence: seq, groupIndex: gIdx, memberIndex: mIdx)
            ))
        } else {
            _ = try await stage.dispatchJson(intentJson: try UiJson.encode(MediaStageIntent.openTarget(target: target)))
        }
        return mediaPaneId
    }

    func mediaStageArmRestorePosition(paneId: String, positionMs: UInt64) async throws -> String {
        let intentJson = #"{"kind":"arm_restore_position","position_ms":\#(positionMs)}"#
        let env = try await ensureMediaDriver(for: paneId).dispatchJson(intentJson: intentJson)
        return try contractDecisionJson(from: env)
    }

    func mediaStageRestorePositionSettled(paneId: String, mediaGeneration: UInt64, positionMs: UInt64) async throws -> String {
        let intentJson = #"{"kind":"restore_position_settled","media_generation":\#(mediaGeneration),"position_ms":\#(positionMs)}"#
        let env = try await ensureMediaDriver(for: paneId).dispatchJson(intentJson: intentJson)
        return try contractDecisionJson(from: env)
    }

    func connectionRecordLocalWriteJson(commitId: String, localVersionJson: String, remoteSyncConfigured: Bool?) async throws -> String {
        let env = try await app.connection.recordLocalWriteJson(
            commitId: commitId,
            localVersionJson: localVersionJson,
            remoteSyncConfigured: remoteSyncConfigured
        )
        return try contractDecisionJson(from: env)
    }

    func connectionPollRemoteWatermarks() async throws -> [String] {
        try await app.connection.pollRemoteWatermarks()
    }

    func workspacePendingWorkJson() throws -> String { try app.workspace.pendingWorkJson() }
    func completeWorkspaceWorkTwoPhaseJson(task: UiTaskRef, replyJson: String) async throws -> String {
        let res = try await app.workspace.completeWorkJson(task: task, replyJson: replyJson)
        let admission: String
        switch res.disposition {
        case .accepted, .duplicate: admission = "applied"
        case .busy: admission = "busy"
        case .invalidReply: admission = "invalid_reply"
        default: admission = "stale"
        }
        return try contractDecisionJson(from: res.state.snapshot, admission: admission)
    }
    func acknowledgeWorkspaceWork(task: UiTaskRef) throws -> Bool { try app.workspace.acknowledgeWork(task: task) }
    func workspaceWorkDisposition(task: UiTaskRef) throws -> UiWorkDisposition { try app.workspace.workDisposition(task: task) }
    func reconcileWorkspaceWork() async throws -> UiWorkState { try await app.workspace.reconcileWork() }

    func mediaStagePendingWorkJson(paneId: String) throws -> String { try ensureMediaDriver(for: paneId).pendingWorkJson() }
    func completeMediaStageWorkTwoPhaseJson(paneId: String, task: UiTaskRef, replyJson: String) async throws -> String {
        let res = try await ensureMediaDriver(for: paneId).completeWorkJson(task: task, replyJson: replyJson)
        let admission: String
        switch res.disposition {
        case .accepted, .duplicate: admission = "applied"
        case .busy: admission = "busy"
        case .invalidReply: admission = "invalid_reply"
        default: admission = "stale"
        }
        return try contractDecisionJson(from: res.state.snapshot, admission: admission)
    }
    func acknowledgeMediaStageWork(paneId: String, task: UiTaskRef) throws -> Bool { try ensureMediaDriver(for: paneId).acknowledgeWork(task: task) }
    func mediaStageWorkDisposition(paneId: String, task: UiTaskRef) throws -> UiWorkDisposition { try ensureMediaDriver(for: paneId).workDisposition(task: task) }
    func reconcileMediaStageWork(paneId: String) async throws -> UiWorkState { try await ensureMediaDriver(for: paneId).reconcileWork() }

    func thumbnailsPendingWorkJson() throws -> String { try app.activeThumbnails.pendingWorkJson() }
    func completeThumbnailWorkJson(task: UiTaskRef, replyJson: String) async throws -> String {
        try await app.activeThumbnails.completeThumbnailWorkJson(task: task, replyJson: replyJson)
    }
    func acknowledgeThumbnailWork(task: UiTaskRef) throws -> Bool {
        try app.activeThumbnails.acknowledgeThumbnailWork(task: task)
    }
    func acknowledgeThumbnailBatch(tasks: [UiTaskRef]) throws -> UInt32 {
        try app.activeThumbnails.acknowledgeThumbnailBatch(tasks: tasks)
    }
    func thumbnailsWorkDisposition(task: UiTaskRef) throws -> UiWorkDisposition {
        try app.activeThumbnails.workDisposition(task: task)
    }
    func reconcileThumbnailsWork() async throws -> UiWorkState {
        try await app.activeThumbnails.reconcileWork()
    }

    func resolveWorkRatingContextJson(workId: String) throws -> String? {
        let rating = app.actionCenter.currentRating(for: workId)
        let ver = app.actionCenter.currentVersion(for: workId)
        let ctx = WorkRatingContext(workId: workId, expectedVersion: ver, previousRating100: rating, bindingId: nil)
        return try UiJson.encode(ctx)
    }

    func revokeScopedSource(sourceLabel: String) throws -> UInt32 { 0 }

    func close() async throws -> UiCloseReport {
        var errors: [String] = []
        let stages = app.mediaDrivers.withLock { Array($0.values) }
        for stage in stages {
            let report = try await stage.close()
            if !report.clean { errors.append(contentsOf: report.errors) }
        }
        for view in app.viewDrivers.withLock({ Array($0.values) }) {
            let report = try await view.close()
            if !report.clean { errors.append(contentsOf: report.errors) }
        }
        for insp in inspectorsByPane.withLock({ Array($0.values) }) {
            let report = try await insp.close()
            if !report.clean { errors.append(contentsOf: report.errors) }
        }
        for report in [
            try await app.activeThumbnails.close(),
            try await app.actionCenter.close(),
            try await app.workspace.close(),
            try await app.connection.close(),
        ] where !report.clean {
            errors.append(contentsOf: report.errors)
        }
        return UiCloseReport(clean: errors.isEmpty, errors: errors)
    }
}

private final class ContractAppDriver: UiAppDriver, @unchecked Sendable {
    let workspace: ContractWorkspaceDriver
    let actionCenter = ContractActionCenterDriver()
    let connection: ContractConnectionDriver
    let thumbnails = ContractThumbnailsDriver()
    private let thumbnailOverride: (any ContractThumbnailBackend)?
    let saveAsLedger: ContractSaveAsLedgerStore
    let viewDrivers: LockedBox<[String: ContractViewDriver]>
    let inspectorDrivers = LockedBox<[ContractInspectorDriver]>([])
    let inspectorDriversByPane = LockedBox<[String: ContractInspectorDriver]>([:])
    let mediaDrivers = LockedBox<[String: ContractMediaStageDriver]>([:])
    let targetStatusBox: LockedBox<TargetStatusSnapshot>
    let openedContextPayloads = LockedBox<[String: ViewOpenContextPayload]>([:])
    let sequenceProvider = LockedBox<(@Sendable (String?, UInt32?, String?) -> (MediaSequence, Int, Int))?>(nil)
    let openMediaSequenceFromViewCount = LockedBox(0)
    let lastSequenceOpenAnchor = LockedBox<(rowId: String?, memberIndex: UInt32?, fileId: String?)?>(nil)
    let openViewCallCountBySession = LockedBox<[String: Int]>([:])
    let nextOpenError = LockedBox<UiError?>(nil)
    let openViewDelayMs = LockedBox<UInt64>(0)
    let pendingPane = LockedBox<String?>(nil)
    let closedLibraryPendingPane = LockedBox<String?>(nil)
    let beforeClosedResolution = LockedBox<(@MainActor @Sendable () async -> Void)?>(nil)
    let deferMediaOpenForNewStages = LockedBox(false)
    let attachedManagementDrivers = LockedBox<[SpyManagementDriver]>([])
    let pairedLibraryAttachments = LockedBox<[(nodeId: String, token: String, workspaceId: String)]>([])
    let remoteSyncAttachments = LockedBox<[String]>([])
    let nextManagementAttachError = LockedBox<Error?>(nil)
    let resolvedViewReferences = LockedBox<[String: ResolvedViewReference]>([:])
    let customViewsCatalogJson = LockedBox<String?>(nil)
    private let coordinatorBox = LockedBox<ContractCoordinatorDriver?>(nil)

    var activeThumbnails: any ContractThumbnailBackend { thumbnailOverride ?? thumbnails }

    init(
        workspace: ContractWorkspaceDriver,
        thumbnailOverride: (any ContractThumbnailBackend)? = nil,
        views: [String: ContractViewDriver] = [:],
        connection: ContractConnectionDriver = ContractConnectionDriver(),
        saveAsLedger: ContractSaveAsLedgerStore = ContractSaveAsLedgerStore(),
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
        self.thumbnailOverride = thumbnailOverride
        self.connection = connection
        self.saveAsLedger = saveAsLedger
        self.viewDrivers = LockedBox(views)
        self.targetStatusBox = LockedBox(targetStatus)
    }

    func openCoordinatorDriver(
        persistedWorkspaceJson: String?,
        workspaceStorePath: String?
    ) async throws -> any UiCoordinatorDriver {
        coordinatorBox.withLock { existing in
            if let existing { return existing }
            let created = ContractCoordinatorDriver(app: self)
            existing = created
            return created
        }
    }

    func openViewEditorDriver(existingViewId: String?, canPublishMounts: Bool) async throws -> any UiViewEditorDriver {
        if let existingViewId, existingViewId.hasPrefix("builtin:") {
            throw UiError(code: .invalidArgument, message: "ViewReference::parse rejects raw builtin: prefix (\(existingViewId))")
        }
        return ContractSaveAsEditorDriver(sourceViewId: existingViewId ?? "new", ledger: saveAsLedger)
    }

    func attachRemoteSyncLibrary(remoteNodeId: String, remoteLibrary: TroveLibrary) async throws -> String {
        remoteSyncAttachments.withLock { $0.append(remoteNodeId) }
        return try targetStatusBox.withLock { cur in
            cur = TargetStatusSnapshot(
                libraryNodeId: cur.libraryNodeId,
                workspaceId: cur.workspaceId,
                libraryIsRemote: cur.libraryIsRemote,
                remoteSyncConfigured: true,
                remoteSyncNodeId: remoteNodeId,
                managementNodeId: cur.managementNodeId,
                capabilities: Capabilities(
                    localLibrary: cur.capabilities.localLibrary,
                    localManagement: cur.capabilities.localManagement,
                    remoteMedia: true,
                    remoteManagement: cur.capabilities.remoteManagement,
                    searchReady: cur.capabilities.searchReady
                ),
                readOnlyCeiling: cur.readOnlyCeiling,
                canWriteViews: cur.canWriteViews
            )
            return try UiJson.encode(cur)
        }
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

    func resolveViewReferenceJson(viewRef: String) async throws -> String {
        if let resolved = resolvedViewReferences.withLock({ $0[viewRef] }) {
            return try UiJson.encode(resolved)
        }
        throw UiError(code: .notFound, message: "No resolved view reference for \(viewRef)")
    }

    func listViewsJson() async throws -> String {
        if let custom = customViewsCatalogJson.withLock({ $0 }) {
            return custom
        }
        return try UiJson.encode(ViewListEnvelope(builtin: [], persisted: saveAsLedger.createdViews))
    }
    func searchReadinessJson() async throws -> String { #"{"phase":"ready"}"# }
    func close() async throws -> UiCloseReport { UiCloseReport(clean: true, errors: []) }
}

/// Pause only the first staged result. All decisions and acknowledgements come from Rust `TroveUiCoordinatorHandle`.
private final class ThumbnailDeliveryGate: ContractThumbnailBackend, @unchecked Sendable {
    private struct Reply: Decodable {
        let kind: String
        let leaseId: String?

        enum CodingKeys: String, CodingKey {
            case kind
            case leaseId = "lease_id"
        }
    }

    private let owner: TroveUiCoordinatorHandle
    private let accepted = LockedBox<[HostTask: Reply]>([:])
    let first = LockedBox<(task: UiTaskRef, lease: String)?>(nil)
    let barrier = ContractReturnBarrier()
    let staged = XCTestExpectation(description: "First decode passed the host cancellation check")
    let adopted = XCTestExpectation(description: "Rust acknowledged the replacement decode")
    let released = XCTestExpectation(description: "Rust acknowledged lease release")
    let evicted = XCTestExpectation(description: "Rust acknowledged cache eviction")
    let releasedLease = LockedBox<String?>(nil)

    init(_ owner: TroveUiCoordinatorHandle) { self.owner = owner }

    var instanceId: String { owner.thumbnailsInstanceId() }

    private func identity(_ task: UiTaskRef) -> HostTask { task.hostTask }

    func completeThumbnailWorkJson(task: UiTaskRef, replyJson: String) async throws -> String {
        let reply = try UiJson.decode(Reply.self, from: replyJson)
        let pause = first.withLock { first in
            guard first == nil, reply.kind == "decoded", let lease = reply.leaseId else { return false }
            first = (task, lease)
            return true
        }
        if pause {
            staged.fulfill()
            await barrier.hold()
        }
        let decisionJson = try await owner.completeThumbnailWorkJson(task: task, replyJson: replyJson)
        let decision = try UiJson.decode(UiDispatchDecisionWire.self, from: decisionJson)
        if pause {
            XCTAssertNotEqual(decision.admission, "applied")
            XCTAssertEqual(try owner.thumbnailsWorkDisposition(task: task), .retired)
        } else {
            XCTAssertEqual(decision.admission, "applied")
            if reply.kind == "decoded" {
                adopted.fulfill()
            } else {
                accepted.withLock { $0[identity(task)] = reply }
            }
        }
        return decisionJson
    }

    func acknowledgeThumbnailWork(task: UiTaskRef) throws -> Bool {
        let acknowledged = try owner.acknowledgeThumbnailWork(task: task)
        XCTAssertTrue(acknowledged)
        let reply = accepted.withLock { $0.removeValue(forKey: identity(task)) }
        switch reply?.kind {
        case "lease_released":
            releasedLease.withLock { $0 = reply?.leaseId }
            released.fulfill()
        case "cache_evicted": evicted.fulfill()
        default: XCTFail("Unexpected acknowledgement for \(task)")
        }
        return acknowledged
    }

    func acknowledgeThumbnailBatch(tasks: [UiTaskRef]) throws -> UInt32 {
        var count: UInt32 = 0
        for task in tasks where try acknowledgeThumbnailWork(task: task) {
            count &+= 1
        }
        return count
    }

    func snapshotEnvelope() throws -> UiSnapshotEnvelope { try owner.thumbnailsSnapshotEnvelope() }
    func observeStream() throws -> any UiObservedStreamDriver { try owner.observeThumbnailsStream() }
    func dispatchThumbnailsJson(intentJson: String) async throws -> String {
        try await owner.dispatchThumbnailsJson(intentJson: intentJson)
    }
    func pendingWorkJson() throws -> String { try owner.thumbnailsPendingWorkJson() }
    func workDisposition(task: UiTaskRef) throws -> UiWorkDisposition { try owner.thumbnailsWorkDisposition(task: task) }
    func reconcileWork() async throws -> UiWorkState { try await owner.reconcileThumbnailsWork() }
    func close() async throws -> UiCloseReport { try await owner.close() }
}

/// Observe the lifetime of the actual pixel storage without retaining the CGImage in the test.
private final class ThumbnailPixels: Sendable {
    let released = XCTestExpectation(description: "Core Graphics released the thumbnail pixels")
    let identity = LockedBox<ObjectIdentifier?>(nil)

    func decode() throws -> (CGImage, UInt64) {
        let pixels = UnsafeMutableRawPointer.allocate(byteCount: 16, alignment: 4)
        pixels.initializeMemory(as: UInt8.self, repeating: 255, count: 16)
        let storage = Unmanaged.passRetained(self)
        guard let provider = CGDataProvider(dataInfo: storage.toOpaque(), data: pixels, size: 16, releaseData: {
            info, data, _ in
            UnsafeMutableRawPointer(mutating: data).deallocate()
            let pixels = Unmanaged<ThumbnailPixels>.fromOpaque(info!).takeRetainedValue()
            pixels.identity.withLock { $0 = nil }
            pixels.released.fulfill()
        }) else {
            storage.release()
            pixels.deallocate()
            throw UiError(code: .internal, message: "Cannot allocate pixel provider")
        }
        let image = try XCTUnwrap(CGImage(
            width: 2, height: 2, bitsPerComponent: 8, bitsPerPixel: 32, bytesPerRow: 8,
            space: CGColorSpaceCreateDeviceRGB(),
            bitmapInfo: CGBitmapInfo(rawValue: CGImageAlphaInfo.premultipliedLast.rawValue),
            provider: provider, decode: nil, shouldInterpolate: false, intent: .defaultIntent
        ))
        identity.withLock { $0 = ObjectIdentifier(image) }
        return (image, 16)
    }
}

private extension ImageIODecoder {
    func assertRangeReads(_ ranges: TroveImageRangeInput, encoded: Data) throws {
        XCTAssertFalse(Thread.isMainThread)
        let block = 256 * 1024
        XCTAssertTrue(ranges.requiresDirectProvider())
        let window = try ranges.read(offset: 0, length: .max)
        XCTAssertEqual(window, encoded.prefix(3 * block))
        XCTAssertEqual(try ranges.read(offset: UInt64(block - 7), length: .max),
                       encoded.subdata(in: (block - 7)..<block))
        XCTAssertEqual(try ranges.read(offset: UInt64(encoded.count - 7), length: 7), encoded.suffix(7))
        XCTAssertTrue(try ranges.read(offset: UInt64(encoded.count), length: .max).isEmpty)
        XCTAssertThrowsError(try ranges.read(offset: UInt64(encoded.count) + 1, length: 1))
    }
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
        window.layoutIfNeeded()
        CATransaction.flush()
        self.window = window
        return window
    }

    private func makeSplitWorkspace(
        ratio: Double = 0.35,
        mediaPaneCount: Int = 1,
        viewContext: ViewPaneContext = ViewPaneContext(viewId: "recent_imports", layout: .list)
    ) -> WorkspaceSnapshot {
        let viewPane = Pane(
            paneId: "pane-view-1",
            kind: .view(ViewPaneState(
                sessionId: "sess-view-1",
                context: viewContext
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

    func testHiddenTabDefersOpeningAndKeepsSplitControllersAcrossSelection() async throws {
        let app = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: makeSplitWorkspace()))
        let host = try await UiHostController.open(appDriver: app)
        self.host = host
        _ = await host.dispatchWorkspace(.addViewTab(
            tabId: "later", viewId: "other", title: "Other", layout: .list, select: false
        ))
        let tree = PaneTreeContainerViewController(host: host, layoutChrome: .zeroDividerNet)
        _ = try mountInWindow(tree, size: CGSize(width: 1100, height: 700))
        let first = try XCTUnwrap(tree.viewPaneController(for: "pane-view-1"))
        let media = try XCTUnwrap(tree.mediaStageController(for: "pane-media-1"))
        let later = try XCTUnwrap(tree.viewPaneController(for: "pane-later"))
        await first.firstPageTask?.value
        XCTAssertNotNil(first.currentSnapshot)
        XCTAssertFalse(later.isViewLoaded)

        _ = await host.dispatchWorkspace(.selectTab(tabId: "later"))
        await later.firstPageTask?.value
        XCTAssertEqual(later.currentSnapshot?.viewId, "other")
        XCTAssertTrue(media.isViewLoaded)
        _ = await host.dispatchWorkspace(.selectTab(tabId: "tab-main"))
        XCTAssertTrue(tree.viewPaneController(for: "pane-view-1") === first)
        XCTAssertTrue(tree.mediaStageController(for: "pane-media-1") === media)
        XCTAssertEqual(app.openViewCallCountBySession.withLock { $0["sess-view-1"] }, 1)
    }

    func testPublishedViewWaitsForRustPaneBeforeObservingRowsOrReportingWidth() async throws {
        let app = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: makeSplitWorkspace()))
        let host = try await UiHostController.open(appDriver: app, deferConnectionBootstrap: true)
        self.host = host
        app.openViewDelayMs.withLock { $0 = 35 }
        app.pendingPane.withLock { $0 = "pane-view-1" }
        let pane = ViewPaneViewController(
            host: host, tabId: "tab-main", paneId: "pane-view-1", sessionId: "sess-view-1", viewId: "recent_imports",
            initialContext: ViewPaneContext(viewId: "recent_imports", layout: .list)
        )
        pane.loadViewIfNeeded()
        pane.view.frame = CGRect(x: 0, y: 0, width: 900, height: 600)
        pane.view.layoutIfNeeded()
        await pane.firstPageTask?.value
        XCTAssertNil(app.pendingPane.withLock { $0 })
        XCTAssertEqual(pane.currentSnapshot?.sessionId, "sess-view-1")
        XCTAssertEqual(app.openViewCallCountBySession.withLock { $0["sess-view-1"] }, 1)
        XCTAssertNil(host.lastErrorMessage)
    }

    func testFailedOpenRetriesOriginalContextOnlyOnTap() async throws {
        let app = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: makeSplitWorkspace()))
        let host = try await UiHostController.open(appDriver: app, deferConnectionBootstrap: true)
        self.host = host
        app.nextOpenError.withLock { $0 = UiError(code: .unavailable, message: "private detail", retryable: true) }
        let pane = ViewPaneViewController(
            host: host, tabId: "tab-main", paneId: "pane-view-1", sessionId: "sess-view-1", viewId: "recent_imports",
            initialContext: ViewPaneContext(viewId: "recent_imports", layout: .list, selection: "row-hit-2", searchQuery: "Hit")
        )
        pane.loadViewIfNeeded()
        XCTAssertEqual(pane.visiblePhaseBannerText, "Loading items…")
        await pane.firstPageTask?.value
        XCTAssertNil(pane.currentSnapshot)
        XCTAssertEqual(pane.visiblePhaseBannerText, "Couldn’t open this view.")
        let retry = try XCTUnwrap(findView(withAccessibilityId: "trove.view.phase-retry", in: pane.view) as? UIButton)
        XCTAssertFalse(retry.isHidden)
        retry.sendActions(for: .touchUpInside)
        XCTAssertFalse(retry.isEnabled)
        retry.sendActions(for: .touchUpInside)
        await pane.firstPageTask?.value
        XCTAssertEqual(pane.currentSnapshot?.selection, "row-hit-2")
        XCTAssertEqual(pane.currentSnapshot?.search.queryText, "Hit")
        XCTAssertEqual(app.openViewCallCountBySession.withLock { $0["sess-view-1"] }, 2)
        XCTAssertNil(pane.visiblePhaseBannerText)
    }

    func testRetryableFirstPageRefreshesExistingSessionOnce() async throws {
        try await checkFirstPageRetry(
            phase: .error(UiError(code: .deadlineExceeded, message: "private detail", retryable: true)),
            banner: "Loading items timed out."
        )
    }

    func testStaleFirstPageRetriesWithoutReopeningThePane() async throws {
        try await checkFirstPageRetry(phase: .stale, banner: "The library changed while loading this view.")
    }

    func testDisconnectedFirstPageRefreshesExistingSessionOnce() async throws {
        // Unavailable becomes Disconnected without an embedded UiError for ordinary views.
        try await checkFirstPageRetry(phase: .disconnected, banner: "Disconnected.")
    }

    private func checkFirstPageRetry(phase: ViewPhase, banner: String) async throws {
        let driver = ContractViewDriver(initial: ViewSnapshot(
            sessionId: "sess-view-1", viewId: "recent_imports", title: "Recent", phase: phase
        ))
        let app = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: makeSplitWorkspace()), views: ["sess-view-1": driver])
        let host = try await UiHostController.open(appDriver: app)
        self.host = host
        let pane = ViewPaneViewController(
            host: host, tabId: "tab-main", paneId: "pane-view-1", sessionId: "sess-view-1", viewId: "recent_imports"
        )
        pane.loadViewIfNeeded()
        await pane.firstPageTask?.value
        XCTAssertEqual(pane.visiblePhaseBannerText, banner)
        XCTAssertFalse(driver.receivedIntents.contains("apply_refresh"))
        driver.stageSnapshot(ViewSnapshot(
            sessionId: "sess-view-1", viewId: "recent_imports", title: "Recent", generation: 2,
            rows: [ViewRow(rowId: "new", workId: "work", title: "Imported")]
        ))
        let retry = try XCTUnwrap(findView(withAccessibilityId: "trove.view.phase-retry", in: pane.view) as? UIButton)
        XCTAssertFalse(retry.isHidden)
        retry.sendActions(for: .touchUpInside)
        retry.sendActions(for: .touchUpInside)
        await pane.firstPageTask?.value
        XCTAssertEqual(pane.currentSnapshot?.rows.first?.rowId, "new")
        XCTAssertTrue(retry.isHidden)
        XCTAssertNil(pane.visiblePhaseBannerText)
        XCTAssertEqual(driver.receivedIntents.filter { $0 == "apply_refresh" }.count, 1)
        XCTAssertEqual(app.openViewCallCountBySession.withLock { $0["sess-view-1"] }, 1)
    }

    func testDisconnectedRetryPreservesCachedRowsAndHonorsRevocation() async throws {
        let cached = ViewRow(rowId: "cached", workId: "one", title: "Cached")
        let driver = ContractViewDriver(initial: ViewSnapshot(
            sessionId: "sess-view-1", viewId: "recent_imports", title: "Recent", phase: .disconnected, rows: [cached]
        ))
        let app = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: makeSplitWorkspace()), views: ["sess-view-1": driver])
        let host = try await UiHostController.open(appDriver: app)
        self.host = host
        let pane = ViewPaneViewController(
            host: host, tabId: "tab-main", paneId: "pane-view-1", sessionId: "sess-view-1", viewId: "recent_imports"
        )
        pane.loadViewIfNeeded()
        await pane.firstPageTask?.value
        let retry = try XCTUnwrap(findView(withAccessibilityId: "trove.view.phase-retry", in: pane.view) as? UIButton)
        XCTAssertTrue(retry.isHidden)
        XCTAssertEqual(pane.currentSnapshot?.rows, [cached])
        await host.handleAuthorizationRevoked(reason: "Revoked")
        retry.sendActions(for: .touchUpInside)
        XCTAssertEqual(pane.currentSnapshot?.phase, .permissionDenied)
        XCTAssertTrue(pane.currentSnapshot?.rows.isEmpty == true)
        XCTAssertTrue(retry.isHidden)
        XCTAssertNil(pane.firstPageTask)
        XCTAssertFalse(driver.receivedIntents.contains("apply_refresh"))
    }

    func testFailedFirstPageRestoresSavedSearchOnlyOnRetryWithoutClearingWorkspace() async throws {
        let saved = ViewPaneContext(
            viewId: "recent_imports", layout: .list, selection: "hit-2",
            anchor: ViewAnchor(rowId: "hit-1", lastKnownKeys: nil), searchQuery: "Hit"
        )
        let workspace = ContractWorkspaceDriver(initial: makeSplitWorkspace(viewContext: saved))
        let hits = [
            ViewRow(rowId: "hit-1", workId: "one", title: "Hit one"),
            ViewRow(rowId: "hit-2", workId: "two", title: "Hit two"),
        ]
        // ViewOpenContextInput does not read search_query. Only the search intent can return these hits.
        let driver = ContractViewDriver(initial: ViewSnapshot(
            sessionId: "sess-view-1", viewId: saved.viewId, title: "Recent",
            phase: .error(UiError(code: .deadlineExceeded, message: "timeout", retryable: true))
        ), searchPagedDataset: hits)
        let app = ContractAppDriver(workspace: workspace, views: ["sess-view-1": driver])
        let host = try await UiHostController.open(appDriver: app)
        self.host = host
        let pane = ViewPaneViewController(
            host: host, tabId: "tab-main", paneId: "pane-view-1", sessionId: "sess-view-1",
            viewId: saved.viewId, initialContext: saved
        )
        pane.loadViewIfNeeded()
        await pane.firstPageTask?.value
        XCTAssertTrue(workspace.contextUpdates.isEmpty)
        let synced = XCTestExpectation(description: "Restored search context reached the workspace")
        let token = host.observeWorkspace { snapshot in
            if !workspace.contextUpdates.isEmpty,
               snapshot.activeTab?.root.findPane("pane-view-1")?.viewState?.context == saved {
                synced.fulfill()
            }
        }
        defer { host.removeWorkspaceObserver(token) }
        XCTAssertFalse(driver.receivedIntents.contains("enter_search"))
        XCTAssertEqual(pane.currentSnapshot?.search.isActive, false)
        let retry = try XCTUnwrap(findView(withAccessibilityId: "trove.view.phase-retry", in: pane.view) as? UIButton)
        XCTAssertFalse(retry.isHidden)
        retry.sendActions(for: .touchUpInside)
        retry.sendActions(for: .touchUpInside)
        await pane.firstPageTask?.value

        let restored = try XCTUnwrap(pane.currentSnapshot)
        XCTAssertEqual(restored.phase, .ready)
        XCTAssertEqual(restored.rows, hits)
        XCTAssertEqual(restored.selection, saved.selection)
        XCTAssertEqual(restored.anchor, saved.anchor)
        XCTAssertEqual(restored.search.queryText, saved.searchQuery)
        XCTAssertTrue(restored.search.isActive)
        XCTAssertFalse(restored.search.inputExpanded)
        XCTAssertTrue(retry.isHidden)
        XCTAssertEqual(driver.receivedIntents.filter {
            ["apply_refresh", "update_search_text", "submit_search", "request_page"].contains($0)
        }, ["update_search_text"])
        XCTAssertEqual(app.openViewCallCountBySession.withLock { $0["sess-view-1"] }, 1)
        let result = await XCTWaiter.fulfillment(of: [synced], timeout: 5)
        XCTAssertEqual(result, .completed)
        XCTAssertEqual(workspace.contextUpdates, [saved])
    }

    func testDelayedInspectorDecisionUsesTheOriginalUnratedWorkAndIgnoresBroadcasts() async throws {
        let app = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: makeSplitWorkspace()))
        let host = try await UiHostController.open(appDriver: app)
        self.host = host
        let pane = "inspector-race"
        try host.ensureInspectorSession(paneId: pane)
        let driver = try XCTUnwrap(app.inspectorDriversByPane.withLock { $0[pane] })
        let action = app.actionCenter
        let barrier = ContractReturnBarrier()
        defer { Task { await barrier.release() } }
        let prepared = LockedBox(false)
        driver.beforeWriteDecision.withLock {
            $0 = {
                prepared.withLock { $0 = true }
                await barrier.hold()
            }
        }
        func select(_ id: String, rating: Int64?, generation: UInt64) throws {
            action.setWorkState(workId: id, rating100: rating, versionCounter: 10)
            try driver.setSnapshot(InspectorSnapshot(
                generation: generation, phase: .ready,
                detail: InspectorDetail(title: id, rating100: rating,
                    disambiguation: .singleWork(workId: id, workTitle: id, rating100: rating),
                    expectedVersion: action.currentVersion(for: id)),
                canRate: true, resolvedWorkId: id
            ))
        }
        try select("A", rating: nil, generation: 1)
        try await eventually { host.inspectorSnapshot(for: pane)?.resolvedWorkId == "A" }
        let write = Task { @MainActor in await host.requestInspectorRating(paneId: pane, stars: 5) }
        try await eventually { prepared.withLock { $0 } }
        try select("B", rating: 80, generation: 2)
        try await eventually { host.inspectorSnapshot(for: pane)?.detail?.rating100 == 80 }
        XCTAssertEqual(action.dispatchedRateCount, 0, "A broadcast cannot authorize the mutation")
        await barrier.release()
        await write.value
        XCTAssertEqual(action.dispatchedRateCount, 1)
        let intent = try XCTUnwrap(action.lastRatingIntent)
        guard case let .object(fields) = try UiJson.decode(JSONValue.self, from: intent) else {
            return XCTFail("Missing rate_work input")
        }
        XCTAssertEqual(fields["previous_rating100"], .null)
        XCTAssertEqual(fields["work_id"], .string("A"))
        XCTAssertEqual(fields["expected_version"], .array([.object([
            "peer_id": .string("18446744073709551615"), "counter": .int(10),
        ])]))
        let undo = try XCTUnwrap(host.actionCenterSnapshot?.latestUndo)
        XCTAssertEqual(undo.workId, "A")
        XCTAssertNil(undo.restoreRating100)
        _ = await host.dispatchAction(.dispatchUndo(newCommandId: UUIDv7.generate(), undoToken: undo))
        XCTAssertNil(action.currentRating(for: "A"))
        XCTAssertEqual(action.currentRating(for: "B"), 80)
    }

    func testInspectorDecisionRequiresExplicitRatingAndPreservesUnsignedPeerIdentity() throws {
        let json = #"{"admission":"applied","facts":[{"kind":"write_prepared","frozen":{"previous_rating100":null,"target_id":"A","expected_version":[{"peer_id":"18446744073709551615","counter":23}],"action_key":"work.rate","params":{"stars":5}}}]}"#
        let decision = try UiJson.decode(InspectorWriteDecision.self, from: json)
        guard case let .writePrepared(frozen) = decision.facts[0] else { return XCTFail("Expected write") }
        XCTAssertNil(frozen.previousRating100)
        XCTAssertEqual(frozen.expectedVersion, [ItemPeerVersion(peerId: "18446744073709551615", counter: 23)])
        for invalid in ["1", "18446744073709551615", "null", "\"\"", #""01""#, #""+1""#, #""-1""#, #""18446744073709551616""#] {
            let malformed = json.replacingOccurrences(of: #""18446744073709551615""#, with: invalid)
            XCTAssertThrowsError(try UiJson.decode(InspectorWriteDecision.self, from: malformed), invalid)
        }
        let missing = json.replacingOccurrences(of: #""previous_rating100":null,"#, with: "")
        XCTAssertThrowsError(try UiJson.decode(InspectorWriteDecision.self, from: missing))
    }

    func testWorkspacePendingDirectivesSurviveLostDeliveryAndRetainAudioOrder() async throws {
        let owner = ContractWorkspaceDriver(initial: makeSplitWorkspace(mediaPaneCount: 2))
        let intent = WorkspaceIntent.activateAudioPane(tabId: "tab-main", paneId: "pane-media-2")
        let envelope = try await owner.dispatchJson(intentJson: UiJson.encode(intent))
        let first = try UiJson.decode(WorkspaceDirectives.self, from: envelope.json).pendingWork
        XCTAssertEqual(first.map(\.work), [
            .muteAudioPane(paneId: "pane-media-1"),
            .applyAudioState(paneId: "pane-media-2", volume: 0.75, effectiveMuted: false),
        ])
        XCTAssertEqual(try UiJson.decode([PendingWorkspaceWork].self, from: owner.pendingWorkJson()), first)
        let mute = try XCTUnwrap(first.first)
        let apply = try XCTUnwrap(first.last)
        let wrong = try await owner.completeWorkJson(
            task: mute.identity.native, replyJson: UiJson.encode(WorkspaceCompletion(apply.work, error: nil))
        )
        XCTAssertEqual(wrong.disposition, .invalidReply)
        XCTAssertEqual(wrong.state.snapshot.pendingRevision, envelope.pendingRevision)
        XCTAssertEqual(try owner.workDisposition(task: mute.identity.native), .outstanding)

        owner.withOwner { $0.receipts.loseNextResponse = true }
        let result = try await owner.submit(mute.identity, json: UiJson.encode(WorkspaceCompletion(mute.work, error: nil)))
        XCTAssertEqual(result.disposition, .accepted)
        XCTAssertEqual(result.state.unacknowledged.map(\.taskId), [mute.taskId])
        XCTAssertEqual(result.state.snapshot.viewRevision, envelope.viewRevision)
        XCTAssertGreaterThan(result.state.snapshot.pendingRevision, envelope.pendingRevision)
        XCTAssertEqual(try UiJson.decode(WorkspaceDirectives.self, from: result.state.snapshot.json).pendingWork, [apply])
        XCTAssertTrue(try owner.acknowledgeWork(task: mute.identity.native))
        XCTAssertFalse(try owner.acknowledgeWork(task: mute.identity.native))
        let complete = try await owner.submit(apply.identity, json: UiJson.encode(WorkspaceCompletion(apply.work, error: nil)))
        XCTAssertTrue(try UiJson.decode(WorkspaceDirectives.self, from: complete.state.snapshot.json).pendingWork.isEmpty)
        XCTAssertTrue(try owner.acknowledgeWork(task: apply.identity.native))
        let settled = try await owner.reconcileWork()
        XCTAssertTrue(settled.unacknowledged.isEmpty)
        XCTAssertEqual(owner.withOwner { $0.completed }, ["mute_audio_pane", "apply_audio_state"])
        XCTAssertEqual(owner.withOwner { $0.receipts.lostResponses }, 1)
    }

    func testRealRustStageRejectsEveryCrossPhaseReceiptBeforeAcceptingTheRightOne() async throws {
        let root = FileManager.default.temporaryDirectory.appendingPathComponent("trove-phase-\(UUID().uuidString)")
        tempURLs.append(root)
        let library = try await TroveLibrary.initializeLocal(root: root.path, workspaceId: "default")
        let app = try TroveUiApp.fromLibrary(library: library, nodeId: "test-stage", commandStorePath: nil)
        let paneId = "test-pane"
        let persistedWs = WorkspaceSnapshot(
            workspaceId: "default", activeTabId: "tab-phase", activeFixedEntry: nil,
            focusedPaneId: paneId, activeAudioPaneId: nil,
            iconOnlyTabs: [], normalTabs: ["tab-phase"], unpinnedTabs: [], fixedBottom: [],
            tabs: ["tab-phase": WorkspaceTab(
                tabId: "tab-phase", title: "Phase", pinState: .normal,
                kind: .independent(viewId: "recent_imports"),
                root: .leaf(Pane(paneId: paneId, kind: .media(MediaPaneState(
                    binding: nil, positionMs: 0, isPlaying: false, wasPlayingBeforeLeave: false,
                    playerPinned: false, volume: 1.0, userMuted: false
                ))))
            )],
            closed: false
        )
        let wsStore = root.appendingPathComponent("workspace-phase.sqlite").path
        let coordinator = try await app.openCoordinator(
            persistedWorkspaceJson: try UiJson.encode(persistedWs),
            workspaceStorePath: wsStore
        )
        _ = try await coordinator.reconcilePanesJson()
        _ = try await coordinator.dispatchMediaStageJson(paneId: paneId, intentJson: try UiJson.encode(MediaStageIntent.close))
        let phases: [MediaStageClosePhase] = [.stoppingAudio, .releasingSurfaces, .awaitingBackendAck]
        let replies: [MediaStageReply] = [.audioStopped(), .surfacesReleased(), .backendClosed()]
        var priorRevision: UInt64 = 0
        var previous: HostTask?
        for (index, phase) in phases.enumerated() {
            try await eventually {
                guard let envelope = try? coordinator.mediaStageSnapshotEnvelope(paneId: paneId),
                      let snapshot = try? UiJson.decode(MediaStageSnapshot.self, from: envelope.json) else { return false }
                return snapshot.closePhase == phase && snapshot.pendingWork.count == 1
            }
            let envelope = try coordinator.mediaStageSnapshotEnvelope(paneId: paneId)
            let snapshot = try UiJson.decode(MediaStageSnapshot.self, from: envelope.json)
            XCTAssertGreaterThan(envelope.pendingRevision, priorRevision)
            priorRevision = envelope.pendingRevision
            XCTAssertEqual(
                try UiJson.decode([PendingMediaStageWork].self, from: coordinator.mediaStagePendingWorkJson(paneId: paneId)),
                snapshot.pendingWork
            )
            let task = try XCTUnwrap(snapshot.pendingWork.first).identity
            XCTAssertNotEqual(previous, task)
            previous = task
            let correct = try UiJson.encode(replies[index])
            let old = UiTaskRef(instanceId: task.instanceId, sessionId: task.sessionId, generation: task.generation + 1, taskId: task.taskId)
            let staleDecision = try UiJson.decode(
                UiDispatchDecisionWire.self,
                from: try await coordinator.completeMediaStageWorkTwoPhaseJson(paneId: paneId, task: old, replyJson: correct)
            )
            XCTAssertNotEqual(staleDecision.admission, "applied")
            XCTAssertEqual(try coordinator.mediaStageWorkDisposition(paneId: paneId, task: old), .wrongSource)
            for (other, reply) in replies.enumerated() where other != index {
                let invalidDecision = try UiJson.decode(
                    UiDispatchDecisionWire.self,
                    from: try await coordinator.completeMediaStageWorkTwoPhaseJson(
                        paneId: paneId, task: task.native, replyJson: try UiJson.encode(reply)
                    )
                )
                XCTAssertEqual(invalidDecision.admission, "invalid_reply")
                XCTAssertEqual(try coordinator.mediaStageSnapshotEnvelope(paneId: paneId).pendingRevision, priorRevision)
                XCTAssertEqual(try coordinator.mediaStageWorkDisposition(paneId: paneId, task: task.native), .outstanding)
            }
            let acceptedDecision = try UiJson.decode(
                UiDispatchDecisionWire.self,
                from: try await coordinator.completeMediaStageWorkTwoPhaseJson(paneId: paneId, task: task.native, replyJson: correct)
            )
            XCTAssertEqual(acceptedDecision.admission, "applied")
            let duplicateDecision = try UiJson.decode(
                UiDispatchDecisionWire.self,
                from: try await coordinator.completeMediaStageWorkTwoPhaseJson(paneId: paneId, task: task.native, replyJson: correct)
            )
            XCTAssertNotEqual(duplicateDecision.admission, "invalid_reply")
            let outstanding = try await coordinator.reconcileMediaStageWork(paneId: paneId)
            XCTAssertEqual(outstanding.unacknowledged.map(\.taskId), [task.taskId])
            XCTAssertTrue(try coordinator.acknowledgeMediaStageWork(paneId: paneId, task: task.native))
            XCTAssertFalse(try coordinator.acknowledgeMediaStageWork(paneId: paneId, task: task.native))
        }
        let report = try await coordinator.close()
        XCTAssertTrue(report.clean, "\(report.errors)")
        _ = try await app.close()
        _ = try await library.close()
    }

    func testThumbnailCapacityRetriesWithinTheRustBudgetOnly() async throws {
        let root = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        tempURLs.append(root)
        let library = try await TroveLibrary.initializeLocal(root: root.path, workspaceId: "default")
        let app = try TroveUiApp.fromLibrary(library: library, nodeId: "capacity", commandStorePath: nil)
        let host = try await UiHostController.open(
            appDriver: app, library: library, uiApp: app,
            workspaceStorePath: root.appendingPathComponent("gallery.sqlite").path
        )
        self.host = host
        let context = try XCTUnwrap(CGContext(
            data: nil, width: 2, height: 2, bitsPerComponent: 8, bytesPerRow: 8,
            space: CGColorSpaceCreateDeviceRGB(), bitmapInfo: CGImageAlphaInfo.premultipliedLast.rawValue
        ))
        let image = try XCTUnwrap(context.makeImage())
        let calls = LockedBox([String: Int]())
        host.thumbnailDecoder = { request in
            let count = calls.withLock { state in
                state[request.fileId, default: 0] += 1
                return state[request.fileId]
            }
            switch request.fileId {
            case "media" where count == 1: throw MediaError.Busy
            case "library" where count == 1: throw LibraryError.Busy
            case "comic" where count == 1: throw ComicError.Busy
            case "persistent": throw MediaError.Busy
            case "comicBusy": throw ComicError.Busy
            case "comicInvalid": throw ComicError.Integrity
            case "denied": throw LibraryError.PermissionDenied
            case "invalid": throw MediaError.InvalidInput
            default: return (image, 16)
            }
        }
        let cases = ["media", "library", "comic", "persistent", "comicBusy", "comicInvalid", "denied", "invalid"]
        let requests = cases.enumerated().map { index, name in
            ThumbnailRequest(
                key: ThumbnailKey(fileHash: String(repeating: String(index + 1), count: 64),
                                  derivationKind: .imagePreview, pixelTier: .small),
                fileId: name, expectedSize: 16
            )
        }
        await host.updateGalleryThumbnailViewport(paneId: "gallery", visible: requests, prefetch: [])
        try await eventually {
            guard let window = host.thumbnailSnapshot else { return false }
            return calls.withLock { $0.count } == cases.count &&
                window.pendingWork.isEmpty && window.inFlightVisible == 0 &&
                window.readyLeases.allSatisfy { host.decodedThumbnail(for: $0.key) != nil }
        }
        let counts = calls.withLock { $0 }
        XCTAssertEqual(cases.map { counts[$0] ?? 0 }, [2, 2, 2, 2, 2, 1, 1, 1])
        XCTAssertEqual(requests.map { host.decodedThumbnail(for: $0.key) != nil }, [true, true, true, false, false, false, false, false])
        await host.clearGalleryThumbnailViewport(paneId: "gallery")
        let report = await host.closeAll()
        XCTAssertTrue(report.clean)
    }

    func testRealThumbnailOwnerRetiresStagedPixelsWithoutReplacingTheAdoptedImage() async throws {
        let root = FileManager.default.temporaryDirectory.appendingPathComponent("trove-pixels-\(UUID().uuidString)")
        tempURLs.append(root)
        let library = try await TroveLibrary.initializeLocal(root: root.path, workspaceId: "default")
        let app = try TroveUiApp.fromLibrary(library: library, nodeId: "test-thumbnails", commandStorePath: nil)
        let wsStore = root.appendingPathComponent("workspace-pixels.sqlite").path
        let owner = try await app.openCoordinator(persistedWorkspaceJson: nil, workspaceStorePath: wsStore)
        let gate = ThumbnailDeliveryGate(owner)
        let host = try await UiHostController.open(appDriver: ContractAppDriver(
            workspace: ContractWorkspaceDriver(initial: makeSplitWorkspace()), thumbnailOverride: gate
        ))
        self.host = host
        defer { Task { await gate.barrier.release() } }
        let key = ThumbnailKey(fileHash: String(repeating: "a", count: 64), derivationKind: .imagePreview, pixelTier: .medium)
        let request = ThumbnailRequest(key: key, fileId: "same-file", expectedSize: 16)
        let old = ThumbnailPixels()
        let replacement = ThumbnailPixels()
        let inputs = LockedBox([old, replacement])
        host.thumbnailDecoder = { request in
            XCTAssertEqual(request.key, key)
            let pixels = try XCTUnwrap(inputs.withLock { $0.isEmpty ? nil : $0.removeFirst() })
            return try pixels.decode()
        }
        var published: [ObjectIdentifier?] = []
        let token = host.observeThumbnailImage { observed, image in
            XCTAssertEqual(observed, key)
            published.append(image?.cgImage.map { ObjectIdentifier($0) })
        }
        defer { host.removeThumbnailImageObserver(token) }

        func snapshot() throws -> ThumbnailWindowSnapshot {
            try UiJson.decode(ThumbnailWindowSnapshot.self, from: owner.thumbnailsSnapshotEnvelope().json)
        }
        func waitFor(_ signal: XCTestExpectation) async throws {
            let result = await XCTWaiter.fulfillment(of: [signal], timeout: 5)
            guard result == .completed else {
                throw UiError(code: .internal, message: "Missing ownership transition: \(signal.expectationDescription)")
            }
        }

        await host.updateGalleryThumbnailViewport(paneId: "gallery", visible: [request], prefetch: [])
        try await waitFor(gate.staged)
        let first = try XCTUnwrap(gate.first.withLock { $0 })
        XCTAssertNil(host.decodedThumbnail(for: key))
        XCTAssertEqual(try owner.thumbnailsWorkDisposition(task: first.task), .outstanding)
        let invalidDecision = try UiJson.decode(
            UiDispatchDecisionWire.self,
            from: try await owner.completeThumbnailWorkJson(
                task: first.task, replyJson: UiJson.encode(ThumbnailReply.leaseReleased(leaseId: first.lease))
            )
        )
        XCTAssertEqual(invalidDecision.admission, "invalid_reply")
        XCTAssertEqual(try owner.thumbnailsWorkDisposition(task: first.task), .outstanding)
        await host.clearGalleryThumbnailViewport(paneId: "gallery")
        XCTAssertEqual(try owner.thumbnailsWorkDisposition(task: first.task), .retired)
        let withdrawn = try snapshot()
        XCTAssertEqual(withdrawn.cancelledObsoleteCount, 1)
        XCTAssertTrue(withdrawn.pendingWork.isEmpty)
        XCTAssertTrue(withdrawn.readyLeases.isEmpty)
        XCTAssertTrue(published.isEmpty)

        await host.updateGalleryThumbnailViewport(paneId: "gallery", visible: [request], prefetch: [])
        try await waitFor(gate.adopted)
        let live = try snapshot()
        let lease = try XCTUnwrap(live.readyLeases.first)
        XCTAssertEqual(lease.key, key)
        XCTAssertEqual(lease.generation, live.generation)
        XCTAssertNotEqual(lease.leaseId, first.lease)
        XCTAssertEqual(live.decodedPixelBytes, 16)
        XCTAssertEqual(live.cacheBytes, 16)
        let image = try XCTUnwrap(replacement.identity.withLock { $0 })
        XCTAssertNotEqual(try XCTUnwrap(old.identity.withLock { $0 }), image)
        XCTAssertEqual(published, [image])

        await gate.barrier.release()
        try await waitFor(old.released)
        XCTAssertNil(old.identity.withLock { $0 })
        XCTAssertEqual(replacement.identity.withLock { $0 }, image)
        XCTAssertEqual(try snapshot().readyLeases, [lease])
        XCTAssertEqual(host.decodedThumbnail(for: key)?.cgImage.map { ObjectIdentifier($0) }, image)
        XCTAssertEqual(published, [image])

        await host.clearGalleryThumbnailViewport(paneId: "gallery")
        try await waitFor(gate.released)
        try await waitFor(replacement.released)
        XCTAssertNil(replacement.identity.withLock { $0 })
        XCTAssertEqual(gate.releasedLease.withLock { $0 }, lease.leaseId)
        XCTAssertNil(host.decodedThumbnail(for: key))
        XCTAssertEqual(published, [image, nil])
        _ = await host.dispatchThumbnails(.invalidateHashes(fileHashes: [key.fileHash]))
        try await waitFor(gate.evicted)
        let drained = try await owner.reconcileThumbnailsWork()
        let final = try UiJson.decode(ThumbnailWindowSnapshot.self, from: drained.snapshot.json)
        XCTAssertTrue(drained.unacknowledged.isEmpty)
        XCTAssertTrue(final.pendingWork.isEmpty)
        XCTAssertTrue(final.readyLeases.isEmpty)
        XCTAssertEqual(final.inFlightVisible, 0)
        XCTAssertEqual(final.inFlightPrefetch, 0)
        XCTAssertEqual(final.decodedPixelBytes, 0)
        XCTAssertEqual(final.cacheBytes, 0)
        let report = await host.closeAll()
        XCTAssertTrue(report.clean, "\(report.errors)")
        let appReport = try await app.close()
        XCTAssertTrue(appReport.clean, "\(appReport.errors)")
        let libraryReport = try await library.close()
        XCTAssertTrue(libraryReport.mediaDrained)
        XCTAssertNil(libraryReport.firstError)
    }

    func testSameKeyViewportAdvanceDuringLostResponseRetainsOriginalLeaseUntilRelease() async throws {
        let app = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: makeSplitWorkspace()))
        let host = try await UiHostController.open(appDriver: app)
        self.host = host
        let barrier = ContractReturnBarrier()
        defer { Task { await barrier.release() } }
        app.thumbnails.withOwner {
            $0.receipts.loseNextResponse = true
            $0.receipts.pauseAfterAcceptance = { await barrier.hold() }
        }
        let context = try XCTUnwrap(CGContext(
            data: nil, width: 2, height: 2, bitsPerComponent: 8, bytesPerRow: 8,
            space: CGColorSpaceCreateDeviceRGB(), bitmapInfo: CGImageAlphaInfo.premultipliedLast.rawValue
        ))
        let image = try XCTUnwrap(context.makeImage())
        host.thumbnailDecoder = { _ in (image, 16) }
        let key = ThumbnailKey(fileHash: "reused", derivationKind: .imagePreview, pixelTier: .medium)
        let request = ThumbnailRequest(key: key, fileId: "same-key", expectedSize: 9)
        await host.updateGalleryThumbnailViewport(paneId: "gallery", visible: [request], prefetch: [])
        try await eventually { app.thumbnails.withOwner { $0.receipts.lostResponses == 1 } }
        let lease = try XCTUnwrap(app.thumbnails.withOwner { $0.ready.first })
        XCTAssertNil(host.decodedThumbnail(for: key))
        await host.updateGalleryThumbnailViewport(paneId: "gallery", visible: [request], prefetch: [])
        XCTAssertGreaterThan(app.thumbnails.withOwner { $0.generation }, lease.generation)
        XCTAssertEqual(app.thumbnails.withOwner { $0.ready }, [lease])
        await barrier.release()
        try await eventually { app.thumbnails.withOwner { $0.receipts.accepted.isEmpty } }
        XCTAssertTrue(host.decodedThumbnail(for: key)?.cgImage === image)

        // A matching key and ID cannot authorize a different issuing generation.
        let wrong = OutputLease(leaseId: lease.leaseId, key: key, decodedBytes: 16, generation: lease.generation + 1)
        for (visible, ready) in [([key], wrong), ([], lease), ([key], lease)] {
            app.thumbnails.withOwner {
                $0.visible = visible
                $0.ready = [ready]
                $0.revision += 1
            }
            app.thumbnails.publish(try app.thumbnails.snapshot())
            try await eventually {
                host.thumbnailSnapshot?.visibleKeys == visible && host.thumbnailSnapshot?.readyLeases == [ready]
            }
            if visible.isEmpty || ready != lease {
                XCTAssertNil(host.decodedThumbnail(for: key))
            } else {
                XCTAssertTrue(host.decodedThumbnail(for: key)?.cgImage === image)
            }
        }
        XCTAssertEqual(app.thumbnails.decodedKeys, [key])
        await host.clearGalleryThumbnailViewport(paneId: "gallery")
        try await eventually { app.thumbnails.withOwner { $0.released == [lease.leaseId] } }
        XCTAssertNil(host.decodedThumbnail(for: key))
    }

    func testLostDecodeResponseCannotPublishOrRemoveANewerLeaseForTheSameKey() async throws {
        let app = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: makeSplitWorkspace()))
        let host = try await UiHostController.open(appDriver: app)
        self.host = host
        let barrier = ContractReturnBarrier()
        defer { Task { await barrier.release() } }
        app.thumbnails.withOwner {
            $0.receipts.loseNextResponse = true
            $0.receipts.pauseAfterAcceptance = { await barrier.hold() }
        }
        let decodes = LockedBox(0)
        host.thumbnailDecoder = { _ in
            decodes.withLock { $0 += 1 }
            let ctx = try XCTUnwrap(CGContext(
                data: nil, width: 2, height: 2, bitsPerComponent: 8, bytesPerRow: 8,
                space: CGColorSpaceCreateDeviceRGB(), bitmapInfo: CGImageAlphaInfo.premultipliedLast.rawValue
            ))
            return (try XCTUnwrap(ctx.makeImage()), 16)
        }
        let key = ThumbnailKey(fileHash: "lease-key", derivationKind: .imagePreview, pixelTier: .medium)
        let request = ThumbnailRequest(key: key, fileId: "lease-file", expectedSize: 9)
        await host.updateGalleryThumbnailViewport(paneId: "gallery", visible: [request], prefetch: [])
        try await eventually { app.thumbnails.withOwner { $0.receipts.lostResponses == 1 } }
        XCTAssertNil(host.decodedThumbnail(for: key))
        let old = try XCTUnwrap(app.thumbnails.withOwner { $0.ready.first?.leaseId })
        await host.clearGalleryThumbnailViewport(paneId: "gallery")
        try await eventually { app.thumbnails.withOwner { $0.released == [old] } }
        await host.updateGalleryThumbnailViewport(paneId: "gallery", visible: [request], prefetch: [])
        try await eventually { host.decodedThumbnail(for: key) != nil }
        let replacement = try XCTUnwrap(host.decodedThumbnail(for: key))
        let current = try XCTUnwrap(app.thumbnails.withOwner { $0.ready.first?.leaseId })
        XCTAssertNotEqual(current, old)
        await barrier.release()
        try await eventually { app.thumbnails.withOwner { $0.receipts.accepted.isEmpty } }
        XCTAssertTrue(host.decodedThumbnail(for: key) === replacement)
        XCTAssertEqual(decodes.withLock { $0 }, 2)
        XCTAssertEqual(app.thumbnails.withOwner { $0.released }, [old])
        await host.clearGalleryThumbnailViewport(paneId: "gallery")
        try await eventually { app.thumbnails.withOwner { $0.released == [old, current] } }
        XCTAssertNil(host.decodedThumbnail(for: key))
    }

    // MARK: A01 + A08: Compact List Density (>= 14 rows at 1024x600), Sticky Header Drag Never Sorts, Narrow Auto-Collapse

    func testGalleryAndMediaKeepTheirTopEdgeAcrossSidebarChanges() async throws {
        let workspace = makeSplitWorkspace(viewContext: ViewPaneContext(viewId: "rated", layout: .gallery))
        let app = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: workspace))
        let host = try await UiHostController.open(appDriver: app)
        self.host = host
        let root = WorkspaceRootViewController(host: host, layoutChrome: .zeroDividerNet)
        let window = try mountInWindow(root, size: CGSize(width: 1024, height: 768))
        root.additionalSafeAreaInsets.top = 32
        let tree = root.paneTreeController
        let toolbar = try XCTUnwrap(findView(withAccessibilityId: "trove.view.toolbar.pane-view-1", in: tree.view))
        let media = try XCTUnwrap(tree.mediaStageController(for: "pane-media-1"))
        let topViews: [UIView] = [tree.view, toolbar, media.view]
        for mode in [SidebarDisplayWidthMode.expanded, .compactIcons, .expanded] {
            root.sidebarController.setWidthMode(mode)
            root.view.layoutIfNeeded()
            XCTAssertFalse(tree.isStackedDegradationBarVisible)
            XCTAssertGreaterThanOrEqual(root.view.safeAreaInsets.top, 32)
            let sidebarWidth = root.sidebarController.view.bounds.width
            if mode == .compactIcons {
                XCTAssertLessThan(sidebarWidth, SidebarDisplayWidthMode.expanded.preferredWidth)
            } else {
                XCTAssertEqual(sidebarWidth, mode.preferredWidth, accuracy: 0.5)
            }
            #if targetEnvironment(macCatalyst)
            XCTAssertGreaterThanOrEqual(sidebarWidth, 104)
            let expectedTop: CGFloat = 0
            #else
            XCTAssertEqual(sidebarWidth, mode.preferredWidth, accuracy: 0.5)
            let expectedTop = root.view.safeAreaInsets.top
            #endif
            for child in topViews {
                let frame = child.convert(child.bounds, to: root.view)
                XCTAssertGreaterThanOrEqual(frame.minX, sidebarWidth)
                XCTAssertEqual(frame.minY, expectedTop, accuracy: 0.5)
            }
        }

        root.sidebarController.setWidthMode(.compactIcons)
        window.frame.size.width = 510
        root.view.frame = window.bounds
        root.view.layoutIfNeeded()
        XCTAssertTrue(tree.isStackedDegradationBarVisible)
        let bar = try XCTUnwrap(findView(withAccessibilityId: "trove.pane-tree.stacked-bar", in: tree.view))
        let frame = bar.convert(bar.bounds, to: root.view)
        #if targetEnvironment(macCatalyst)
        XCTAssertGreaterThanOrEqual(frame.minX, 104)
        XCTAssertEqual(frame.minY, 0, accuracy: 0.5)
        #else
        XCTAssertEqual(frame.minY, root.view.safeAreaInsets.top, accuracy: 0.5)
        #endif
    }

    #if targetEnvironment(macCatalyst)
    func testCompactSidebarClearsTitleBarForStandaloneMediaAtLaunch() async throws {
        let media = try XCTUnwrap(makeSplitWorkspace().activeTab?.root.findPane("pane-media-1"))
        let tab = WorkspaceTab(
            tabId: "clip", title: "Clip", pinState: .normal,
            kind: .independent(viewId: "recent_imports"), root: .leaf(media)
        )
        let workspace = WorkspaceSnapshot(
            workspaceId: "ws", activeTabId: tab.tabId, activeFixedEntry: nil, focusedPaneId: media.paneId,
            activeAudioPaneId: media.paneId, iconOnlyTabs: [], normalTabs: [tab.tabId], unpinnedTabs: [],
            fixedBottom: [], tabs: [tab.tabId: tab], closed: false
        )
        let app = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: workspace))
        let host = try await UiHostController.open(appDriver: app)
        self.host = host
        let root = WorkspaceRootViewController(host: host, layoutChrome: .zeroDividerNet)
        root.sidebarController.setWidthMode(.compactIcons)
        root.additionalSafeAreaInsets.top = 32
        _ = try mountInWindow(root, size: CGSize(width: 510, height: 640))
        let stage = try XCTUnwrap(root.paneTreeController.mediaStageController(for: media.paneId))
        let frame = stage.view.convert(stage.view.bounds, to: root.view)
        XCTAssertGreaterThanOrEqual(frame.minX, 104)
        XCTAssertEqual(frame.minY, 0, accuracy: 0.5)
        XCTAssertEqual(frame.maxX, root.view.bounds.maxX, accuracy: 0.5)
        XCTAssertEqual(frame.maxY, root.view.bounds.maxY, accuracy: 0.5)
    }
    #endif

    func testActionStripDoesNotEraseManualListWidths() async throws {
        let root = FileManager.default.temporaryDirectory.appendingPathComponent("trove-fitcols-\(UUID().uuidString)")
        tempURLs.append(root)
        let library = try await TroveLibrary.initializeLocal(root: root.path, workspaceId: "default")
        let app = try TroveUiApp.fromLibrary(library: library, nodeId: "test-fitcols", commandStorePath: nil)
        let wsStore = root.appendingPathComponent("workspace-fitcols.sqlite").path
        let coordinator = try await app.openCoordinator(persistedWorkspaceJson: nil, workspaceStorePath: wsStore)
        func fitted(_ title: Double) throws -> [Double] {
            let req = PresentationFitColumnsRequest(
                budget: PresentationColumnWidthBudget(
                    viewportWidthPt: 440,
                    leadingReservedPt: 0,
                    trailingReservedPt: 136,
                    compactBreakpointPt: 200
                ),
                columns: [
                    PresentationColumnSpec(fieldKey: "work.title", label: "Title", preferredWidthPt: title, minWidthPt: 160, maxWidthPt: nil, sortable: true, compactPriority: 0),
                    PresentationColumnSpec(fieldKey: "work.date", label: "Date", preferredWidthPt: 160, minWidthPt: 110, maxWidthPt: nil, sortable: true, compactPriority: 1),
                    PresentationColumnSpec(fieldKey: "work.count", label: "Count", preferredWidthPt: 72, minWidthPt: 60, maxWidthPt: nil, sortable: false, compactPriority: 2),
                ],
                savedWidths: [:]
            )
            let resultJson = try coordinator.presentationFitListColumnsJson(requestJson: try UiJson.encode(req))
            let result = try UiJson.decode(ColumnWidthResult.self, from: resultJson)
            return result.visibleColumns.map(\.widthPt)
        }
        let before = try fitted(250)
        let after = try fitted(170)
        XCTAssertEqual(before.reduce(0, +), 304, accuracy: 0.05)
        XCTAssertEqual(after.reduce(0, +), 304, accuracy: 0.05)
        XCTAssertLessThan(after[0], before[0])
        XCTAssertGreaterThan(after[1], before[1])
        let coordClose = try await coordinator.close()
        XCTAssertTrue(coordClose.clean, "\(coordClose.errors)")
        _ = try await app.close()
        _ = try await library.close()
    }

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
        let host = try await UiHostController.open(appDriver: appDriver)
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

        let persistedOpt = await host.loadListColumnPreferences(forViewId: "recent_imports")
        let persisted = try XCTUnwrap(persistedOpt)
        XCTAssertEqual(persisted.columns.map(\.fieldKey), ["title", "rating", "author"])
        let search = ViewSnapshot(
            sessionId: "sess-view-1", viewId: "recent_imports", title: "Search", layout: .list, rows: [],
            search: SearchUiState(isActive: true, inputExpanded: false, queryText: "Work", readiness: .ready, restoreContext: nil),
            listColumns: viewSnap.listColumns
        )
        await host.saveListColumnPreferences(from: search, forViewId: "recent_imports")
        let reloadedCols = await host.loadListColumnPreferences(forViewId: "recent_imports")?.columns
        XCTAssertEqual(reloadedCols, persisted.columns)
    }

    // MARK: Bounded image previews

    private func largeRangePNG() throws -> Data {
        // Incompressible pixel data forces reads all the way through the image.
        // Padding after IEND would only exercise the size check.
        let bitmap = try XCTUnwrap(CGContext(data: nil, width: 2200, height: 2200,
            bitsPerComponent: 8, bytesPerRow: 2200 * 4, space: CGColorSpaceCreateDeviceRGB(),
            bitmapInfo: CGImageAlphaInfo.noneSkipLast.rawValue))
        arc4random_buf(try XCTUnwrap(bitmap.data), bitmap.bytesPerRow * bitmap.height)
        let noisy = try XCTUnwrap(UIImage(cgImage: XCTUnwrap(bitmap.makeImage())).pngData())
        XCTAssertGreaterThan(noisy.count, 10 * 1024 * 1024)
        return noisy
    }

    private final class HeldThumbnailSource: MediaByteSource {
        let bytes: Data
        let held = LockedBox<[MediaReadCancellation]>([])
        let second = ContractReturnBarrier()
        let third = ContractReturnBarrier()
        enum ReadMode { case ranges, holdIndex, busy }
        let mode: ReadMode

        init(_ bytes: Data, mode: ReadMode = .ranges) {
            self.bytes = bytes
            self.mode = mode
        }

        func descriptor() -> SourceDescriptor {
            SourceDescriptor(identity: .versioned(sourceId: "cover", version: "1"), size: UInt64(bytes.count),
                             representation: .original, channel: .pinned)
        }

        func readAt(offset: UInt64, length: UInt32, cancellation: MediaReadCancellation) async throws -> SourceRead {
            if mode == .busy { throw MediaError.Busy }
            if mode == .holdIndex && length > 8 {
                held.withLock { $0.append(cancellation) }
                await second.hold()
            }
            // Hold separate reads beyond the Rust probe budget. Neither
            // cancellation nor the first completed block can finish close.
            if offset == 256 * 1024 || offset == 512 * 1024 {
                held.withLock { $0.append(cancellation) }
                let barrier = offset == 256 * 1024 ? second : third
                await barrier.hold()
            }
            return .data(source: descriptor(), bytes: bytes.subdata(in: Int(offset)..<(Int(offset) + Int(length))))
        }

        func renew(cancellation: MediaReadCancellation) async throws -> SourceDescriptor { throw MediaError.Unsupported }
        func close() async throws {}
    }

    private func portraitComic() throws -> Data {
        // Stored ZIP containing a portrait 01.png (32x64) and a landscape 02.png (64x32).
        try XCTUnwrap(Data(base64Encoded: """
            UEsDBBQAAAAAAAAAIQAOqJMRawAAAGsAAAAGAAAAMDEucG5niVBORw0KGgoAAAANSUhEUgAAACAAAABACAIAAAD0
            7OL5AAAAMklEQVR4nO3NsQ0AAAyDsPz/dHsFmyVmvNvS2jsAAAAAAAAAAAAAAAAAAAAAAAAAgKAHulT4aq/iFzIA
            AAAASUVORK5CYIJQSwMEFAAAAAAAAAAhAFfc+MyBAAAAgQAAAAYAAAAwMi5wbmeJUE5HDQoaCgAAAA1JSERSAAAA
            QAAAACAIAgAAAC3/6dMAAABISURBVHic7c/BCQAwEITA7b/ppIh7iCBMAbq3qfEFDcjxBQ3I8QUNyPEFDcjxBQ3I
            8QUNyPEFDcjxBQ3I8QUNyPEFDcjxBUcfMsP4agduTToAAAAASUVORK5CYIJQSwECFAMUAAAAAAAAACEADqiTEWsA
            AABrAAAABgAAAAAAAAAAAAAAgAEAAAAAMDEucG5nUEsBAhQDFAAAAAAAAAAhAFfc+MyBAAAAgQAAAAYAAAAAAAAA
            AAAAAIABjwAAADAyLnBuZ1BLBQYAAAAAAgACAGgAAAA0AQAAAAA=
            """, options: .ignoreUnknownCharacters))
    }

    func testUntypedZipSelectsComicAndDecodesFirstPageThumbnail() async throws {
        let archive = try portraitComic()
        let file = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        try archive.write(to: file)
        defer { try? FileManager.default.removeItem(at: file) }

        let reader = try await TroveMediaSession.openFile(path: file.path)
        let hint = MediaFileHint(name: file.lastPathComponent, mediaType: "application/octet-stream")
        let selection = try await reader.selectReader(hint: hint, explicitVideo: nil)
        try await reader.close().requireSuccess()
        XCTAssertEqual(selection, mediaSelectionHint(hint: MediaFileHint(name: "pages.cbz", mediaType: nil)))

        let media = try await TroveMediaSession.openFile(path: file.path)
        let cover = try await UiHostController.decodeStillThumbnail(media: media, maxEdge: 160)
        XCTAssertEqual(cover.height, 2 * cover.width)
        XCTAssertEqual(media.snapshot().phase, .closed)
        XCTAssertNil(media.snapshot().closeResult?.firstError)
        XCTAssertEqual(media.snapshot().budget.resources, 0)
        XCTAssertEqual(media.snapshot().budget.compressedBytes, 0)
    }

    func testComicThumbnailProbeAndFirstPageFailuresDrainWithoutFallback() async throws {
        var archive = try portraitComic()
        let busy = HeldThumbnailSource(archive, mode: .busy)
        // Corrupt the first stored page while retaining a valid index and a readable second page.
        let png = try XCTUnwrap(archive.range(of: Data([0x89, 0x50, 0x4e, 0x47])))
        archive[png.lowerBound] ^= 1
        for (source, expected) in [(busy, ComicError.Busy), (HeldThumbnailSource(archive), ComicError.Integrity)] {
            let media = try TroveMediaSession.openSource(source: source)
            do {
                _ = try await UiHostController.decodeStillThumbnail(media: media, maxEdge: 160)
                XCTFail("A failed cover must not publish pixels")
            } catch {
                XCTAssertEqual(error as? ComicError, expected)
            }
            XCTAssertEqual(media.snapshot().phase, .closed)
            XCTAssertEqual(media.snapshot().budget.resources, 0)
        }
    }

    func testComicThumbnailCancellationDrainsPendingIndexRead() async throws {
        let source = HeldThumbnailSource(try portraitComic(), mode: .holdIndex)
        defer { Task { await source.second.release() } }
        let media = try TroveMediaSession.openSource(source: source)
        let decode = Task { @MainActor in
            _ = try await UiHostController.decodeStillThumbnail(media: media, maxEdge: 160)
        }
        try await eventually { source.held.withLock { !$0.isEmpty } }
        decode.cancel()
        try await eventually { source.held.withLock { $0.first?.isCancelled() == true } }
        XCTAssertEqual(media.snapshot().phase, .closing)
        XCTAssertGreaterThan(media.snapshot().budget.inFlight, 0)
        await source.second.release()
        if case .success = await decode.result { XCTFail("Cancelled cover returned pixels") }
        try await eventually { media.snapshot().phase == .closed }
        XCTAssertEqual(media.snapshot().budget.resources, 0)
        XCTAssertNil(media.snapshot().closeResult?.firstError)
    }

    func testPlainImageThumbnailIgnoresArchiveFilename() async throws {
        let file = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString + ".cbz")
        defer { try? FileManager.default.removeItem(at: file) }
        let size = CGSize(width: 64, height: 32)
        let format = UIGraphicsImageRendererFormat()
        format.scale = 1
        let png = UIGraphicsImageRenderer(size: size, format: format).pngData { context in
            UIColor.red.setFill()
            context.fill(CGRect(origin: .zero, size: size))
        }
        try png.write(to: file)
        let media = try await TroveMediaSession.openFile(path: file.path)
        let image = try await UiHostController.decodeStillThumbnail(media: media, maxEdge: 160)
        XCTAssertEqual(image.width, 2 * image.height)
        XCTAssertEqual(media.snapshot().phase, .closed)
        XCTAssertEqual(media.snapshot().budget.resources, 0)
    }

    func testThumbnailScrollOutCancelsRangeBeforeDrain() async throws {
        try await checkThumbnailRangeCancellation(scrollOut: true)
    }

    func testHostCloseCancelsThumbnailRangeBeforeDrain() async throws {
        try await checkThumbnailRangeCancellation(scrollOut: false)
    }

    private func checkThumbnailRangeCancellation(scrollOut: Bool) async throws {
        let app = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: makeSplitWorkspace()))
        let host = try await UiHostController.open(appDriver: app)
        self.host = host
        let source = HeldThumbnailSource(try largeRangePNG())
        defer { Task { await source.second.release(); await source.third.release() } }
        let media = try TroveMediaSession.openSource(source: source)
        let pipeline = try AppleImagePipeline(media: media)
        let decodes = LockedBox(0)
        host.thumbnailDecoder = { _ in
            decodes.withLock { $0 += 1 }
            let raster = try await pipeline.decodeThumbnail(maxEdge: 160)
            return (try XCTUnwrap(raster), 160 * 160 * 4)
        }
        let key = ThumbnailKey(fileHash: String(repeating: "a", count: 64), derivationKind: .imagePreview, pixelTier: .small)
        let request = ThumbnailRequest(key: key, fileId: "cover", expectedSize: source.descriptor().size)
        await host.updateGalleryThumbnailViewport(paneId: "gallery", visible: [request], prefetch: [])
        try await eventually { source.held.withLock { $0.count == 2 } }
        XCTAssertEqual(pipeline.snapshot().phase, .derivativeRequired)
        XCTAssertLessThan(pipeline.budget().compressedBytes, 4 * 1024 * 1024)
        func cancelled() -> Bool {
            source.held.withLock { reads in reads.count == 2 && reads.allSatisfy { $0.isCancelled() } }
        }
        if scrollOut {
            await host.clearGalleryThumbnailViewport(paneId: "gallery")
            try await eventually { cancelled() }
        }
        var report: UiCloseReport?
        let closing = Task { @MainActor in report = await host.closeAll() }
        try await eventually { cancelled() }
        XCTAssertNil(report)
        XCTAssertEqual(media.snapshot().phase, .closing)
        XCTAssertGreaterThan(pipeline.budget().compressedBytes, 0)
        await source.third.release()
        try await eventually { media.snapshot().budget.inFlight == 1 }
        XCTAssertNil(report)
        await source.second.release()
        try await eventually { report != nil }
        await closing.value
        self.host = nil
        XCTAssertTrue(try XCTUnwrap(report).clean)
        XCTAssertEqual(decodes.withLock { $0 }, 1)
        XCTAssertTrue(app.thumbnails.decodedKeys.isEmpty)
        XCTAssertEqual(pipeline.drawSubmissions, 0)
        XCTAssertTrue(pipeline.snapshot().closeComplete)
        XCTAssertNil(pipeline.snapshot().closeError)
        XCTAssertEqual(media.snapshot().phase, .closed)
        XCTAssertNil(media.snapshot().closeResult?.firstError)
        XCTAssertEqual(pipeline.budget().resources, 0)
        XCTAssertEqual(pipeline.budget().inFlight, 0)
    }

    func testAVIFMetadataOutsideProbeIsUnsupportedAndClosesCleanly() async throws {
        // Match the Rust AVIF box walk with ispe beyond four 64 KiB free boxes.
        var bytes = Data([0, 0, 0, 24]) + Data("ftypavif".utf8) + Data(count: 4) + Data("avifmif1".utf8)
        for _ in 0..<4 {
            bytes += Data([0, 1, 0, 0]) + Data("free".utf8) + Data(count: 65536 - 8)
        }
        bytes += Data([0, 0, 0, 48]) + Data("meta".utf8) + Data(count: 4)
        bytes += Data([0, 0, 0, 36]) + Data("iprp".utf8)
        bytes += Data([0, 0, 0, 28]) + Data("ipco".utf8)
        bytes += Data([0, 0, 0, 20]) + Data("ispe".utf8) + Data(count: 4) + Data([0, 0, 3, 32, 0, 0, 2, 88])
        let file = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString + ".avif")
        try bytes.write(to: file)
        defer { try? FileManager.default.removeItem(at: file) }
        let media = try await TroveMediaSession.openFile(path: file.path)
        let pipeline = try AppleImagePipeline(media: media)
        do {
            try await pipeline.setView(ImageViewport(width: 320, height: 320, zoom: 1, centerX: 0.5, centerY: 0.5))
            XCTFail("Out-of-budget metadata cannot be decoded")
        } catch {
            XCTAssertEqual(error as? MediaError, .Unsupported)
        }
        XCTAssertNil(pipeline.snapshot().header)
        XCTAssertEqual(pipeline.snapshot().derivative?.reason, .metadataOutsideProbe)
        XCTAssertEqual(pipeline.snapshot().phase, .unsupported)
        XCTAssertEqual(pipeline.realDecodes, 0)
        try await pipeline.close()
        XCTAssertNil(pipeline.snapshot().closeError)
        XCTAssertEqual(pipeline.budget().resources, 0)
    }

    func testBMPDecodesThroughImageIOForDisplayAndBoundedPreview() async throws {
        for height in [1707, 2400] {
            // 24-bit BI_RGB, 1280 pixels per row with no padding.
            let size = 54 + 3840 * height
            var bmp = Data("BM".utf8)
            let fields: [UInt32] = [UInt32(size), 0, 54, 40, 1280, UInt32(height), (24 << 16) | 1, 0, 0, 0, 0, 0, 0]
            for field in fields {
                withUnsafeBytes(of: field.littleEndian) { bmp.append(contentsOf: $0) }
            }
            bmp.append(Data(repeating: 255, count: size - 54))
            let file = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString + ".bmp")
            try bmp.write(to: file)
            defer { try? FileManager.default.removeItem(at: file) }
            let media = try await TroveMediaSession.openFile(path: file.path)
            let pipeline = try AppleImagePipeline(media: media)
            do {
                try await pipeline.setView(ImageViewport(width: 320, height: 320, zoom: 1, centerX: 0.5, centerY: 0.5))
                let state = pipeline.snapshot()
                XCTAssertEqual(state.header?.format, .bmp)
                XCTAssertEqual(state.header?.storedHeight, UInt32(height))
                if height == 1707 {
                    XCTAssertNil(state.derivative)
                    XCTAssertNotNil(state.submitted)
                } else {
                    XCTAssertEqual(state.derivative?.reason, .encodedInputLimit)
                    XCTAssertEqual(pipeline.imageView.accessibilityValue, "Loaded preview")
                }
                let image = try XCTUnwrap(pipeline.imageView.image?.cgImage)
                XCTAssertEqual(image.height, 320)
                let data = try XCTUnwrap(image.dataProvider?.data)
                let bytes = try XCTUnwrap(CFDataGetBytePtr(data))
                XCTAssertGreaterThan(bytes[image.bytesPerRow * (image.height / 2) + (image.width / 2) * 4], 240)
            } catch {
                try? await pipeline.close()
                throw error
            }
            try await pipeline.close()
            XCTAssertEqual(pipeline.budget().resources, 0)
            XCTAssertEqual(pipeline.budget().inFlight, 0)
        }
    }

    func testLargeImageShowsBoundedPreviewAndReleasesResources() async throws {
        let format = UIGraphicsImageRendererFormat()
        format.scale = 1
        format.preferredRange = .standard
        let renderer = UIGraphicsImageRenderer(size: CGSize(width: 2400, height: 2000), format: format)
        let jpeg = renderer.jpegData(withCompressionQuality: 0.88) { context in
            UIColor.red.setFill()
            context.fill(CGRect(x: 0, y: 0, width: 1200, height: 2000))
            UIColor.blue.setFill()
            context.fill(CGRect(x: 1200, y: 0, width: 1200, height: 2000))
        }
        let file = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString + ".jpg")
        try jpeg.write(to: file)
        defer { try? FileManager.default.removeItem(at: file) }
        let media = try await TroveMediaSession.openFile(path: file.path)
        let pipeline = try AppleImagePipeline(media: media)
        do {
            try await pipeline.setView(ImageViewport(width: 1800, height: 1500, zoom: 1, centerX: 0.5, centerY: 0.5))
            XCTAssertEqual(pipeline.snapshot().derivative?.reason, .wholeDecodeLimit)
            XCTAssertNil(pipeline.snapshot().submitted)
            XCTAssertEqual(pipeline.imageView.image?.cgImage?.width, 1024)
            XCTAssertEqual(pipeline.imageView.accessibilityValue, "Loaded preview")
            XCTAssertGreaterThan(pipeline.budget().decodedBytes, 0)
            XCTAssertGreaterThan(pipeline.budget().compressedBytes, 0)
            XCTAssertLessThanOrEqual(pipeline.maximumRead, 1024 * 1024)
            for center in [0.25, 0.75] {
                try await pipeline.setView(ImageViewport(width: 600, height: 500, zoom: 3, centerX: center, centerY: 0.5))
                let pixels = try XCTUnwrap(pipeline.imageView.image?.cgImage)
                XCTAssertLessThanOrEqual(max(pixels.width, pixels.height), 1024)
                let provider = try XCTUnwrap(pixels.dataProvider?.data)
                let bytes = try XCTUnwrap(CFDataGetBytePtr(provider))
                let offset = pixels.bytesPerRow * (pixels.height / 2) + (pixels.width / 2) * 4
                XCTAssertGreaterThan(bytes[offset + (center < 0.5 ? 0 : 2)], 200)
                XCTAssertLessThan(bytes[offset + (center < 0.5 ? 2 : 0)], 50)
            }
            XCTAssertEqual(pipeline.drawSubmissions, 3)
        } catch {
            try? await pipeline.close()
            throw error
        }
        try await pipeline.close()
        XCTAssertNil(pipeline.imageView.image)
        XCTAssertEqual(pipeline.budget().compressedBytes, 0)
        XCTAssertEqual(pipeline.budget().decodedBytes, 0)
        XCTAssertEqual(pipeline.budget().inFlight, 0)
        XCTAssertEqual(try Data(contentsOf: file), jpeg)
    }

    func testRangePreviewHonorsBlockBoundariesAndEOF() async throws {
        let encoded = try largeRangePNG()
        let file = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString + ".png")
        try encoded.write(to: file)
        defer { try? FileManager.default.removeItem(at: file) }
        let media = try await TroveMediaSession.openFile(path: file.path)
        let image = try TroveImageSession.open(media: media)
        do {
            _ = try await image.probe()
            let ranges = try image.inputReader()
            try await ImageIODecoder().assertRangeReads(ranges, encoded: encoded)
            XCTAssertEqual(media.snapshot().budget.inFlight, 0)
            XCTAssertLessThan(media.snapshot().budget.compressedBytes, 4 * 1024 * 1024)
        } catch {
            try await image.close()
            throw error
        }
        try await image.close()
        XCTAssertEqual(media.snapshot().budget.resources, 0)
    }

    func testLargeAnimatedGIFShowsFirstFrameAsBoundedPreview() async throws {
        let file = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString + ".gif")
        defer { try? FileManager.default.removeItem(at: file) }
        let destination = try XCTUnwrap(CGImageDestinationCreateWithURL(file as CFURL, "com.compuserve.gif" as CFString, 2, nil))
        let size = CGSize(width: 2100, height: 2000)
        let format = UIGraphicsImageRendererFormat()
        format.scale = 1
        format.preferredRange = .standard
        let renderer = UIGraphicsImageRenderer(size: size, format: format)
        for color in [UIColor.red, .blue] {
            let frame = renderer.image { context in
                color.setFill()
                context.fill(CGRect(origin: .zero, size: size))
            }
            CGImageDestinationAddImage(destination, try XCTUnwrap(frame.cgImage), nil)
        }
        XCTAssertTrue(CGImageDestinationFinalize(destination))
        let source = try XCTUnwrap(CGImageSourceCreateWithURL(file as CFURL, nil))
        XCTAssertEqual(CGImageSourceGetCount(source), 2)

        let media = try await TroveMediaSession.openFile(path: file.path)
        let pipeline = try AppleImagePipeline(media: media)
        do {
            try await pipeline.setView(ImageViewport(width: 320, height: 320, zoom: 1, centerX: 0.5, centerY: 0.5))
            XCTAssertEqual(pipeline.snapshot().derivative?.reason, .wholeDecodeLimit)
            XCTAssertNil(pipeline.snapshot().submitted)
            XCTAssertEqual(pipeline.imageView.accessibilityValue, "Loaded preview")
            let image = try XCTUnwrap(pipeline.imageView.image?.cgImage)
            XCTAssertEqual(max(image.width, image.height), 320)
            let data = try XCTUnwrap(image.dataProvider?.data)
            let bytes = try XCTUnwrap(CFDataGetBytePtr(data))
            let offset = image.bytesPerRow * (image.height / 2) + (image.width / 2) * 4
            XCTAssertGreaterThan(bytes[offset], 200)
            XCTAssertLessThan(bytes[offset + 2], 50)
        } catch {
            try await pipeline.close()
            throw error
        }
        try await pipeline.close()
        XCTAssertEqual(pipeline.budget().resources, 0)
        XCTAssertEqual(pipeline.budget().inFlight, 0)
    }

    func testLargePNGUsesCurrentViewportAndReadsOversizeInputByRange() async throws {
        let format = UIGraphicsImageRendererFormat()
        format.scale = 1
        format.preferredRange = .standard
        let renderer = UIGraphicsImageRenderer(size: CGSize(width: 2200, height: 2200), format: format)
        let png = renderer.pngData { context in
            UIColor.green.setFill()
            context.fill(CGRect(x: 0, y: 0, width: 2200, height: 2200))
        }
        let file = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString + ".png")
        try png.write(to: file)
        defer { try? FileManager.default.removeItem(at: file) }
        let media = try await TroveMediaSession.openFile(path: file.path)
        let pipeline = try AppleImagePipeline(media: media)
        let thumb = ImageViewport(width: 320, height: 320, zoom: 1, centerX: 0.5, centerY: 0.5)
        do {
            let pending = try pipeline.requestView(ImageViewport(width: 2048, height: 2048, zoom: 1, centerX: 0.5, centerY: 0.5))
            try await pipeline.setView(thumb)
            try await pending.value
            XCTAssertEqual(pipeline.imageView.image?.cgImage?.width, 320)
            XCTAssertEqual(pipeline.imageView.image?.cgImage?.height, 320)
        } catch {
            try? await pipeline.close()
            throw error
        }
        try await pipeline.close()
        let noisy = try largeRangePNG()
        try noisy.write(to: file)
        let oversized = try await TroveMediaSession.openFile(path: file.path)
        let ranged = try AppleImagePipeline(media: oversized)
        do {
            try await ranged.setView(thumb)
            XCTAssertEqual(ranged.imageView.image?.cgImage?.width, 320)
            XCTAssertEqual(ranged.imageView.accessibilityValue, "Loaded preview")
            XCTAssertEqual(ranged.realDecodes, 1)
            XCTAssertGreaterThan(ranged.budget().compressedBytes, 0)
            XCTAssertLessThan(ranged.budget().compressedBytes, 4 * 1024 * 1024)
        } catch {
            try? await ranged.close()
            throw error
        }
        try await ranged.close()
        XCTAssertEqual(ranged.budget().resources, 0)
        XCTAssertEqual(ranged.budget().inFlight, 0)
    }

    // MARK: A02: Column Multi-Level Drilldown & Narrow Ancestor Collapse

    func testGalleryArrowsFollowGridAndListReturnOpensFolder() async throws {
        let rows = (0..<30).map {
            ViewRow(rowId: "folder-\($0)", binding: RowBinding(isDirectory: true), title: "Folder \($0)")
        }
        let nav = ColumnNavigatorSnapshot(
            breadcrumbCollapsedAncestors: [], visibleColumnIndices: [0],
            columns: [ColumnState(columnIndex: 0, title: "Root", path: [], rows: rows)], inspectorFile: nil
        )
        let snapshot = ViewSnapshot(
            sessionId: "sess-view-1", viewId: "native", title: "Native", sourceKind: .directory,
            layout: .gallery, rows: rows, columnNavigator: nav
        )
        let driver = ContractViewDriver(initial: snapshot)
        let workspace = makeSplitWorkspace(ratio: 0.7, viewContext: ViewPaneContext(viewId: "native", layout: .gallery))
        let host = try await UiHostController.open(appDriver: ContractAppDriver(
            workspace: ContractWorkspaceDriver(initial: workspace), views: [snapshot.sessionId: driver]
        ))
        self.host = host
        let pane = ViewPaneViewController(
            host: host, tabId: "tab-main", paneId: "pane-view-1", sessionId: snapshot.sessionId, viewId: "native"
        )
        _ = try mountInWindow(pane, size: CGSize(width: 1100, height: 650))
        await pane.firstPageTask?.value
        let grid = pane.galleryGridCollectionView
        grid.layoutIfNeeded()
        let layout = grid.collectionViewLayout
        let origin = try XCTUnwrap(layout.layoutAttributesForItem(at: IndexPath(item: 0, section: 0)))
        let secondLine = try XCTUnwrap(rows.indices.first { index in
            guard let item = layout.layoutAttributesForItem(at: IndexPath(item: index, section: 0)) else { return false }
            return item.center.y > origin.center.y
        })
        XCTAssertGreaterThan(secondLine, 1)
        pane.selectNextRow()
        try await eventually { pane.currentSnapshot?.selection == rows[0].rowId }
        pane.selectNextRow()
        try await eventually { pane.currentSnapshot?.selection == rows[secondLine].rowId }
        pane.selectPreviousRow()
        try await eventually { pane.currentSnapshot?.selection == rows[0].rowId }
        pane.handleNavigateRightKey()
        try await eventually { pane.currentSnapshot?.selection == rows[1].rowId }
        _ = await host.dispatchView(sessionId: snapshot.sessionId, .setLayout(layout: .list))
        try await eventually { pane.currentSnapshot?.layout == .list }
        pane.openOrPreviewSelectedRow()
        try await eventually { pane.currentSnapshot?.columnNavigator?.columns.count == 2 }
        XCTAssertEqual(pane.visibleBreadcrumbText, "Root / Folder-folder-1")
        XCTAssertTrue(driver.openedRowIds.isEmpty)
        pane.handleNavigateLeftKey()
        try await eventually { pane.currentSnapshot?.columnNavigator?.columns.count == 1 }
        XCTAssertNil(pane.visibleBreadcrumbText)
    }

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
        let host = try await UiHostController.open(appDriver: ContractAppDriver(workspace: ContractWorkspaceDriver(initial: ws), views: ["sess-col": viewDriver]))
        self.host = host

        let root = WorkspaceRootViewController(host: host, layoutChrome: .zeroDividerNet)
        _ = try mountInWindow(root, size: CGSize(width: 900, height: 600))
        try await eventually { root.paneTreeController.viewPaneController(for: "pane-col")?.renderedColumnCount == 1 }
        let vp = try XCTUnwrap(root.paneTreeController.viewPaneController(for: "pane-col"))

        // Exercise the table delegate and the focused pane's actual key handlers.
        let table = try XCTUnwrap(vp.columnTableView(at: 0))
        let first = IndexPath(row: 0, section: 0)
        table.delegate?.tableView?(table, didSelectRowAt: first)
        try await eventually { vp.renderedColumnCount == 2 }
        XCTAssertEqual(vp.currentSnapshot?.columnNavigator?.columns.first?.selection, "dir-a")
        XCTAssertEqual(vp.visibleBreadcrumbText, "Root / Folder-dir-a")
        root.handleKeyRight()
        try await eventually { vp.currentSnapshot?.columnNavigator?.columns.count == 3 }

        // Narrow width (< 560pt) collapses distant ancestor into breadcrumb while showing last 2 columns!
        _ = await host.dispatchView(sessionId: "sess-col", .setAvailableWidth(width: 440))
        try await eventually { vp.currentSnapshot?.columnNavigator?.breadcrumbCollapsedAncestors == ["Root"] }
        XCTAssertEqual(vp.renderedColumnCount, 2)
        XCTAssertEqual(vp.visibleBreadcrumbText, "… / Root")

        root.handleKeyLeft()
        try await eventually { vp.currentSnapshot?.columnNavigator?.columns.count == 2 }
        root.handleKeyLeft()
        try await eventually { vp.renderedColumnCount == 1 }
        XCTAssertNil(vp.visibleBreadcrumbText)
        root.handleKeyEnter()
        try await eventually { vp.renderedColumnCount == 2 }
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
        let host = try await UiHostController.open(appDriver: ContractAppDriver(workspace: ContractWorkspaceDriver(initial: ws), views: ["sess-search": viewDriver]))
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
            XCTAssertFalse(vp.textFieldShouldReturn(vp.inlineSearchTextField))
            XCTAssertTrue(vp.dispatchedSearchTexts.isEmpty, "IME marked composition text must NEVER dispatch search")
        }

        // Unmark and commit text -> dispatches cleanly.
        vp.inlineSearchTextField.unmarkText()
        vp.inlineSearchTextField.text = "landscape"
        vp.handleSearchTextEdited(immediateDebounceForTesting: true)
        try await eventually { vp.currentSnapshot?.search.queryText == "landscape" }
        XCTAssertEqual(vp.dispatchedSearchTexts, ["landscape"])

        // Return replaces a pending edit, including for a retry and for blank input.
        let field = vp.inlineSearchTextField
        let initialCount = viewDriver.receivedIntents.count
        for (index, text) in ["山湖", "山湖", "", "  ", "landscape"].enumerated() {
            let revision = try XCTUnwrap(vp.currentSnapshot?.revision)
            field.text = text
            field.sendActions(for: .editingChanged)
            XCTAssertTrue(vp.textFieldShouldReturn(field))
            try await eventually {
                guard let page = vp.currentSnapshot else { return false }
                return page.revision > revision && page.search.queryText == text
                    && viewDriver.receivedIntents.dropFirst(initialCount).filter { $0 == "update_search_text" }.count == index + 1
            }
        }
        try await Task.sleep(nanoseconds: ViewPaneViewController.searchDebounceNanoseconds * 2)
        let dispatched = viewDriver.receivedIntents.dropFirst(initialCount).filter {
            $0 == "update_search_text" || $0 == "submit_search"
        }
        XCTAssertEqual(dispatched, Array(repeating: "update_search_text", count: 5))

        // Ordinary blur collapses the input without clearing the query.
        XCTAssertTrue(field.resignFirstResponder())
        try await eventually { vp.currentSnapshot?.search.inputExpanded == false }
        XCTAssertEqual(vp.currentSnapshot?.search.queryText, "landscape")
        XCTAssertTrue(viewDriver.receivedIntents.dropFirst(initialCount).contains("collapse_search_input"))
        vp.focusSearchBar()
        try await eventually { vp.currentSnapshot?.search.inputExpanded == true && field.isFirstResponder }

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
        let beforeExit = viewDriver.receivedIntents.count
        root.handleKeyEscape()
        try await eventually { vp.currentSnapshot?.search.isActive == false && vp.currentSnapshot?.selection == "r-2" }
        XCTAssertEqual(vp.currentSnapshot?.anchor?.rowId, "r-2")
        XCTAssertTrue(vp.inlineSearchTextField.isHidden)
        XCTAssertFalse(viewDriver.receivedIntents.dropFirst(beforeExit).contains("collapse_search_input"))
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
        let host = try await UiHostController.open(appDriver: appDriver)
        self.host = host

        let inspectorVC = InspectorViewController(host: host, paneId: "pane-i")
        _ = try mountInWindow(inspectorVC, size: CGSize(width: 320, height: 600))
        let inspectorDriver = try XCTUnwrap(appDriver.inspectorDriversByPane.withLock { $0["pane-i"] })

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

    func testPassiveHitTestDoesNotFocusAnotherPane() async throws {
        let driver = ContractWorkspaceDriver(initial: makeSplitWorkspace())
        let host = try await UiHostController.open(appDriver: ContractAppDriver(workspace: driver))
        self.host = host
        let tree = PaneTreeContainerViewController(host: host, layoutChrome: .zeroDividerNet)
        let window = try mountInWindow(tree, size: CGSize(width: 1000, height: 600))
        let media = try XCTUnwrap(tree.mediaStageController(for: "pane-media-1"))
        let point = media.view.convert(CGPoint(x: 30, y: 30), to: window)
        XCTAssertEqual(host.workspaceSnapshot?.focusedPaneId, "pane-view-1")

        let changed = XCTestExpectation(description: "Passive probe changed pane focus")
        changed.isInverted = true
        let token = host.observeWorkspace { snapshot in
            if snapshot.focusedPaneId != "pane-view-1" { changed.fulfill() }
        }
        defer { host.removeWorkspaceObserver(token) }

        let hit = try XCTUnwrap(window.hitTest(point, with: nil))
        XCTAssertTrue(hit.isDescendant(of: media.view))
        let result = await XCTWaiter.fulfillment(of: [changed], timeout: 0.1)
        XCTAssertEqual(result, .completed)
    }

    func testLayoutSolverExactFramesAndNonDestructiveNarrowDegradation() async throws {
        let ws = makeSplitWorkspace(ratio: 0.35, mediaPaneCount: 1)
        let appDriver = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: ws))
        let host = try await UiHostController.open(appDriver: appDriver)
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
        let host = try await UiHostController.open(appDriver: appDriver)
        self.host = host

        let treeVC = PaneTreeContainerViewController(host: host, layoutChrome: .zeroDividerNet)
        _ = try mountInWindow(treeVC, size: CGSize(width: 1000, height: 600))

        let mediaVC = try XCTUnwrap(treeVC.mediaStageController(for: "pane-media-1"))
        try await mediaVC.attachLocalFileSession(url: mp4, autoPlay: false)
        XCTAssertEqual(mediaVC.backendOpenCount, 1)

        let originalSurface = mediaVC.videoSurfaceView
        let originalBackend = try XCTUnwrap(mediaVC.videoBackend)

        // Drag-to-split at bottom edge -> pane tree restructures to vertical split while preserving EXACT object identity!
        let item = UIDragItem(itemProvider: NSItemProvider())
        item.localObject = WorkspaceDragPayload.pane(sourceTabId: "tab-main", sourcePaneId: "pane-media-1")
        let split = await treeVC.handleDragItemDrop(item, ontoPaneId: "pane-view-1", edge: .bottom)
        XCTAssertTrue(split)
        XCTAssertTrue(treeVC.mediaStageController(for: "pane-media-1") === mediaVC)
        XCTAssertTrue(mediaVC.videoSurfaceView === originalSurface)
        XCTAssertTrue(mediaVC.videoBackend === originalBackend)
        XCTAssertEqual(mediaVC.backendOpenCount, 1, "Split reorganization must NEVER reopen NativeVideoBackend")

        // Merge back to center -> still EXACT same MediaStageViewController & VideoSurface.SurfaceView!
        let merged = await treeVC.handleDragItemDrop(item, ontoPaneId: "pane-view-1", edge: nil)
        XCTAssertTrue(merged)
        XCTAssertTrue(treeVC.mediaStageController(for: "pane-media-1") === mediaVC)
        XCTAssertTrue(mediaVC.videoSurfaceView === originalSurface)
        XCTAssertTrue(mediaVC.videoBackend === originalBackend)
        XCTAssertEqual(mediaVC.backendOpenCount, 1, "Merge reorganization must NEVER reopen NativeVideoBackend")
    }

    // MARK: B04: Dual Simultaneous Real liberika Playback & Strict Audio Ownership Ordering

    func testDualSimultaneousNativePlaybackAndStrictAudioOwnershipOrdering() async throws {
        let mp4A = FileManager.default.temporaryDirectory.appendingPathComponent("trove-dual-a-\(UUID().uuidString).mp4")
        let mp4B = FileManager.default.temporaryDirectory.appendingPathComponent("trove-dual-b-\(UUID().uuidString).mp4")
        try await VideoFixture.write(to: mp4A)
        try await VideoFixture.write(to: mp4B)
        tempURLs.append(contentsOf: [mp4A, mp4B])

        let ws = makeSplitWorkspace(ratio: 0.35, mediaPaneCount: 2)
        let appDriver = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: ws))
        let host = try await UiHostController.open(appDriver: appDriver)
        self.host = host

        let treeVC = PaneTreeContainerViewController(host: host, layoutChrome: .zeroDividerNet)
        _ = try mountInWindow(treeVC, size: CGSize(width: 1100, height: 700))

        let stage1 = try XCTUnwrap(treeVC.mediaStageController(for: "pane-media-1"))
        let stage2 = try XCTUnwrap(treeVC.mediaStageController(for: "pane-media-2"))

        // Attach TWO real independent liberika backends playing simultaneously!
        try await stage1.attachLocalFileSession(url: mp4A, autoPlay: true)
        try await stage2.attachLocalFileSession(url: mp4B, autoPlay: true)
        XCTAssertNotNil(stage1.videoBackend)
        XCTAssertNotNil(stage2.videoBackend)
        XCTAssertFalse(stage1.videoBackend === stage2.videoBackend)

        try await eventually {
            stage1.videoBackend?.acknowledgedAudio?.muted == false
                && stage2.videoBackend?.acknowledgedAudio?.muted == true
        }
        XCTAssertEqual(stage2.videoBackend?.acknowledgedAudio?.volume, 0.75)

        // Transfer audio ownership from pane-media-1 -> pane-media-2:
        // STRICT invariant: mute_audio_pane(media-1) MUST execute strictly BEFORE apply_audio_state(media-2)!
        host.clearAudioEventLog()
        _ = await host.dispatchWorkspace(.activateAudioPane(tabId: "tab-main", paneId: "pane-media-2"))
        try await eventually {
            host.audioEventLog.count >= 2
                && stage1.currentSnapshot?.audioOwner == false && stage2.currentSnapshot?.audioOwner == true
                && stage1.videoBackend?.acknowledgedAudio?.muted == true
                && stage2.videoBackend?.acknowledgedAudio?.muted == false
        }

        XCTAssertEqual(host.audioEventLog[0], .muteAudioPane(paneId: "pane-media-1"))
        XCTAssertEqual(host.audioEventLog[1], .applyAudioState(paneId: "pane-media-2", volume: 0.75, effectiveMuted: false))
        XCTAssertTrue(stage1.effectiveMuted)
        XCTAssertFalse(stage2.effectiveMuted)

        // 3A-P1-3: Check the last audio update acknowledged by each presenter.
        let backend1 = try XCTUnwrap(stage1.videoBackend)
        let backend2 = try XCTUnwrap(stage2.videoBackend)
        let native1AfterTransfer = try XCTUnwrap(backend1.acknowledgedAudio)
        let native2AfterTransfer = try XCTUnwrap(backend2.acknowledgedAudio)
        XCTAssertTrue(native1AfterTransfer.muted, "Previous audio owner's liberika mute property must be true")
        XCTAssertFalse(native2AfterTransfer.muted, "New audio owner's liberika mute property must be false")
        XCTAssertEqual(native2AfterTransfer.volume, 0.75, accuracy: 0.02, "New audio owner's liberika volume must match 0.75")

        // Focusing a View pane must NEVER change audio ownership away from pane-media-2!
        _ = await host.dispatchWorkspace(.focusPane(tabId: "tab-main", paneId: "pane-view-1"))
        XCTAssertEqual(host.workspaceSnapshot?.activeAudioPaneId, "pane-media-2")

        // Manual user_muted precedence: muting pane-media-1 keeps it muted even after reclaiming audio ownership!
        _ = await host.dispatchMediaStage(paneId: "pane-media-1", .setUserMuted(muted: true))
        _ = await host.dispatchWorkspace(.setMediaUserMuted(tabId: "tab-main", paneId: "pane-media-1", muted: true))
        host.clearAudioEventLog()
        _ = await host.dispatchWorkspace(.activateAudioPane(tabId: "tab-main", paneId: "pane-media-1"))
        try await eventually {
            host.audioEventLog.count >= 2
                && stage1.currentSnapshot?.audioOwner == true && stage2.currentSnapshot?.audioOwner == false
                && backend2.acknowledgedAudio?.muted == true
                && backend1.acknowledgedAudio?.volume == Double(Float(0.8))
        }

        XCTAssertEqual(host.audioEventLog[0], .muteAudioPane(paneId: "pane-media-2"))
        XCTAssertEqual(host.audioEventLog[1], .applyAudioState(paneId: "pane-media-1", volume: 0.8, effectiveMuted: true))
        XCTAssertTrue(stage1.effectiveMuted, "Manual user_muted == true must always take precedence")

        let native2AfterReclaim = try XCTUnwrap(backend2.acknowledgedAudio)
        let native1AfterReclaim = try XCTUnwrap(backend1.acknowledgedAudio)
        XCTAssertTrue(native2AfterReclaim.muted, "Old audio owner pane-media-2 must be muted in liberika")
        XCTAssertTrue(native1AfterReclaim.muted, "Manual user_muted pane-media-1 must remain muted in liberika")

        let unmute = try XCTUnwrap(findView(withAccessibilityId: "trove.media.mute", in: stage1.view) as? UIButton)
        unmute.sendActions(for: .touchUpInside)
        try await eventually { stage1.currentSnapshot?.userMuted == false && !stage1.effectiveMuted && backend1.acknowledgedAudio?.muted == false }
        let unmuted = try XCTUnwrap(backend1.acknowledgedAudio)
        let other = try XCTUnwrap(backend2.acknowledgedAudio)
        XCTAssertFalse(unmuted.muted)
        XCTAssertTrue(other.muted)

        // Closing TWO simultaneous NativeVideoBackend instances MUST succeed cleanly with ZERO cleanup errors!
        let closeReport = await host.closeAll()
        self.host = nil
        XCTAssertTrue(closeReport.clean, "Dual simultaneous NativeVideoBackend close must have zero cleanup errors: \(closeReport.errors)")
        XCTAssertTrue(closeReport.errors.isEmpty)
        XCTAssertNil(stage1.videoBackend)
        XCTAssertNil(stage2.videoBackend)
    }

    // MARK: Keyboard Responder Chain, Text-Field Suppression & Cooperative Multi-Phase Close Drain

    func testKeyboardResponderChainTextFieldSuppressionAndCooperativeCloseDrain() async throws {
        let ws = makeSplitWorkspace(ratio: 0.35, mediaPaneCount: 1)
        let appDriver = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: ws))
        let host = try await UiHostController.open(appDriver: appDriver)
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
        let host = try await UiHostController.open(appDriver: appDriver)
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

    func testCloseReportEndsNativeWaitEvenWhenAnAcceptedAudioReceiptNeverReturns() async throws {
        try await checkInterruptedMediaClose(streamEndsFirst: false)
    }

    func testStateStreamTerminationEndsNativeWaitWhileDriverStillOwnsCleanup() async throws {
        try await checkInterruptedMediaClose(streamEndsFirst: true)
    }

    private func checkInterruptedMediaClose(streamEndsFirst: Bool) async throws {
        let app = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: makeSplitWorkspace(mediaPaneCount: 1)))
        let host = try await UiHostController.open(appDriver: app)
        self.host = host
        let paneId = "pane-media-1"
        let stage = MediaStageViewController(host: host, tabId: "tab-main", paneId: paneId)
        stage.loadViewIfNeeded()
        let driver = try XCTUnwrap(app.mediaDrivers.withLock { $0[paneId] })
        let receipt = ContractReturnBarrier()
        let driverCleanup = ContractReturnBarrier()
        defer {
            Task {
                await receipt.release()
                await driverCleanup.release()
            }
        }
        driver.withOwner {
            $0.receipts.loseNextResponse = true
            $0.receipts.pauseAfterAcceptance = { await receipt.hold() }
            $0.endStateStreamAfterAudio = streamEndsFirst
            $0.finishAfterAudio = {
                if streamEndsFirst { await driverCleanup.hold() }
            }
        }
        let result = LockedBox<UiCloseReport?>(nil)
        let close = Task { @MainActor in
            let report = await host.closeAll()
            result.withLock { $0 = report }
        }
        try await eventually { result.withLock { $0 != nil } }
        let report = try XCTUnwrap(result.withLock { $0 })
        XCTAssertFalse(report.clean)
        XCTAssertFalse(report.errors.isEmpty)
        if streamEndsFirst {
            XCTAssertTrue(report.errors.contains { $0.contains("stream ended") })
        }
        XCTAssertEqual(stage.acknowledgedClosePhases, ["stop_audio"])
        XCTAssertEqual(driver.withOwner { $0.receipts.lostResponses }, 1)
        XCTAssertEqual(driver.withOwner { $0.closeCalls }, 1)
        let repeated = await host.closeAll()
        XCTAssertEqual(repeated.errors, report.errors)
        await close.value
        await receipt.release()
        await driverCleanup.release()
        try await eventually { driver.withOwner { $0.receipts.accepted.isEmpty } }
        XCTAssertNil(host.mediaStageSnapshot(for: paneId))
        XCTAssertEqual(driver.completedReplies, ["audio_stopped"])
        self.host = nil
    }

    func testRetireNativeMediaAndUnacknowledgedBackendCloseProtocol() async throws {
        let ws = makeSplitWorkspace(ratio: 0.35, mediaPaneCount: 1)
        let appDriver = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: ws))
        let host = try await UiHostController.open(appDriver: appDriver)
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

        // 2. Simulate an unacknowledged native close end-to-end through MediaStageViewController -> host.closeAll():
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

    func testMediaStageMountedBeforeRustActivationDrainsOnQuit() async throws {
        let app = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: makeSplitWorkspace()))
        let host = try await UiHostController.open(appDriver: app, deferConnectionBootstrap: true)
        self.host = host
        let pane = "pane-media-1"
        app.pendingPane.withLock { $0 = pane }
        let stage = MediaStageViewController(host: host, tabId: "tab-main", paneId: pane)
        stage.loadViewIfNeeded()
        XCTAssertNil(host.mediaStageSnapshot(for: pane))
        var registeredAtFirstSnapshot: Bool?
        let token = host.observeMediaStage(paneId: pane) { [weak host] _ in
            if registeredAtFirstSnapshot == nil {
                registeredAtFirstSnapshot = host?.hasMediaStageDriver(paneId: pane)
            }
        }
        await host.reconcileAndSyncPanes()
        host.removeMediaStageObserver(paneId: pane, token: token)
        XCTAssertEqual(registeredAtFirstSnapshot, true,
                       "An already open first snapshot must be able to acquire its instance-bound reader")
        XCTAssertNotNil(host.mediaStageSnapshot(for: pane))
        let driver = try XCTUnwrap(app.mediaDrivers.withLock { $0[pane] })
        let report = await host.closeAll()
        self.host = nil
        XCTAssertTrue(report.clean, "\(report.errors)")
        XCTAssertEqual(stage.acknowledgedClosePhases, ["stop_audio", "release_surfaces", "await_backend_close"])
        XCTAssertEqual(driver.completedReplies, ["audio_stopped", "surfaces_released", "backend_closed"])
    }

    func testMediaQuitJoinsRetainedReportWhenWorkspaceFinishesStateStream() async throws {
        for acknowledged in [true, false] {
            let app = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: makeSplitWorkspace()))
            let host = try await UiHostController.open(appDriver: app)
            let pane = "pane-media-1"
            let stage = MediaStageViewController(host: host, tabId: "tab-main", paneId: pane)
            stage.loadViewIfNeeded()
            let driver = try XCTUnwrap(app.mediaDrivers.withLock { $0[pane] })
            driver.withOwner { $0.nativeHostAttached = true }
            driver.coalesceTerminalState()
            stage.simulateUnacknowledgedBackendCloseForTesting = !acknowledged
            host.retainMediaParticipantForRetirement(paneId: pane)
            var report: UiCloseReport?
            Task { @MainActor in report = await host.closeAll() }
            try await eventually { report != nil }
            XCTAssertEqual(try XCTUnwrap(report).clean, acknowledged)
            XCTAssertEqual(driver.completedReplies, ["audio_stopped", "surfaces_released", "backend_closed"])
        }
    }

    func testRevocationDuringReadDrainFinishesCloseWithoutRepublishingMedia() async throws {
        let app = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: makeSplitWorkspace()))
        let host = try await UiHostController.open(appDriver: app)
        let pane = "pane-media-1"
        let stage = MediaStageViewController(host: host, tabId: "tab-main", paneId: pane)
        stage.loadViewIfNeeded()
        let title = try XCTUnwrap(findView(withAccessibilityId: "trove.media.title", in: stage.view) as? UILabel)
        let driver = try XCTUnwrap(app.mediaDrivers.withLock { $0[pane] })
        driver.withOwner { $0.nativeHostAttached = true }
        let target = MediaOpenTarget(
            sessionId: "ws", queryGeneration: 1, rowId: "row", title: "Protected", workId: "work",
            artifactId: nil, bindingId: nil, fileId: "file", expectedHash: "hash", expectedSize: 2048,
            aliasOccurrence: nil, mediaKind: .video
        )
        _ = await host.dispatchMediaStage(paneId: pane, .openTarget(target: target))
        XCTAssertEqual(title.text, target.title)
        driver.deferReadDrain()

        // Keep both joins bounded, including on regression (tearDown would otherwise join the stalled close).
        var report: UiCloseReport?
        Task { @MainActor in report = await host.closeAll() }
        try await eventually {
            stage.currentSnapshot?.closePhase == .drainingReads
        }
        var revoked = false
        Task { @MainActor in
            await host.handleAuthorizationRevoked(reason: "Contract test")
            revoked = true
        }
        try await eventually { title.text == "Authorization Revoked" }
        XCTAssertNil(report)
        XCTAssertFalse(revoked)
        XCTAssertEqual(driver.withOwner { $0.closeCalls }, 1)
        XCTAssertNil(host.mediaStageSnapshot(for: pane))
        let volume = stage.appliedVolume
        var published = 0
        host.observeMediaStage(paneId: pane) { _ in published += 1 }

        try driver.finishReadDrain()
        try await eventually { report != nil && revoked }
        XCTAssertTrue(try XCTUnwrap(report).clean)
        XCTAssertEqual(driver.withOwner { $0.closeCalls }, 1)
        XCTAssertEqual(driver.completedReplies, ["audio_stopped", "surfaces_released", "backend_closed"])
        XCTAssertEqual(published, 0)
        XCTAssertEqual(stage.appliedVolume, volume)
        XCTAssertEqual(title.text, "Authorization Revoked")
        XCTAssertNil(stage.currentSnapshot)
        XCTAssertNil(host.mediaStageSnapshot(for: pane))
    }

    func testAuthorizationRevocationInvalidatesViewsInspectorsThumbnailsAndMedia() async throws {
        let ws = makeSplitWorkspace(ratio: 0.35, mediaPaneCount: 1)
        let viewSnap = ViewSnapshot(
            sessionId: "sess-view-1", viewId: "recent_imports", title: "Recent Imports",
            layout: .list, rows: [ViewRow(rowId: "r-1", workId: "w-1", title: "Protected Work")]
        )
        let viewDriver = ContractViewDriver(initial: viewSnap)
        let appDriver = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: ws), views: ["sess-view-1": viewDriver])
        let host = try await UiHostController.open(appDriver: appDriver)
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

    func testMediaDividerHitTestingAdjustmentAndDragCommitAtMinimumWidth() async throws {
        let driver = ContractWorkspaceDriver(initial: makeSplitWorkspace(ratio: 0.35))
        let host = try await UiHostController.open(appDriver: ContractAppDriver(workspace: driver))
        self.host = host

        // Keep the canvas fixed even if Catalyst resizes the test window.
        let root = UIViewController()
        _ = try mountInWindow(root, size: CGSize(width: 1000, height: 600))
        let tree = PaneTreeContainerViewController(host: host)
        root.addChild(tree)
        tree.view.frame = CGRect(x: 200, y: 0, width: 712, height: 600)
        root.view.addSubview(tree.view)
        tree.didMove(toParent: root)
        tree.view.layoutIfNeeded()

        let left = try XCTUnwrap(tree.paneController(for: "pane-view-1")?.viewIfLoaded?.superview)
        let right = try XCTUnwrap(tree.paneController(for: "pane-media-1")?.viewIfLoaded?.superview)
        let handle = try XCTUnwrap(tree.dividerHandleView(for: "split-root"))
        XCTAssertEqual(left.frame.width, 300)
        XCTAssertEqual(right.frame.width, 411)
        XCTAssertTrue(handle.gestureRecognizers?.contains { $0 is UIPanGestureRecognizer } == true)
        for offset: CGFloat in [-0.5, 0, 0.5] {
            let point = handle.convert(CGPoint(x: handle.bounds.midX + offset, y: handle.bounds.midY), to: root.view)
            XCTAssertTrue(root.view.hitTest(point, with: nil) === handle)
        }

        // Probe the closest edge of a control on either side of the eight-point handle.
        for pane in [left, right] {
            let button = UIButton(type: .system)
            button.frame = CGRect(x: pane === left ? pane.bounds.width - 28 : 4, y: 20, width: 24, height: 24)
            pane.addSubview(button)
            let point = button.convert(CGPoint(x: pane === left ? 23.5 : 0.5, y: 12), to: root.view)
            XCTAssertTrue(root.view.hitTest(point, with: nil) === button)
        }

        XCTAssertTrue(handle.isAccessibilityElement)
        XCTAssertTrue(handle.accessibilityTraits.contains(.adjustable))
        let initialValue = try XCTUnwrap(handle.accessibilityValue)
        handle.accessibilityIncrement()
        try await eventually { left.frame.width > 300 && right.frame.width < 411 }
        XCTAssertNotEqual(handle.accessibilityValue, initialValue)
        handle.accessibilityDecrement()
        try await eventually { left.frame.width <= 301 && right.frame.width >= 410 }
        XCTAssertEqual(driver.resizeCommits, [true, true])

        handle.updatePan(.changed, locationInCanvas: CGPoint(x: 320, y: 300))
        try await eventually { left.frame.width == 320 && right.frame.width == 391 }
        XCTAssertEqual(driver.resizeCommits, [true, true, false])
        XCTAssertTrue(tree.dividerHandleView(for: "split-root") === handle)
        handle.updatePan(.ended, locationInCanvas: CGPoint(x: 340, y: 300))
        try await eventually { left.frame.width == 340 && right.frame.width == 371 }
        XCTAssertEqual(driver.resizeCommits, [true, true, false, true])
    }

    func testDividerCancellationRestoresCommittedRatioAcrossRelayout() async throws {
        let driver = ContractWorkspaceDriver(initial: makeSplitWorkspace(ratio: 0.35))
        let host = try await UiHostController.open(appDriver: ContractAppDriver(workspace: driver))
        self.host = host
        let tree = PaneTreeContainerViewController(host: host, layoutChrome: .zeroDividerNet)
        let root = UIViewController()
        _ = try mountInWindow(root, size: CGSize(width: 1000, height: 600))
        root.addChild(tree)
        tree.view.frame = CGRect(x: 0, y: 0, width: 800, height: 600)
        root.view.addSubview(tree.view)
        tree.didMove(toParent: root)
        tree.view.layoutIfNeeded()

        let left = try XCTUnwrap(tree.paneController(for: "pane-view-1")?.viewIfLoaded?.superview)
        let handle = try XCTUnwrap(tree.dividerHandleView(for: "split-root"))
        XCTAssertEqual(left.frame.width, 300)
        handle.updatePan(.changed, locationInCanvas: CGPoint(x: 400, y: 300))
        try await eventually { left.frame.width == 400 }
        handle.updatePan(.cancelled, locationInCanvas: CGPoint(x: 430, y: 300))
        try await eventually { left.frame.width == 300 }
        XCTAssertEqual(driver.resizeCommits, [false, false])

        // The original 35% must survive cancellation, not the clamped 300/800.
        tree.view.frame.size.width = 1000
        tree.view.layoutIfNeeded()
        XCTAssertEqual(left.frame.width, 350)
        handle.updatePan(.changed, locationInCanvas: CGPoint(x: 420, y: 300))
        handle.updatePan(.ended, locationInCanvas: CGPoint(x: 480, y: 300))
        try await eventually { left.frame.width == 480 }
        XCTAssertEqual(driver.resizeCommits, [false, false, false, true])
    }

    func testNestedSplitDividerRatioAndHandleRetention() async throws {
        let ws = makeSplitWorkspace(ratio: 0.35, mediaPaneCount: 2)
        let appDriver = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: ws))
        let host = try await UiHostController.open(appDriver: appDriver)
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

    func testViewRowsPublishOnlyCompleteFramesUntilClose() async throws {
        let a = ViewRow(rowId: "a", workId: "a", title: "A")
        let b = ViewRow(rowId: "b", workId: "b", title: "B")
        let initial = ViewSnapshot(sessionId: "sess-view-1", viewId: "recent_imports", title: "Recent", rows: [a, b])
        let driver = ContractViewDriver(initial: initial)
        let app = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: makeSplitWorkspace()),
                                    views: [initial.sessionId: driver])
        let host = try await UiHostController.open(appDriver: app)
        self.host = host
        _ = try await host.ensureViewSession(sessionId: initial.sessionId, viewId: initial.viewId)
        var observations: [[ViewRow]] = []
        _ = host.observeView(sessionId: initial.sessionId) { observations.append($0.rows) }
        driver.emitRows(try driver.snapshot())
        let header = ViewSnapshot(sessionId: initial.sessionId, viewId: initial.viewId, title: "Recent", revision: 2)
        let envelope = contractEnvelope(instanceId: driver.instanceId, revision: 2, generation: 1, json: try UiJson.encode(header))
        let batch = UiRowBatch(column: nil, beforeCount: 2, afterCount: 1, runs: [
            UiRowRun(start: 1, count: 1, json: nil)
        ])
        driver.emitRows(envelope, base: 1, lists: [batch])
        driver.emitRows(envelope, base: 1, lists: [batch])
        try await eventually { host.viewSnapshot(for: initial.sessionId)?.rows == [b] }
        _ = await host.closeAll()
        driver.emitRows(contractEnvelope(instanceId: driver.instanceId, revision: 3, generation: 1, json: try UiJson.encode(initial)))
        XCTAssertEqual(observations, [[a, b], [b]])
    }

    func testThumbnailStartupFindsSilentWorkAndGapRecoversLostAcknowledgement() async throws {
        let app = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: makeSplitWorkspace()))
        let host = try await UiHostController.open(appDriver: app)
        self.host = host
        let driver = app.thumbnails
        let key = ThumbnailKey(fileHash: "thumb", derivationKind: .imagePreview, pixelTier: .medium)
        // No state or fact event between the initial snapshot and the first stream read.
        driver.withOwner { state in
            let release = state.receipts.issue(ThumbnailWork.releaseLease(leaseId: "old", key: key))
            state.pendingWork = [release]
            state.receipts.pendingRevision += 1
            state.receipts.rejectAcknowledgements = true
            state.revision += 1
        }
        try await eventually { driver.withOwner { $0.receipts.rejectedAcknowledgements > 0 } }
        XCTAssertEqual(driver.withOwner { $0.receipts.accepted.count }, 1)
        driver.withOwner { state in
            state.receipts.rejectAcknowledgements = false
            let release = state.receipts.issue(ThumbnailWork.releaseLease(leaseId: "next", key: key))
            state.pendingWork = [release]
            state.receipts.pendingRevision += 1
            state.revision += 1
        }
        driver.signalDeliveryGap()
        try await eventually { driver.withOwner { $0.receipts.acknowledgements == 2 } }
        XCTAssertEqual(driver.withOwner { $0.released }, ["old", "next"])
        XCTAssertTrue(driver.withOwner { $0.receipts.accepted.isEmpty && $0.pendingWork.isEmpty })
        XCTAssertGreaterThanOrEqual(driver.withOwner { $0.receipts.reconciliations }, 2)
    }

    func testThumbnailReconcileDoesNotAcknowledgeUnknownLocalOwnership() async throws {
        let app = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: makeSplitWorkspace()))
        let driver = app.thumbnails
        let id = driver.withOwner { state in
            let task = HostTask(sessionId: state.receipts.session, generation: 1, taskId: 54)
            state.receipts.accepted[task] = .object(["kind": .string("decoded")])
            return task
        }
        let host = try await UiHostController.open(appDriver: app)
        self.host = host
        try await eventually { host.lastErrorMessage == "Thumbnail ownership requires reconciliation" }
        XCTAssertGreaterThan(driver.withOwner { $0.receipts.reconciliations }, 0)
        XCTAssertEqual(try driver.workDisposition(task: id.native), .accepted)
        XCTAssertEqual(driver.withOwner { $0.receipts.acknowledgements }, 0)
    }

    func testThumbnailViewportTracksLastScrollInGalleryAndList() async throws {
        let rows = (0..<120).map { i in
            ViewRow(
                rowId: "row-\(i)", workId: "work-\(i)", title: "Photo \(i)",
                mediaRef: MediaRef(
                    fileId: "file-\(i)", expectedHash: "hash-\(i)", expectedSize: 16,
                    mediaType: "image/png", mediaKind: .image, width: 2, height: 2, durationMs: nil
                )
            )
        }
        let snapshot = ViewSnapshot(
            sessionId: "sess-view-1", viewId: "native", title: "Photos", layout: .gallery, rows: rows
        )
        let workspace = makeSplitWorkspace(viewContext: ViewPaneContext(viewId: "native", layout: .gallery))
        let host = try await UiHostController.open(appDriver: ContractAppDriver(
            workspace: ContractWorkspaceDriver(initial: workspace), views: [snapshot.sessionId: ContractViewDriver(initial: snapshot)]
        ))
        self.host = host
        let context = try XCTUnwrap(CGContext(
            data: nil, width: 2, height: 2, bitsPerComponent: 8, bytesPerRow: 8,
            space: CGColorSpaceCreateDeviceRGB(), bitmapInfo: CGImageAlphaInfo.premultipliedLast.rawValue
        ))
        let image = try XCTUnwrap(context.makeImage())
        host.thumbnailDecoder = { _ in (image, 16) }
        let pane = ViewPaneViewController(
            host: host, tabId: "tab-main", paneId: "pane-view-1", sessionId: snapshot.sessionId, viewId: "native"
        )
        _ = try mountInWindow(pane, size: CGSize(width: 900, height: 560))
        await pane.firstPageTask?.value
        for layout in [ViewLayout.gallery, .list] {
            if layout == .list {
                _ = await host.dispatchView(sessionId: snapshot.sessionId, .setLayout(layout: layout))
            }
            try await eventually { pane.currentSnapshot?.layout == layout }
            let grid = layout == .gallery ? pane.galleryGridCollectionView : pane.compactListCollectionView
            pane.view.layoutIfNeeded()
            grid.layoutIfNeeded()
            let height = grid.bounds.height
            XCTAssertGreaterThan(height, 0)
            XCTAssertGreaterThan(grid.contentSize.height, 3 * height)
            for stops: [CGFloat] in [[0], [1.5], [2, 1, 2.5, 0.25], [0]] {
                for stop in stops {
                    grid.setContentOffset(CGPoint(x: 0, y: stop * height), animated: false)
                    grid.layoutIfNeeded()
                }
                let keys = Set(grid.visibleCells.compactMap { cell in
                    (cell as? GalleryTileCell)?.currentThumbnailKey ?? (cell as? CompactListRowCell)?.currentThumbnailKey
                })
                XCTAssertFalse(keys.isEmpty)
                // No extra scroll notification after landing on the final viewport.
                try await eventually { Set(host.thumbnailSnapshot?.visibleKeys ?? []) == keys }
            }
        }
    }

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
        let host = try await UiHostController.open(appDriver: appDriver)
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
            return try await UiHostController.open(appDriver: appDriver, launchConfiguration: cfg)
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
        let host = try await UiHostController.open(appDriver: ContractAppDriver(workspace: ContractWorkspaceDriver(initial: ws), views: ["sess-sec": viewDriver]))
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
        let host = try await UiHostController.open(appDriver: ContractAppDriver(workspace: ContractWorkspaceDriver(initial: ws), views: ["sess-page": viewDriver]))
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
        let host = try await UiHostController.open(appDriver: ContractAppDriver(workspace: ContractWorkspaceDriver(initial: ws), views: ["sess-col-inc": viewDriver]))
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

    func testColumnModeReplacesSameNamedDirectoryButPreservesPagedColumn() async throws {
        let siblings = ["a", "b"].map {
            ViewRow(rowId: $0, binding: RowBinding(isDirectory: true), title: "Café")
        }
        func snapshot(selection: String, key: JSONValue, count: Int) -> ViewSnapshot {
            let rows = (0..<count).map { ViewRow(rowId: "\(selection)-\($0)", title: "File \($0)") }
            let parent = ColumnState(columnIndex: 0, title: "Root", rows: siblings, selection: selection)
            let child = ColumnState(
                columnIndex: 1, title: "Café", path: ["Café"], directoryKey: key,
                rows: rows, residentPageCount: count / 40
            )
            return ViewSnapshot(
                sessionId: "sess-view-1", viewId: "recent_imports", title: "Folders",
                sourceKind: .directory, layout: .column,
                columnNavigator: ColumnNavigatorSnapshot(
                    breadcrumbCollapsedAncestors: [], visibleColumnIndices: [0, 1],
                    columns: [parent, child], inspectorFile: nil
                )
            )
        }

        let first = snapshot(selection: "a", key: .object(["view": .string("native"), "node": .string("a")]), count: 40)
        let driver = ContractViewDriver(initial: first)
        let pane = try await mountPagedList(driver)
        let parent = try XCTUnwrap(pane.columnView(at: 0))
        let child = try XCTUnwrap(pane.columnView(at: 1))
        let table = try XCTUnwrap(pane.columnTableView(at: 1))
        table.layoutIfNeeded()
        table.setContentOffset(CGPoint(x: 0, y: 240), animated: false)

        try driver.pushCustomSnapshot { _ in
            snapshot(selection: "a", key: .object(["node": .string("a"), "view": .string("native")]), count: 80)
        }
        try await eventually { pane.currentSnapshot?.columnNavigator?.columns.last?.rows.count == 80 }
        XCTAssertTrue(pane.columnView(at: 1) === child)
        XCTAssertEqual(table.contentOffset.y, 240, accuracy: 1)

        try driver.pushCustomSnapshot { _ in
            snapshot(selection: "b", key: .object(["view": .string("native"), "node": .string("b")]), count: 40)
        }
        try await eventually { pane.currentSnapshot?.columnNavigator?.columns.first?.selection == "b" }
        XCTAssertTrue(pane.columnView(at: 0) === parent)
        XCTAssertFalse(pane.columnView(at: 1) === child)
        let replacement = try XCTUnwrap(pane.columnTableView(at: 1))
        XCTAssertEqual(replacement.contentOffset.y, 0, accuracy: 1)

        // Leaving search in the other Café must not restore this directory's fallback offset.
        pane.view.layoutIfNeeded()
        replacement.setContentOffset(CGPoint(x: 0, y: 160), animated: false)
        XCTAssertEqual(replacement.contentOffset.y, 160, accuracy: 1)
        try driver.pushCustomSnapshot { old in
            ViewSnapshot(
                sessionId: old.sessionId, viewId: old.viewId, title: old.title,
                sourceKind: .directory, layout: .column, search: SearchUiState(isActive: true, queryText: "File")
            )
        }
        try await eventually { pane.currentSnapshot?.search.isActive == true }
        try driver.pushCustomSnapshot { _ in first }
        try await eventually { pane.currentSnapshot?.columnNavigator?.columns.first?.selection == "a" }
        let restored = try XCTUnwrap(pane.columnTableView(at: 1))
        XCTAssertEqual(restored.contentOffset.y, 0, accuracy: 1)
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
        let host = try await UiHostController.open(appDriver: appDriver)
        self.host = host

        let root = WorkspaceRootViewController(host: host, layoutChrome: .zeroDividerNet)
        _ = try mountInWindow(root, size: CGSize(width: 1024, height: 640))
        try await eventually {
            root.paneTreeController.viewPaneController(for: "pane-rand-a")?.currentSnapshot?.rows.first?.rowId == "r-1"
                && root.paneTreeController.viewPaneController(for: "pane-rand-b")?.currentSnapshot?.rows.first?.rowId == "r-1"
        }
        let vpA = try XCTUnwrap(root.paneTreeController.viewPaneController(for: "pane-rand-a"))
        let vpB = try XCTUnwrap(root.paneTreeController.viewPaneController(for: "pane-rand-b"))

        // Wait for persisted media binding restore, then start playback to prove Re-Randomize preserves active playback!
        try await eventually { host.mediaStageSnapshot(for: "pane-media-keep")?.currentTarget != nil }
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

        let host = try await UiHostController.open(appDriver: appDriver)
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

        let host = try await UiHostController.open(appDriver: appDriver)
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
        let restartedHost = try await UiHostController.open(appDriver: restartedApp)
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
        let host = try await UiHostController.open(appDriver: appDriver)
        self.host = host

        let root = WorkspaceRootViewController(host: host, layoutChrome: .zeroDividerNet)
        _ = try mountInWindow(root, size: CGSize(width: 1100, height: 640))

        // A tab can change selection without any diffable item identity changing.
        let sidebar = try XCTUnwrap(root.sidebarController.view)
        func showsSelection(_ selected: String, over other: String) -> Bool {
            sidebar.layoutIfNeeded()
            guard let first = findView(withAccessibilityId: "trove.sidebar.tab." + selected, in: sidebar) as? UICollectionViewCell,
                  let second = findView(withAccessibilityId: "trove.sidebar.tab." + other, in: sidebar) as? UICollectionViewCell
            else { return false }
            return first.contentView.backgroundColor != .clear && second.contentView.backgroundColor == .clear
        }
        try await eventually { showsSelection("tab-a", over: "tab-b") }
        _ = await host.dispatchWorkspace(.selectTab(tabId: "tab-b"))
        try await eventually { showsSelection("tab-b", over: "tab-a") }
        _ = await host.dispatchWorkspace(.selectTab(tabId: "tab-a"))
        try await eventually { showsSelection("tab-a", over: "tab-b") }

        let rawItem = UIDragItem(itemProvider: NSItemProvider())
        rawItem.localObject = SidebarViewController.Item.tab(tabId: "tab-b", pinState: .normal)
        let rawDropped = await root.paneTreeController.handleDragItemDrop(rawItem, ontoPaneId: "pane-a", edge: .right)
        XCTAssertFalse(rawDropped)
        XCTAssertEqual(host.workspaceSnapshot?.tabs["tab-a"]?.root.collectPanes().count, 1)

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
        let host = try await UiHostController.open(appDriver: appDriver)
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

        // P0-2 error surfacing assertion: switching to an unreachable execution node MUST surface attachment failure explicitly!
        sheet2.managementPairingField.text = "pair-remote-unreachable"
        appDriver.nextManagementAttachError.withLock { $0 = UiError(code: .unavailable, message: "Paired execution node unreachable") }
        let failedApply = await sheet2.applyChanges()
        XCTAssertFalse(failedApply, "P0-2: applyChanges must return false when attachment fails")
        XCTAssertTrue(sheet2.lastApplyErrorMessage?.contains("Paired execution node unreachable") == true)
        XCTAssertTrue(sheet2.statusFeedbackLabel.text?.contains("Paired execution node unreachable") == true)
        appDriver.nextManagementAttachError.withLock { $0 = nil }

        // Restore reachable pairing & re-apply so activeSpy is live again before verifying disable-and-detach!
        sheet2.managementPairingField.text = "pair-remote-01"
        let recoveredApply = await sheet2.applyChanges()
        XCTAssertTrue(recoveredApply)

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
        let mockHost = try await UiHostController.open(appDriver: mockApp)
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
        XCTAssertNil(firstHost.lastErrorMessage)
        XCTAssertFalse(firstHost.viewsCatalog.builtin.isEmpty)
        XCTAssertTrue(firstHost.viewsCatalog.persisted.isEmpty)
        let close1 = await firstHost.closeAll()
        XCTAssertTrue(close1.clean, "First bootstrap host must close cleanly: \(close1.errors)")

        // Now `library.sqlite` exists -> resolveBootstrapMode MUST select `.openExisting` and reopen cleanly!
        XCTAssertEqual(UiHostController.resolveBootstrapMode(configuration: freshConfig), .openExisting(root: libraryRoot))
        let reopenedHost = try await UiHostController.openDefaultOrConfigured(configuration: freshConfig)
        try await eventually {
            reopenedHost.connectionSnapshot != nil && reopenedHost.connectionSnapshot?.phase != .connecting
        }
        XCTAssertNil(reopenedHost.lastErrorMessage)
        XCTAssertFalse(reopenedHost.viewsCatalog.builtin.isEmpty)
        XCTAssertTrue(reopenedHost.viewsCatalog.persisted.isEmpty)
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
        let host = try await UiHostController.open(appDriver: ContractAppDriver(workspace: ContractWorkspaceDriver(initial: ws), views: ["sess-rev": viewDriver]))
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

        let host = try await UiHostController.open(appDriver: appDriver)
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
        let timeline = try XCTUnwrap(findView(withAccessibilityId: "trove.video-seek", in: mediaVC.view) as? MediaSeekSlider)
        let volume = try XCTUnwrap(findView(withAccessibilityId: "trove.media.volume", in: mediaVC.view) as? UISlider)
        XCTAssertEqual(mediaVC.overrideUserInterfaceStyle, .dark)
        XCTAssertFalse(volume.isContinuous)
        XCTAssertFalse(timeline.isHidden)
        XCTAssertFalse(volume.isHidden)
        XCTAssertFalse(timeline.isContinuous)
        // ← steps backward to member #1 (`f-img-2`), proving full multi-member sequence is active!
        mediaVC.performNavigatePrevItem()
        try await eventually { mediaVC.currentSnapshot?.currentTarget?.fileId == "f-img-2" }

        XCTAssertTrue(timeline.isHidden)
        XCTAssertFalse(timeline.isEnabled)
        XCTAssertTrue(volume.isHidden)
        XCTAssertFalse(try XCTUnwrap(findView(withAccessibilityId: "trove.media.prev-item", in: mediaVC.view)).isHidden)

        // 2. P1-8: Concurrent `ensureViewSession` calls for the same sessionId MUST coalesce to ONE open!
        appDriver.openViewDelayMs.withLock { $0 = 40 }
        let coalesceTab = WorkspaceTab(
            tabId: "tab-coalesce-1", title: "Coalesce", pinState: .unpinned,
            kind: .independent(viewId: "recent_imports"),
            root: .leaf(Pane(paneId: "pane-coalesce-1", kind: .view(ViewPaneState(
                sessionId: "sess-coalesce-1",
                context: ViewPaneContext(viewId: "recent_imports", layout: .list)
            ))))
        )
        let wsCoalesce = WorkspaceSnapshot(
            workspaceId: "ws-coalesce", activeTabId: "tab-coalesce-1", activeFixedEntry: nil,
            focusedPaneId: "pane-coalesce-1", activeAudioPaneId: nil,
            iconOnlyTabs: [], normalTabs: ["tab-coalesce-1"], unpinnedTabs: [], fixedBottom: [],
            tabs: ["tab-coalesce-1": coalesceTab], closed: false
        )
        let coalesceApp = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: wsCoalesce))
        coalesceApp.openViewDelayMs.withLock { $0 = 40 }
        let coalesceHost = try await UiHostController.open(appDriver: coalesceApp, deferConnectionBootstrap: true)
        async let openA = coalesceHost.ensureViewSession(sessionId: "sess-coalesce-1", viewId: "recent_imports")
        async let openB = coalesceHost.ensureViewSession(sessionId: "sess-coalesce-1", viewId: "recent_imports")
        let (snapA, snapB) = try await (openA, openB)
        XCTAssertNotNil(snapA)
        XCTAssertEqual(snapA?.sessionId, snapB?.sessionId)
        XCTAssertEqual(coalesceApp.openViewCallCountBySession.withLock { $0["sess-coalesce-1"] }, 1,
                       "P1-8: Concurrent ensureViewSession calls for the same sessionId MUST coalesce to a single attach")
        _ = await coalesceHost.closeAll()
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

        let host = try await UiHostController.open(appDriver: appDriver)
        self.host = host
        let tree = PaneTreeContainerViewController(host: host, layoutChrome: .zeroDividerNet)
        _ = try mountInWindow(tree, size: CGSize(width: 960, height: 600))
        let mediaVC = try XCTUnwrap(tree.mediaStageController(for: "pane-p1-6"))
        let stageDriver = try XCTUnwrap(appDriver.mediaDrivers.withLock { $0["pane-p1-6"] })

        // 1. P1-6 / B05 / S3A P1-5: Restore dispatches `restore_target(83_000)` (NEVER explicit user `.seek`).
        //    While async media open is STILL pending (`activeMediaGeneration == nil`), `pendingInitialSeekMs`
        //    stays armed, zero explicit seeks fire, and workspace position MUST stay 83_000 (NOT 0)!
        try await eventually { mediaVC.currentSnapshot?.currentTarget?.fileId == "f-movie-1" }
        try await Task.sleep(for: .milliseconds(50))
        XCTAssertEqual(stageDriver.restoreTargetPositions, [83_000], "B05: restore MUST use RestoreTarget(83_000)")
        XCTAssertEqual(mediaVC.pendingInitialSeekMs, 83_000, "P1-6: pendingInitialSeekMs must stay armed until real playback settles")
        XCTAssertTrue(stageDriver.seekTargets.isEmpty, "B05: restore MUST NOT dispatch explicit user seek")
        XCTAssertEqual(
            host.workspaceSnapshot?.tabs["tab-p1-6"]?.root.findPane("pane-p1-6")?.mediaState?.positionMs,
            83_000,
            "P1-6: persisted 01:23 position MUST NOT be overwritten with 0 while open is in flight"
        )

        // Complete async media open -> S3A P1-5: `pendingInitialSeekMs` STILL stays armed across SeekCompleted
        // until the REAL player observes 83_000 ms and invokes `restorePositionSettled`!
        try stageDriver.completeDeferredMediaOpen()
        try await eventually { mediaVC.currentSnapshot?.activeMediaGeneration != nil }
        XCTAssertEqual(mediaVC.pendingInitialSeekMs, 83_000, "S3A P1-5: pendingInitialSeekMs must NOT clear on snapshot arrival before real player settles")
        let genAfterOpen = try XCTUnwrap(mediaVC.currentSnapshot?.mediaGeneration)

        // Transient 0ms observation from player before seek settles -> ignored, 83_000 preserved!
        await mediaVC.processPlaybackObservation(
            mediaGeneration: genAfterOpen, expectedFileId: "f-movie-1",
            positionMs: 0, durationMs: 120_000, isPlaying: false
        )
        XCTAssertEqual(mediaVC.pendingInitialSeekMs, 83_000)
        XCTAssertEqual(host.workspaceSnapshot?.tabs["tab-p1-6"]?.root.findPane("pane-p1-6")?.mediaState?.positionMs, 83_000)

        // Real player reaches 83_000 ms -> calls `restorePositionSettled`, disarms pendingInitialSeekMs cleanly!
        await mediaVC.processPlaybackObservation(
            mediaGeneration: genAfterOpen, expectedFileId: "f-movie-1",
            positionMs: 83_000, durationMs: 120_000, isPlaying: false
        )
        try await eventually {
            mediaVC.currentSnapshot?.positionMs == 83_000
                && mediaVC.pendingInitialSeekMs == nil
                && mediaVC.currentSnapshot?.restorePendingPositionMs == nil
                && host.workspaceSnapshot?.tabs["tab-p1-6"]?.root.findPane("pane-p1-6")?.mediaState?.positionMs == 83_000
        }
        XCTAssertEqual(stageDriver.restoreSettledCalls.last?.positionMs, 83_000)
        XCTAssertTrue(stageDriver.seekTargets.isEmpty)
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

    private func checkInterruptedResolution(
        _ interrupt: @escaping @MainActor @Sendable (UiHostController) async -> Void
    ) async throws {
        let app = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: makeSplitWorkspace()))
        let host = try await UiHostController.open(appDriver: app)
        self.host = host
        host.onReconnectLocalService = { XCTFail("Reconnect requires confirmation") }
        XCTAssertTrue(host.canReconnectLocalService)
        app.closedLibraryPendingPane.withLock { $0 = "pane-next" }
        app.beforeClosedResolution.withLock { hook in
            hook = { await interrupt(host) }
        }
        _ = await host.dispatchWorkspace(.addViewTab(
            tabId: "next", viewId: "imported-file", title: "Next", layout: .list, select: true
        ))
        _ = await host.reconcileCoordinatorPanes()
        XCTAssertNil(app.beforeClosedResolution.withLock { $0 })
        XCTAssertFalse(app.connection.receivedIntentKinds.contains("disconnect"))
        XCTAssertNil(host.lastErrorMessage)
    }

    func testRetiredPaneResolutionCannotDisconnectRemainingSplit() async throws {
        try await checkInterruptedResolution { host in
            _ = await host.dispatchWorkspace(.closeTab(tabId: "next"))
        }
        XCTAssertEqual(host?.workspaceSnapshot?.activeTabId, "tab-main")
        XCTAssertEqual(host?.connectionSnapshot?.phase, .connected)
        XCTAssertNotNil(host?.viewSnapshot(for: "sess-view-1"))
    }

    func testRevocationDuringResolutionDoesNotOfferReconnect() async throws {
        try await checkInterruptedResolution { host in
            await host.handleAuthorizationRevoked(reason: "Revoked")
        }
        XCTAssertTrue(host?.isAuthorizationRevoked == true)
        XCTAssertFalse(host?.canReconnectLocalService == true)
    }

    func testOldWorkspaceLayoutDuringReconnectDrainDoesNotPresentClosedAlerts() async throws {
        let workspace = ContractWorkspaceDriver(initial: makeSplitWorkspace())
        let app = ContractAppDriver(workspace: workspace)
        let host = try await UiHostController.open(appDriver: app)
        self.host = host
        host.onReconnectLocalService = { XCTFail("No automatic reconnect") }
        _ = await host.dispatchConnection(.disconnect(reason: "Local library unavailable"))
        XCTAssertTrue(host.canReconnectLocalService)
        XCTAssertNotNil(host.computeWorkspaceLayout(width: 1200, height: 800))
        let alerts = LockedBox<[String]>([])
        host.onErrorPresented = { message in alerts.withLock { $0.append(message) } }
        let auxiliary = SpyAuxiliaryLibraryHandle(firstError: "flush interrupted")
        host.registerAuxiliaryCloseableLibrariesForTesting(remoteSync: auxiliary)

        // Rust revokes publishers before the coordinator returns its final drain report.
        // The scene keeps the previous root mounted throughout this interval.
        workspace.afterWorkspaceRevoked.withLock { hook in
            hook = {
                XCTAssertFalse(host.isClosed)
                for _ in 0..<4 {
                    XCTAssertNil(host.computeWorkspaceLayout(width: 1200, height: 800))
                }
                host.presentExternalError(UiError(code: .permissionDenied, message: "Access revoked"))
            }
        }
        let report = await host.closeAll()
        XCTAssertEqual(alerts.withLock { $0 }, ["Access revoked"])
        XCTAssertTrue(auxiliary.isClosed)
        XCTAssertFalse(report.clean)
        XCTAssertTrue(report.errors.contains("remoteSyncLibrary: flush interrupted"))
    }

    func testShutdownDuringResolutionDoesNotOfferReconnect() async throws {
        try await checkInterruptedResolution { host in
            _ = await host.closeAll()
        }
        XCTAssertTrue(host?.isClosed == true)
        XCTAssertFalse(host?.canReconnectLocalService == true)
    }

    func testClosedViewSessionAndRetryableReadKeepLocalLibraryConnected() async throws {
        let driver = ContractViewDriver(initial: ViewSnapshot(
            sessionId: "sess-view-1", viewId: "recent_imports", title: "Recent"
        ))
        let app = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: makeSplitWorkspace()),
                                    views: ["sess-view-1": driver])
        let host = try await UiHostController.open(appDriver: app)
        self.host = host
        host.onReconnectLocalService = { XCTFail("Reconnect requires confirmation") }
        let pane = ViewPaneViewController(
            host: host, tabId: "tab-main", paneId: "pane-view-1", sessionId: "sess-view-1", viewId: "recent_imports"
        )
        pane.loadViewIfNeeded()
        await pane.firstPageTask?.value
        try driver.pushCustomSnapshot { _ in
            ViewSnapshot(sessionId: "sess-view-1", viewId: "recent_imports", title: "Recent",
                         generation: 2, phase: .error(UiError(code: .unavailable, message: "Closed", retryable: true)))
        }
        try await eventually { pane.currentSnapshot?.generation == 2 }
        let retry = try XCTUnwrap(findView(withAccessibilityId: "trove.view.phase-retry", in: pane.view) as? UIButton)
        XCTAssertFalse(retry.isHidden)
        try driver.pushCustomSnapshot { _ in
            ViewSnapshot(sessionId: "sess-view-1", viewId: "recent_imports", title: "Recent", generation: 3, phase: .closed)
        }
        try await eventually { pane.currentSnapshot?.phase == .closed }
        XCTAssertTrue(retry.isHidden)
        XCTAssertEqual(host.connectionSnapshot?.phase, .connected)
        XCTAssertFalse(app.connection.receivedIntentKinds.contains("disconnect"))
    }

    func testClosedLocalLibraryDuringViewResolutionOffersReconnectWithoutRetryingPane() async throws {
        let directory = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        tempURLs.append(directory)
        let config = TroveLaunchConfiguration(
            platformSock: "/test/platform.sock", managementSock: "/test/management.sock",
            storeDir: directory.path, hasExplicitTarget: true
        )
        let app = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: makeSplitWorkspace()))
        let host = try await UiHostController.open(appDriver: app, launchConfiguration: config)
        self.host = host
        let scene = TroveSceneDelegate()
        scene.window = try mountInWindow(UIViewController(), size: CGSize(width: 1200, height: 800))
        scene.attachHostController(host)
        let root = try XCTUnwrap(scene.workspaceRootController)
        root.view.layoutIfNeeded()
        let tree = root.paneTreeController
        let cached = try XCTUnwrap(tree.viewPaneController(for: "pane-view-1"))
        await cached.firstPageTask?.value
        try await eventually { host.connectionSnapshot?.phase == .connected }
        let rows = try XCTUnwrap(cached.currentSnapshot?.rows.map(\.rowId))
        XCTAssertFalse(rows.isEmpty)

        app.closedLibraryPendingPane.withLock { $0 = "pane-imported-file" }
        _ = await host.dispatchWorkspace(.addViewTab(
            tabId: "imported-file", viewId: "imported-file", title: "Imported Files", layout: .list, select: true
        ))
        try await eventually { tree.viewPaneController(for: "pane-imported-file")?.isViewLoaded == true }
        let pane = try XCTUnwrap(tree.viewPaneController(for: "pane-imported-file"))
        await pane.firstPageTask?.value
        XCTAssertNil(pane.currentSnapshot)
        XCTAssertNil(root.presentedViewController, "A raw coordinator failure must not block Connection Settings")
        let retry = try XCTUnwrap(findView(withAccessibilityId: "trove.view.phase-retry", in: pane.view) as? UIButton)
        XCTAssertTrue(retry.isHidden)
        try await eventually {
            host.connectionSnapshot?.phase == .offline &&
                root.sidebarController.targetStatusButton.accessibilityValue?.contains("Offline") == true
        }
        XCTAssertTrue(pane.visiblePhaseBannerText?.contains("Connection Settings") == true)
        XCTAssertEqual(app.connection.receivedIntentKinds.filter { $0 == "disconnect" }.count, 1)
        XCTAssertTrue(cached === tree.viewPaneController(for: "pane-view-1"))
        XCTAssertEqual(cached.currentSnapshot?.rows.map(\.rowId), rows)
        XCTAssertTrue(pane.connectionStatusBadgeLabel.accessibilityActivate())
        try await eventually {
            root.presentedViewController?.transitionCoordinator == nil && root.activeTargetConfigController?.viewIfLoaded?.window != nil
        }
        let settings = try XCTUnwrap(root.activeTargetConfigController)
        let reconnect = try XCTUnwrap(settings.syncNowButton.superview?.subviews.first {
            $0.accessibilityIdentifier == "trove.target-config.reconnect-local"
        } as? UIButton)
        reconnect.sendActions(for: .primaryActionTriggered)
        try await eventually { settings.presentedViewController is UIAlertController }
        XCTAssertFalse(host.isClosed)
        root.dismiss(animated: false)
    }

    func testClosedQueryOpensConnectionSettingsFromBothWorkspaceControls() async throws {
        let directory = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        tempURLs.append(directory)
        let config = TroveLaunchConfiguration(
            platformSock: "/test/platform.sock", managementSock: "/test/management.sock",
            storeDir: directory.path, readOnlyCeiling: true, hasExplicitTarget: true
        )
        let failed = ViewSnapshot(
            sessionId: "sess-view-1", viewId: "recent_imports", title: "Recent",
            phase: .error(UiError(code: .closed, message: "library session closed"))
        )
        let app = ContractAppDriver(
            workspace: ContractWorkspaceDriver(initial: makeSplitWorkspace(ratio: 0.65)),
            views: ["sess-view-1": ContractViewDriver(initial: failed)]
        )
        let host = try await UiHostController.open(appDriver: app, launchConfiguration: config)
        self.host = host
        let scene = TroveSceneDelegate()
        scene.window = try mountInWindow(UIViewController(), size: CGSize(width: 1200, height: 800))
        scene.attachHostController(host)
        let root = try XCTUnwrap(scene.workspaceRootController)
        root.view.layoutIfNeeded()
        try await eventually {
            host.connectionSnapshot?.phase == .offline
                && root.sidebarController.targetStatusButton.accessibilityValue?.contains("Offline") == true
        }
        XCTAssertTrue(app.connection.receivedIntentKinds.contains("disconnect"))
        XCTAssertTrue(root.keyCommands?.contains { $0.input == "," && $0.modifierFlags == .command } == true)
        let pane = try XCTUnwrap(root.paneTreeController.viewPaneController(for: "pane-view-1"))
        XCTAssertEqual(pane.visiblePhaseBannerText, "Library disconnected. Reconnect in Connection Settings.")
        let retry = try XCTUnwrap(findView(withAccessibilityId: "trove.view.phase-retry", in: pane.view) as? UIButton)
        XCTAssertTrue(retry.isHidden)
        XCTAssertTrue(pane.connectionStatusBadgeLabel.accessibilityActivate())
        try await eventually {
            root.presentedViewController?.transitionCoordinator == nil && root.activeTargetConfigController?.viewIfLoaded?.window != nil
        }
        let first = try XCTUnwrap(root.activeTargetConfigController)
        XCTAssertTrue(first.navigationController === root.presentedViewController)
        root.dismiss(animated: false)
        try await eventually { root.presentedViewController == nil }
        root.sidebarController.targetStatusButton.sendActions(for: .touchUpInside)
        try await eventually {
            root.presentedViewController?.transitionCoordinator == nil && root.activeTargetConfigController?.viewIfLoaded?.window != nil
        }
        let second = try XCTUnwrap(root.activeTargetConfigController)
        XCTAssertFalse(first === second)
        XCTAssertTrue(second.navigationController === root.presentedViewController)
        XCTAssertTrue(second.readOnlyCeilingSwitch.isOn)
        XCTAssertFalse(second.readOnlyCeilingSwitch.isEnabled)
        let reconnect = try XCTUnwrap(second.syncNowButton.superview?.subviews.first {
            $0.accessibilityIdentifier == "trove.target-config.reconnect-local"
        } as? UIButton)
        reconnect.sendActions(for: .primaryActionTriggered)
        try await eventually { second.presentedViewController is UIAlertController }
        root.dismiss(animated: false)
    }

    func testDrainingWorkspaceBlocksNewSettingsAndStaleProfileWrites() async throws {
        let suite = "trove.test.drain.\(UUID().uuidString)"
        let defaults = try XCTUnwrap(UserDefaults(suiteName: suite))
        defer { defaults.removePersistentDomain(forName: suite) }
        let secrets = InMemorySecretStore()
        let directory = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        tempURLs.append(directory)
        let config = TroveLaunchConfiguration(
            platformSock: "/test/platform.sock", managementSock: "/test/management.sock",
            managementToken: "test-only", storeDir: directory.path, hasExplicitTarget: true
        )
        TroveTargetProfile.saveManagementToken("test-only", workspaceId: config.workspaceId, secretStore: secrets)
        let app = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: makeSplitWorkspace()))
        let host = try await UiHostController.open(appDriver: app, launchConfiguration: config)
        self.host = host
        let scene = TroveSceneDelegate()
        scene.window = try mountInWindow(UIViewController(), size: CGSize(width: 1200, height: 800))
        scene.attachHostController(host)
        let root = try XCTUnwrap(scene.workspaceRootController)
        root.view.layoutIfNeeded()
        let stale = TargetConfigurationViewController(host: host, defaults: defaults, secretStore: secrets)
        stale.loadViewIfNeeded()
        stale.localManagementSwitch.isOn = false
        stale.remoteManagementSwitch.isOn = false
        stale.readOnlyCeilingSwitch.isOn = true
        XCTAssertTrue(host.canReconnectLocalService)
        XCTAssertNil(root.activeTargetConfigController)

        // The root is still mounted while closeAll waits for editor invalidation.
        var checked = false
        let token = host.registerActiveViewEditorInvalidator {
            XCTAssertFalse(host.isClosed)
            XCTAssertFalse(host.canReconnectLocalService)
            XCTAssertNotNil(root.view.window)
            root.sidebarController.targetStatusButton.sendActions(for: .touchUpInside)
            XCTAssertNil(root.activeTargetConfigController)
            XCTAssertNil(root.presentedViewController)
            stale.clearManagementTokenButton.sendActions(for: .touchUpInside)
            let applied = await stale.applyChanges()
            XCTAssertFalse(applied)
            XCTAssertNil(defaults.string(forKey: TroveTargetProfile.defaultsKey))
            XCTAssertEqual(TroveTargetProfile.loadManagementToken(workspaceId: config.workspaceId, secretStore: secrets), "test-only")
            XCTAssertFalse(host.targetStatus?.readOnlyCeiling == true)
            checked = true
        }
        defer { host.unregisterActiveViewEditorInvalidator(token) }
        _ = await host.closeAll()
        XCTAssertTrue(checked)
    }

    func testOpenSettingsCannotPromptForReconnectAfterAuthorizationRevocation() async throws {
        let directory = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        tempURLs.append(directory)
        let config = TroveLaunchConfiguration(
            platformSock: "/test/platform.sock", managementSock: "/test/management.sock",
            storeDir: directory.path, hasExplicitTarget: true
        )
        let app = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: makeSplitWorkspace()))
        let host = try await UiHostController.open(appDriver: app, launchConfiguration: config)
        self.host = host
        let scene = TroveSceneDelegate()
        scene.window = try mountInWindow(UIViewController(), size: CGSize(width: 1200, height: 800))
        scene.attachHostController(host)
        let root = try XCTUnwrap(scene.workspaceRootController)
        root.view.layoutIfNeeded()
        let settings = root.openTargetConfiguration(secretStore: InMemorySecretStore())
        try await eventually { settings.viewIfLoaded?.window != nil && settings.navigationController?.transitionCoordinator == nil }
        let reconnect = try XCTUnwrap(settings.syncNowButton.superview?.subviews.first {
            $0.accessibilityIdentifier == "trove.target-config.reconnect-local"
        } as? UIButton)
        XCTAssertTrue(host.canReconnectLocalService)
        // Exercise the existing host revocation handler, independent of its Rust event source.
        await host.handleAuthorizationRevoked(reason: "Revoked")
        XCTAssertFalse(host.canReconnectLocalService)
        reconnect.sendActions(for: .primaryActionTriggered)
        XCTAssertFalse(settings.presentedViewController is UIAlertController)
        XCTAssertFalse(app.connection.receivedIntentKinds.contains("disconnect"))
        root.dismiss(animated: false)
    }

    func testReconnectRefusesPrivilegeAndTargetChanges() {
        let original = TroveLaunchConfiguration(platformSock: "p", managementSock: "m", readOnlyCeiling: true)
        XCTAssertTrue(original.permitsReconnect(to: original))
        XCTAssertFalse(original.permitsReconnect(to: .init(platformSock: "p", managementSock: "m")))
        XCTAssertFalse(original.permitsReconnect(to: .init(platformSock: "p", managementSock: "m", readOnlyCeiling: true, localManagementAuthorized: true)))
        XCTAssertFalse(original.permitsReconnect(to: .init(platformSock: "p", managementSock: "m", libraryRoot: "/other", readOnlyCeiling: true)))
        XCTAssertFalse(original.permitsReconnect(to: .init(platformSock: "p", managementSock: "m", pairingId: "other", readOnlyCeiling: true)))
    }

    private func daemonMediaFailure(interruptedCoverReadsOnly: Bool, cleanupErrors: [LibraryError] = []) -> LibraryCloseReport {
        LibraryCloseReport(
            capture: nil, firstError: .Media, cleanupErrors: cleanupErrors, mediaDrained: false,
            interruptedCoverReadsOnly: interruptedCoverReadsOnly, cacheClosed: true,
            clientLocalDrained: true, clientCleanupAcknowledged: false, hostClosed: nil
        )
    }

    func testInterruptedCoverReadsPermitOnlyConfirmedSameTargetReconnect() {
        let local = TroveLaunchConfiguration(platformSock: "p", managementSock: "m")
        let close = WorkspaceCloseResult(errors: [], library: daemonMediaFailure(interruptedCoverReadsOnly: true))
        XCTAssertFalse(close.report.clean)
        XCTAssertEqual(close.report.errors, ["library: \(LibraryError.Media)"])
        XCTAssertFalse(close.permitsLaunch(local, confirmedReconnectFrom: nil))
        XCTAssertTrue(close.permitsLaunch(local, confirmedReconnectFrom: local))
        XCTAssertFalse(close.permitsLaunch(.init(platformSock: "other", managementSock: "m"), confirmedReconnectFrom: local))
        let restricted = TroveLaunchConfiguration(platformSock: "p", managementSock: "m", readOnlyCeiling: true)
        XCTAssertFalse(close.permitsLaunch(local, confirmedReconnectFrom: restricted))
        XCTAssertFalse(close.permitsLaunch(restricted, confirmedReconnectFrom: local))
        let elevated = TroveLaunchConfiguration(platformSock: "p", managementSock: "m", localManagementAuthorized: true)
        XCTAssertFalse(close.permitsLaunch(elevated, confirmedReconnectFrom: local))
        let paired = TroveLaunchConfiguration(platformSock: "p", managementSock: "m", pairingId: "remote")
        XCTAssertFalse(close.permitsLaunch(paired, confirmedReconnectFrom: paired))
    }

    func testMultipleInterruptedCoverReadsPreserveEveryErrorAndDoNotAuthorizeRetry() {
        let local = TroveLaunchConfiguration(platformSock: "p", managementSock: "m")
        let close = WorkspaceCloseResult(
            errors: [], library: daemonMediaFailure(interruptedCoverReadsOnly: true, cleanupErrors: [.Media, .Media])
        )
        XCTAssertTrue(close.permitsLaunch(local, confirmedReconnectFrom: local))
        XCTAssertFalse(close.permitsLaunch(local, confirmedReconnectFrom: nil))
        XCTAssertFalse(close.report.clean)
        XCTAssertEqual(close.report.errors, [
            "library: \(LibraryError.Media)", "libraryCleanup: \(LibraryError.Media)", "libraryCleanup: \(LibraryError.Media)"
        ])
    }

    func testConfirmedReconnectStillRequiresAllOtherDrainsToSucceed() {
        let local = TroveLaunchConfiguration(platformSock: "p", managementSock: "m")
        let failed = WorkspaceCloseResult(errors: [], library: daemonMediaFailure(interruptedCoverReadsOnly: false))
        XCTAssertFalse(failed.permitsLaunch(local, confirmedReconnectFrom: local))
        let mixed = WorkspaceCloseResult(
            errors: ["remoteSyncLibraryCleanup: unreleased lease"],
            library: daemonMediaFailure(interruptedCoverReadsOnly: true)
        )
        XCTAssertFalse(mixed.permitsLaunch(local, confirmedReconnectFrom: local))
        XCTAssertFalse(mixed.report.clean)
        XCTAssertEqual(mixed.report.errors, ["remoteSyncLibraryCleanup: unreleased lease", "library: \(LibraryError.Media)"])
        XCTAssertTrue(WorkspaceCloseResult(errors: []).permitsLaunch(local, confirmedReconnectFrom: nil))
    }

    func testReplacementLaunchWaitsForCancelledLibraryToClose() async throws {
        let scene = TroveSceneDelegate()
        let (hold, release) = AsyncStream<Void>.makeStream()
        defer { release.finish() }
        var opening: UiHostController?
        var replacement: UiHostController?
        scene.hostFactory = { config in
            let snapshot = WorkspaceSnapshot(
                workspaceId: config.workspaceId, activeTabId: "", activeFixedEntry: nil, focusedPaneId: nil,
                activeAudioPaneId: nil, iconOnlyTabs: [], normalTabs: [], unpinnedTabs: [], fixedBottom: [], tabs: [:], closed: false
            )
            let driver = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: snapshot))
            let host = try await UiHostController.open(appDriver: driver, launchConfiguration: config)
            if config.workspaceId == "first" {
                opening = host
                for await _ in hold { break }
            } else {
                XCTAssertTrue(try XCTUnwrap(opening).isClosed)
                replacement = host
            }
            return host
        }
        scene.startLaunch(configuration: TroveLaunchConfiguration(workspaceId: "first"))
        try await eventually { opening != nil }
        scene.startLaunch(configuration: TroveLaunchConfiguration(workspaceId: "second"))
        try await eventually { replacement != nil && scene.hostController === replacement }
        let report = await scene.cooperativeCloseAll()
        XCTAssertTrue(report.clean)
        XCTAssertTrue(try XCTUnwrap(replacement).isClosed)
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

        let (hold, release) = AsyncStream<Void>.makeStream()
        defer { release.finish() }
        var createdLateHost: UiHostController?
        var factoryEntered = false
        sceneDelegate.hostFactory = { cfg in
            factoryEntered = true
            for await _ in hold { break }
            let appDriver = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: ws))
            let lateHost = try await UiHostController.open(appDriver: appDriver, launchConfiguration: cfg)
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

    // MARK: Wave S4A-1 (E01): Isolated `weft-file-cache` Subdirectories per Role & Offline Sync Recovery

    func testS4AE01IsolatedCacheSubdirectoriesPerRoleZeroBusyCollisionAndOfflineSyncRecovery() async throws {
        let tempBase = FileManager.default.temporaryDirectory
            .appendingPathComponent("trove-s4a-e01-\(UUID().uuidString)", isDirectory: true)
        tempURLs.append(tempBase)
        try FileManager.default.createDirectory(at: tempBase, withIntermediateDirectories: true)
        let sharedCacheRoot = tempBase.appendingPathComponent("shared-cache", isDirectory: true).path
        let storeDir = tempBase.appendingPathComponent("store", isDirectory: true).path

        let cfg = TroveLaunchConfiguration(
            platformSock: "/tmp/local-daemon.sock",
            managementSock: "/tmp/local-mgmt.sock",
            managementToken: "mgmt-token-e01",
            managementNodeId: "nas-mgmt",
            managementPairingId: "pair-mgmt-01",
            remoteSyncNodeId: "nas-sync",
            remoteSyncPlatformSock: "/tmp/local-daemon.sock",
            remoteSyncPairingId: "pair-sync-02",
            workspaceId: "default",
            mediaCacheRoot: sharedCacheRoot,
            storeDir: storeDir,
            nodeId: "apple-e01",
            localManagementAuthorized: false,
            remoteManagementAuthorized: true
        )

        // Path traversal sanitization guard: `../escape/node` MUST remain strictly inside `<root>/paired-management/`.
        let escapedPath = TroveLaunchConfiguration.isolatedMediaCacheDirectory(
            baseRoot: sharedCacheRoot,
            role: .pairedManagement(identifier: "../escape/node")
        )
        let expectedMgmtParent = URL(fileURLWithPath: sharedCacheRoot, isDirectory: true)
            .appendingPathComponent("paired-management", isDirectory: true).standardizedFileURL.path
        XCTAssertTrue(
            URL(fileURLWithPath: escapedPath).standardizedFileURL.path.hasPrefix(expectedMgmtParent + "/"),
            "Sanitized cache subdirectory must never allow path traversal outside its role directory"
        )
        XCTAssertFalse(escapedPath.contains(".."))

        // Simultaneously connect Primary + Paired Management + Remote Sync from ONE `TroveLaunchConfiguration`!
        let libRootPrimary = tempBase.appendingPathComponent("lib-primary", isDirectory: true)
        let libRootMgmt = tempBase.appendingPathComponent("lib-mgmt", isDirectory: true)
        let libRootSync = tempBase.appendingPathComponent("lib-sync", isDirectory: true)
        let libRootSync2 = tempBase.appendingPathComponent("lib-sync-2", isDirectory: true)
        let capturedCachePaths = LockedBox<[String: String]>([:])
        let remoteSyncOpenCount = LockedBox<Int>(0)
        let remoteSyncLockFd = LockedBox<Int32>(-1)

        let primaryHost = try await UiHostController.connectDaemon(configuration: cfg) { _, _, workspaceId, _, mediaCacheRoot, _ in
            capturedCachePaths.withLock { $0["primary"] = mediaCacheRoot }
            return try await TroveLibrary.initializeLocal(root: libRootPrimary.path, workspaceId: workspaceId)
        }

        // Authorize remote management on the live host and attach BOTH paired management AND remote sync from the SAME config!
        _ = await primaryHost.setManagementAuthorization(
            localManagement: false,
            remoteManagement: true,
            managementNodeId: cfg.managementNodeId
        )
        primaryHost.pairedManagementLibraryConnector = { _, _, workspaceId, _, mediaCacheRoot, _ in
            capturedCachePaths.withLock { $0["paired-management"] = mediaCacheRoot }
            return try await TroveLibrary.initializeLocal(root: libRootMgmt.path, workspaceId: workspaceId)
        }
        primaryHost.remoteSyncLibraryConnector = { _, _, workspaceId, _, mediaCacheRoot, pairingId in
            let count = remoteSyncOpenCount.withLock { c -> Int in c += 1; return c }
            capturedCachePaths.withLock { $0["remote-sync-\(pairingId)"] = mediaCacheRoot; $0["remote-sync"] = mediaCacheRoot }
            let targetRoot = (count == 1) ? libRootSync : libRootSync2
            return try await TroveLibrary.initializeLocal(root: targetRoot.path, workspaceId: workspaceId)
        }

        // Attach paired management endpoint (may fail remote RPC against mock local lib, so verify connector path regardless!).
        _ = try? await primaryHost.attachManagementPairedEndpoint(
            managementNodeId: "nas-mgmt",
            managementPairingId: "pair-mgmt-01",
            platformSock: "/tmp/local-daemon.sock",
            managementSock: cfg.managementSock,
            managementToken: "mgmt-token-e01",
            workspaceId: cfg.workspaceId,
            mediaCacheRoot: cfg.mediaCacheRoot
        )
        _ = try await primaryHost.attachRemoteSyncEndpoint(
            remoteNodeId: "nas-sync",
            remotePairingId: "pair-sync-02",
            platformSock: "/tmp/local-daemon.sock",
            managementSock: cfg.managementSock,
            workspaceId: cfg.workspaceId,
            mediaCacheRoot: cfg.mediaCacheRoot
        )
        XCTAssertEqual(remoteSyncOpenCount.withLock { $0 }, 1)

        // P1-1: Repeated Apply with the EXACT same remote sync endpoint MUST reuse the live connection (zero reopen, zero `Busy`!)
        _ = try await primaryHost.attachRemoteSyncEndpoint(
            remoteNodeId: "nas-sync",
            remotePairingId: "pair-sync-02",
            platformSock: "/tmp/local-daemon.sock",
            managementSock: cfg.managementSock,
            workspaceId: cfg.workspaceId,
            mediaCacheRoot: cfg.mediaCacheRoot
        )
        XCTAssertEqual(remoteSyncOpenCount.withLock { $0 }, 1, "P1-1: Re-applying identical endpoint must reuse live connection without reopening")

        // P1-1: Switching remote sync endpoint MUST close/drain previous library BEFORE opening the replacement!
        let previousClosedBeforeNewOpen = LockedBox<Bool>(false)
        let spyCloser = SpyAuxiliaryLibraryHandle()
        primaryHost.registerAuxiliaryCloseableLibrariesForTesting(remoteSync: spyCloser)
        let prevConnector = primaryHost.remoteSyncLibraryConnector
        primaryHost.remoteSyncLibraryConnector = { pSock, mSock, wsId, grant, cacheRoot, pairingId in
            previousClosedBeforeNewOpen.withLock { $0 = spyCloser.isClosed }
            return try await prevConnector!(pSock, mSock, wsId, grant, cacheRoot, pairingId)
        }
        _ = try await primaryHost.attachRemoteSyncEndpoint(
            remoteNodeId: "nas-sync-b",
            remotePairingId: "pair-sync-03",
            platformSock: "/tmp/local-daemon.sock",
            managementSock: cfg.managementSock,
            workspaceId: cfg.workspaceId,
            mediaCacheRoot: cfg.mediaCacheRoot
        )
        XCTAssertTrue(previousClosedBeforeNewOpen.withLock { $0 }, "P1-1: Old remote sync library must be closed BEFORE opening replacement")
        XCTAssertEqual(remoteSyncOpenCount.withLock { $0 }, 2)
        _ = remoteSyncLockFd

        let pPrimary = try XCTUnwrap(capturedCachePaths.withLock { $0["primary"] })
        let pMgmt = try XCTUnwrap(capturedCachePaths.withLock { $0["paired-management"] })
        let pSync = try XCTUnwrap(capturedCachePaths.withLock { $0["remote-sync-pair-sync-02"] })

        // 3 distinct existing directories -> ZERO exclusive lock collisions!
        XCTAssertEqual(Set([pPrimary, pMgmt, pSync]).count, 3, "E01: Primary, Paired Management, and Remote Sync MUST use 3 distinct cache paths")
        XCTAssertTrue(pPrimary.hasSuffix("/primary"))
        XCTAssertTrue(pMgmt.contains("/paired-management/pair-mgmt-01"))
        XCTAssertTrue(pSync.contains("/remote-sync/pair-sync-02"))
        for dir in [pPrimary, pMgmt, pSync] {
            var isDir: ObjCBool = false
            XCTAssertTrue(FileManager.default.fileExists(atPath: dir, isDirectory: &isDir) && isDir.boolValue,
                          "E01: Cache directory must be created before connectDaemon: \(dir)")
        }

        // Acquire simultaneous non-blocking exclusive OS locks (`O_EXLOCK | O_NONBLOCK`, identical to `weft-file-cache`'s exclusive lock) across all 3 paths!
        var lockFds: [Int32] = []
        defer { for fd in lockFds { _ = Darwin.close(fd) } }
        for dir in [pPrimary, pMgmt, pSync] {
            let lockFile = URL(fileURLWithPath: dir, isDirectory: true).appendingPathComponent(".cache.lock").path
            let fd = Darwin.open(lockFile, O_CREAT | O_RDWR | O_EXLOCK | O_NONBLOCK, 0o600)
            XCTAssertGreaterThanOrEqual(fd, 0, "E01: Exclusive cache lock on \(dir) MUST NOT collide (Busy)")
            lockFds.append(fd)
        }

        _ = await primaryHost.closeAll()

        // Offline rating + Save-As -> pendingSync -> reconnect -> remoteConfirmed cleanly!
        let ws = WorkspaceSnapshot(
            workspaceId: "default", activeTabId: "tab-e01", activeFixedEntry: nil, focusedPaneId: "pane-e01",
            activeAudioPaneId: nil, iconOnlyTabs: [], normalTabs: ["tab-e01"], unpinnedTabs: [], fixedBottom: [],
            tabs: ["tab-e01": WorkspaceTab(
                tabId: "tab-e01", title: "Recent", pinState: .normal, kind: .independent(viewId: "recent_imports"),
                root: .leaf(Pane(paneId: "pane-e01", kind: .view(ViewPaneState(
                    sessionId: "sess-e01", context: ViewPaneContext(viewId: "recent_imports", layout: .list)
                ))))
            )],
            closed: false
        )
        let connDriver = ContractConnectionDriver(initial: ConnectionSnapshot(phase: .offline))
        let appDriver = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: ws), connection: connDriver)
        let offlineHost = try await UiHostController.open(appDriver: appDriver, launchConfiguration: cfg)

        // While offline: rate work + save view as new -> commits enter `pendingSync`!
        _ = await offlineHost.dispatchAction(.rateWork(
            commandId: "cmd-rate-e01", workId: "work-e01", bindingId: nil,
            expectedVersion: nil, previousRating100: nil, input: .stars(stars: 5), activeFilterMayExclude: false
        ))
        _ = try await connDriver.recordLocalWriteJson(
            commitId: "cmd-rate-e01",
            localVersionJson: #"[{"peer_id":"1","counter":1}]"#,
            remoteSyncConfigured: true
        )
        let savedOffline = await offlineHost.saveViewAsNew(sourceViewId: "recent_imports", newName: "Offline Copy")
        XCTAssertNotNil(savedOffline)
        _ = try await connDriver.recordLocalWriteJson(
            commitId: "save-as-e01",
            localVersionJson: #"[{"peer_id":"1","counter":2}]"#,
            remoteSyncConfigured: true
        )
        try await eventually {
            offlineHost.connectionSnapshot?.pendingSyncCount == 2
        }

        // Reconnect + poll watermarks -> pending transitions to remoteConfirmed!
        _ = await offlineHost.dispatchConnection(.connect)
        let confirmed = await offlineHost.pollRemoteWatermarks()
        XCTAssertEqual(Set(confirmed), Set(["cmd-rate-e01", "save-as-e01"]))
        try await eventually {
            offlineHost.connectionSnapshot?.phase == .connected
                && offlineHost.connectionSnapshot?.pendingSyncCount == 0
                && offlineHost.connectionSnapshot?.syncCommits.values.allSatisfy {
                    if case .remoteConfirmed = $0.state { return true }
                    return false
                } == true
        }
        _ = await offlineHost.closeAll()
    }

    func testForegroundConnectionReconcilesRestoredRatingWithoutSceneActivation() async throws {
        for phase in [ConnectionPhase.connected, .connecting, .offline] {
            let connection = ContractConnectionDriver(initial: ConnectionSnapshot(phase: phase))
            let app = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: makeSplitWorkspace()), connection: connection)
            app.actionCenter.restorePendingRating()
            let controller = try await UiHostController.open(appDriver: app, deferConnectionBootstrap: true)
            XCTAssertEqual(controller.actionCenterSnapshot?.activeByEntity["work"], "original")
            await controller.completeInitialBootstrap(reloadCatalog: false)
            if phase == .offline {
                XCTAssertEqual(controller.actionCenterSnapshot?.unresolvedCount, 1)
                connection.push(ConnectionSnapshot(phase: .connected))
            }
            try await eventually { controller.actionCenterSnapshot?.unresolvedCount == 0 }
            XCTAssertNil(controller.actionCenterSnapshot?.activeByEntity["work"])
            XCTAssertEqual(app.actionCenter.dispatchedRateCount, 0)
            let report = await controller.closeAll()
            XCTAssertTrue(report.clean)
        }
    }

    // MARK: Wave S4A-2 (F03): Toolbar Save-As Timeout Preserves `command_id` via Rust SQLite Command Journal

    func testS4AF03ToolbarSaveAsTimeoutPreservesCommandIdAcrossReopenAndRestart() async throws {
        let tempBase = FileManager.default.temporaryDirectory
            .appendingPathComponent("trove-s4a-f03-\(UUID().uuidString)", isDirectory: true)
        tempURLs.append(tempBase)
        try FileManager.default.createDirectory(at: tempBase, withIntermediateDirectories: true)
        let storeDir = tempBase.appendingPathComponent("store", isDirectory: true).path

        let ws = WorkspaceSnapshot(
            workspaceId: "default", activeTabId: "tab-f03", activeFixedEntry: nil, focusedPaneId: "pane-f03",
            activeAudioPaneId: nil, iconOnlyTabs: [], normalTabs: ["tab-f03"], unpinnedTabs: [], fixedBottom: [],
            tabs: ["tab-f03": WorkspaceTab(
                tabId: "tab-f03", title: "Recent", pinState: .normal, kind: .independent(viewId: "recent_imports"),
                root: .leaf(Pane(paneId: "pane-f03", kind: .view(ViewPaneState(
                    sessionId: "sess-f03", context: ViewPaneContext(viewId: "recent_imports", layout: .list)
                ))))
            )],
            closed: false
        )

        // 1. First controller: Save-As times out -> original `command_id` is preserved in the durable journal!
        let journal = ContractSaveAsLedgerStore()
        journal.box.withLock { $0.simulateTimeoutOnce = true }
        let app1 = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: ws), saveAsLedger: journal)
        let host1 = try await UiHostController.open(appDriver: app1)
        host1.toolbarSaveAsTimeout = .milliseconds(80)

        let timedOutResult = await host1.saveViewAsNew(sourceViewId: "recent_imports", newName: "My Saved Copy")
        XCTAssertNil(timedOutResult, "Timed-out Save-As returns nil while preserving pending command")
        XCTAssertTrue(host1.pendingToolbarSaveAsSourceViewIds.contains("recent_imports"))
        let originalCmdId = try XCTUnwrap(journal.box.withLock { $0.entriesBySource["recent_imports"]?.commandId })
        XCTAssertFalse(originalCmdId.isEmpty)
        let close1 = await host1.closeAll()
        XCTAssertTrue(close1.clean)
        XCTAssertTrue(host1.isClosed)

        // 2. P1-01: Simulate controller reopen against the same durable journal:
        //    (a) Receipt-only `reconcilePendingSaveAs` NEVER auto-creates an unapplied view and
        //        keeps the preserved `command_id` pending for explicit user retry!
        //    (b) Explicit user-triggered `retryPendingSaveAs` reuses the EXACT original `command_id`
        //        and creates strictly ONE view!
        let app2 = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: ws), saveAsLedger: journal)
        let host2 = try await UiHostController.open(appDriver: app2)
        let receiptOnlyResult = await host2.reconcilePendingSaveAs(sourceViewId: "recent_imports")
        XCTAssertNil(receiptOnlyResult, "P1-01: receipt-only reconcile MUST NOT auto-create an unapplied Save-As view")
        XCTAssertEqual(journal.box.withLock { $0.reconcileCallCount }, 1, "P1-01: receipt-only reconcile must be called")
        XCTAssertTrue(journal.createdViews.isEmpty, "P1-01: zero views may be created during receipt-only reconcile")
        XCTAssertTrue(host2.pendingToolbarSaveAsSourceViewIds.contains("recent_imports"), "P1-01: unapplied Save-As must remain pending for explicit user retry")

        let retriedRecord = await host2.retryPendingSaveAs(sourceViewId: "recent_imports")
        let created = try XCTUnwrap(retriedRecord, "P1-01: explicit user retry after reopen must create the view cleanly")
        XCTAssertEqual(created.spec.name, "My Saved Copy")
        XCTAssertEqual(journal.box.withLock { $0.retryCallCount }, 1, "P1-01: must invoke explicit retryPendingSaveAs")
        XCTAssertEqual(journal.box.withLock { $0.saveAsCallCount }, 1, "F03: must NOT dispatch a duplicate saveAs intent")
        XCTAssertEqual(journal.box.withLock { $0.recordedCommandIds }, [originalCmdId, originalCmdId], "F03: retried command_id MUST match original preserved command_id")
        XCTAssertEqual(journal.createdViews.count, 1, "F03: strictly ONE saved view may be created")
        XCTAssertTrue(journal.box.withLock { $0.entriesBySource.isEmpty }, "F03: settled Save-As must be cleared from journal")
        _ = await host2.closeAll()

        // 2b. P1-01 ConfirmedApplied: if the server ALREADY created the view before reopen,
        //     receipt-only `reconcilePendingSaveAs` settles and returns the existing receipt without duplicating!
        let appliedJournal = ContractSaveAsLedgerStore(libraryIdentity: "lib-p101-applied", workspaceId: "default")
        let appliedSpec = ViewSpec(name: "Already Applied Copy", source: .works, presentation: ViewPresentation(layout: .list))
        let appliedRecord = ViewRecord(itemId: "view-applied-1", spec: appliedSpec, enabled: true)
        appliedJournal.box.withLock {
            $0.createdByCommandId["cmd-already-applied-1"] = appliedRecord
            $0.entriesBySource["recent_imports"] = PendingSaveAsCommand(
                commandId: "cmd-already-applied-1",
                sourceItemId: nil,
                newName: "Already Applied Copy",
                spec: appliedSpec,
                awaitingReconcile: true,
                reason: "timeout_after_commit"
            )
        }
        let appliedHost = try await UiHostController.open(
            appDriver: ContractAppDriver(workspace: ContractWorkspaceDriver(initial: ws), saveAsLedger: appliedJournal)
        )
        let settledByReceipt = await appliedHost.reconcilePendingSaveAs(sourceViewId: "recent_imports")
        XCTAssertEqual(settledByReceipt?.itemId, "view-applied-1", "P1-01: receipt-only reconcile settles already-applied views cleanly")
        XCTAssertEqual(appliedJournal.box.withLock { $0.retryCallCount }, 0)
        XCTAssertEqual(appliedJournal.createdViews.count, 1)
        XCTAssertTrue(appliedJournal.box.withLock { $0.entriesBySource.isEmpty })
        _ = await appliedHost.closeAll()

        // 3. P0-1: Restarting with a pending Save-As entry under `readOnlyCeiling = true` MUST NOT
        //    auto-replay or create any view while keeping the pending entry preserved intact!
        let roJournal = ContractSaveAsLedgerStore(libraryIdentity: "lib-ro-p01", workspaceId: "default")
        roJournal.box.withLock {
            $0.useBuiltinKeyPrefix = true
            $0.entriesBySource["recent_imports"] = PendingSaveAsCommand(
                commandId: "cmd-ro-preserved-1",
                sourceItemId: nil,
                newName: "ReadOnly Pending Copy",
                spec: ViewSpec(name: "ReadOnly Pending Copy", source: .works, presentation: ViewPresentation(layout: .list)),
                awaitingReconcile: true,
                reason: "timeout_before_restart"
            )
        }
        let roConn = ContractConnectionDriver(initial: ConnectionSnapshot(phase: .connecting))
        let roCfg = TroveLaunchConfiguration(workspaceId: "default", storeDir: storeDir, readOnlyCeiling: true)
        let roApp = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: ws), connection: roConn, saveAsLedger: roJournal)
        let roHost = try await UiHostController.open(
            appDriver: roApp,
            launchConfiguration: roCfg,
            deferConnectionBootstrap: true
        )
        await roHost.completeInitialBootstrap(reloadCatalog: false)
        await roHost.restoreFromBackgroundPaused()
        XCTAssertTrue(roHost.isReadOnlyEnforced)
        XCTAssertEqual(roJournal.box.withLock { $0.reconcileCallCount }, 0, "P0-1: Read-only startup MUST NOT replay pending Save-As writes")
        XCTAssertTrue(roJournal.createdViews.isEmpty, "P0-1: Zero views may be created under readOnlyCeiling")
        _ = await roHost.closeAll()

        // 4. P1-4: Deterministic `SaveFailed` returns immediately with exact error (NO false timeout!), AND
        //    a missing fact is recovered only through an exact command receipt.
        let failLedger = ContractSaveAsLedgerStore(libraryIdentity: "lib-p14-fail", workspaceId: "default")
        failLedger.box.withLock { $0.simulateSaveFailedOnceMessage = "Deterministic SaveFailed from view store" }
        let failHost = try await UiHostController.open(
            appDriver: ContractAppDriver(workspace: ContractWorkspaceDriver(initial: ws), saveAsLedger: failLedger)
        )
        failHost.toolbarSaveAsTimeout = .seconds(5)
        let failStart = ContinuousClock.now
        let failedResult = await failHost.saveViewAsNew(sourceViewId: "recent_imports", newName: "Should Fail Fast")
        let failElapsed = ContinuousClock.now - failStart
        XCTAssertNil(failedResult)
        XCTAssertLessThan(failElapsed, .seconds(2), "P1-4: Deterministic SaveFailed must return immediately instead of waiting for 5s timeout")
        XCTAssertTrue(failHost.lastErrorMessage?.contains("Deterministic SaveFailed") == true)
        XCTAssertFalse(failHost.pendingToolbarSaveAsSourceViewIds.contains("recent_imports"))
        _ = await failHost.closeAll()

        let raceLedger = ContractSaveAsLedgerStore(libraryIdentity: "lib-p14-race", workspaceId: "default")
        raceLedger.box.withLock { $0.simulateLateCommitOnTimeoutOnce = true }
        let raceHost = try await UiHostController.open(
            appDriver: ContractAppDriver(workspace: ContractWorkspaceDriver(initial: ws), saveAsLedger: raceLedger)
        )
        raceHost.toolbarSaveAsTimeout = .milliseconds(60)
        let raceResult = await raceHost.saveViewAsNew(sourceViewId: "recent_imports", newName: "Late Commit Copy")
        XCTAssertEqual(raceResult?.spec.name, "Late Commit Copy", "P1-4: Late SaveAs commit right as timeout fires must be recognized as succeeded")
        XCTAssertFalse(raceHost.pendingToolbarSaveAsSourceViewIds.contains("recent_imports"))
        XCTAssertEqual(raceLedger.createdViews.count, 1)
        _ = await raceHost.closeAll()

        let foreign = ContractSaveAsLedgerStore()
        foreign.box.withLock { $0.simulateForeignReceipt = true }
        let otherHost = try await UiHostController.open(
            appDriver: ContractAppDriver(workspace: ContractWorkspaceDriver(initial: ws), saveAsLedger: foreign)
        )
        otherHost.toolbarSaveAsTimeout = .milliseconds(60)
        let tabs = otherHost.workspaceSnapshot?.unpinnedTabs
        let unrelated = await otherHost.saveViewAsNew(sourceViewId: "recent_imports", newName: "Same Name")
        XCTAssertNil(unrelated)
        XCTAssertEqual(foreign.createdViews.first?.spec.name, "Same Name")
        XCTAssertEqual(otherHost.workspaceSnapshot?.unpinnedTabs, tabs)
        XCTAssertTrue(otherHost.lastErrorMessage?.contains("matching command receipt") == true)
        _ = await otherHost.closeAll()

        // 5. P1-3: REAL Rust SQLite `TroveUiCommandJournal` Save-As checkpoint survives reopen, AND
        //    `reconcilePendingSaveAs` normalizes `"builtin:recent_imports"` -> `"recent_imports"`!
        let realRoot = tempBase.appendingPathComponent("real-lib", isDirectory: true)
        let journalDir = tempBase.appendingPathComponent("real-journal", isDirectory: true)
        let realLib = try await TroveLibrary.initializeLocal(root: realRoot.path, workspaceId: "default")
        let realApp = try TroveUiApp.fromLibrary(library: realLib, nodeId: "apple-f03", commandStorePath: nil)
        let realJournal1 = try realApp.openCommandJournal(storageDir: journalDir.path)
        let builtinSpec = ViewSpec(name: "Builtin Copy Restart", source: .works, presentation: ViewPresentation(layout: .list))
        let saveKey = PendingSaveAsKey(workspaceId: "default", sourceItemId: "builtin:recent_imports")
        let saveCmd = PendingSaveAsCommand(
            commandId: "real-rust-builtin-cmd-01",
            sourceItemId: nil,
            newName: "Builtin Copy Restart",
            spec: builtinSpec,
            awaitingReconcile: true,
            reason: "timeout"
        )
        let ticketJson = try await realJournal1.prepareSaveAsCheckpointJson(
            libraryIdentity: "lib-real-f03",
            token: "tok-f03",
            keyJson: try UiJson.encode(saveKey),
            commandJson: try UiJson.encode(saveCmd)
        )
        try await realJournal1.commitSaveAsCheckpointJson(ticketJson: ticketJson)

        let realJournal2 = try realApp.openCommandJournal(storageDir: journalDir.path)
        let reloadedOpt = try await realJournal2.findSaveAsByCommandIdJson(
            libraryIdentity: "lib-real-f03",
            commandId: "real-rust-builtin-cmd-01"
        )
        let reloaded = try XCTUnwrap(reloadedOpt)
        XCTAssertTrue(reloaded.contains("real-rust-builtin-cmd-01"))
        let settledReal = try await realJournal2.settleSaveAsCommand(
            libraryIdentity: "lib-real-f03",
            workspaceId: "default",
            sourceItemId: "builtin:recent_imports",
            commandId: "real-rust-builtin-cmd-01"
        )
        XCTAssertTrue(settledReal)
        _ = try await realApp.close()
        _ = try await realLib.close()

        // Verify `UiHostController.reconcilePendingSaveAs` & `retryPendingSaveAs` normalize
        // `"builtin:recent_imports"` -> `"recent_imports"` cleanly!
        let builtinReconcileApp = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: ws), saveAsLedger: roJournal)
        let builtinReconcileHost = try await UiHostController.open(appDriver: builtinReconcileApp)
        let builtinReceiptCheck = await builtinReconcileHost.reconcilePendingSaveAs(sourceViewId: "builtin:recent_imports")
        XCTAssertNil(builtinReceiptCheck, "P1-01: receipt-only reconcile on unapplied builtin entry must not auto-create")
        let builtinRetried = await builtinReconcileHost.retryPendingSaveAs(sourceViewId: "builtin:recent_imports")
        XCTAssertEqual(builtinRetried?.spec.name, "ReadOnly Pending Copy", "P1-3 / P1-01: Explicit retry must normalize builtin:recent_imports -> recent_imports cleanly")
        XCTAssertEqual(roJournal.box.withLock { $0.recordedCommandIds }, ["cmd-ro-preserved-1"])
        _ = await builtinReconcileHost.closeAll()
    }

    // MARK: Wave S4A-3 (B05 + S3A P1-5): True Restore Flow, Open Failure Guard & Explicit Seek(0) Precedence

    func testEndedStageReusePreservesExplicitZero() async throws {
        let workspace = ContractWorkspaceDriver(initial: makeSplitWorkspace())
        let app = ContractAppDriver(workspace: workspace)
        let host = try await UiHostController.open(appDriver: app)
        self.host = host
        let tabId = "tab-main"
        let paneId = "pane-media-1"
        let binding = MediaPaneBinding(
            title: "Clip", rowId: "row", workId: "work", artifactId: nil, bindingId: nil,
            fileId: "clip", expectedHash: String(repeating: "a", count: 64), expectedSize: 2048,
            aliasOccurrence: nil, mediaKind: .video
        )
        let opened = await host.dispatchMediaStage(
            paneId: paneId, .restoreTarget(target: binding.workspaceTarget(tabId: tabId), positionMs: 7_000)
        )
        let generation = try XCTUnwrap(opened?.mediaGeneration)
        let restored = await host.syncMediaStageToWorkspace(paneId: paneId, tabId: tabId, activateAudio: false)
        XCTAssertEqual(restored?.tabs[tabId]?.root.findPane(paneId)?.mediaState?.positionMs, 7_000)

        // Supply the raw EOF frame. Only the production host projects it for the workspace.
        let driver = try XCTUnwrap(app.mediaDrivers.withLock { $0[paneId] })
        let frame = try driver.withOwner { state in
            state.snapshot = MediaStageSnapshot(
                paneId: paneId, openId: state.snapshot.openId, mediaGeneration: generation, currentTarget: state.snapshot.currentTarget,
                playbackState: .ended, playbackIntent: .paused, positionMs: 9_994,
                positionIsExplicit: false, durationMs: 10_000, activeMediaGeneration: generation
            )
            state.revision += 1
            return try driver.makeSnapshot(s: state)
        }
        driver.publish(frame)
        try await eventually { host.mediaStageSnapshot(for: paneId)?.playbackState == .ended }
        let ended = try XCTUnwrap(host.mediaStageSnapshot(for: paneId))
        XCTAssertEqual(ended.positionMs, 9_994)
        XCTAssertFalse(ended.positionIsExplicit)
        XCTAssertEqual(ended.currentTarget?.asPaneBinding, binding)

        let synced = await host.syncMediaStageToWorkspace(paneId: paneId, tabId: tabId, activateAudio: false)
        let json = try XCTUnwrap(workspace.withOwner { $0.lastStageUpdateJson })
        let intent = try XCTUnwrap(JSONSerialization.jsonObject(with: Data(json.utf8)) as? [String: Any])
        XCTAssertEqual(intent["media_generation"] as? String, String(generation))
        XCTAssertEqual(intent["position_ms"] as? UInt64, 0)
        XCTAssertEqual(intent["position_is_explicit"] as? Bool, true)
        XCTAssertEqual(intent["is_playing"] as? Bool, false)
        XCTAssertEqual(synced?.tabs[tabId]?.root.findPane(paneId)?.mediaState?.positionMs, 0)

        let player = MediaStageViewController(host: host, tabId: tabId, paneId: paneId)
        host.registerMediaParticipant(player)
        defer {
            host.unregisterMediaParticipant(paneId: paneId)
            withExtendedLifetime(player) {}
        }
        _ = await host.dispatchWorkspace(.doubleClickMedia(tabId: tabId, paneId: "pane-view-1", media: binding))
        try await eventually { workspace.withOwner { $0.completed.contains("open_media_in_pane") } }
        XCTAssertEqual(host.mediaStageSnapshot(for: paneId), ended)
        XCTAssertEqual(workspace.currentSnapshot.tabs[tabId]?.root.findPane(paneId)?.mediaState?.positionMs, 0)

        // Unlike an already confirmed click in Rust, a return to the displayed frame
        // can still deliver an open directive with updated metadata.
        let renamed = MediaPaneBinding(
            title: "Renamed", rowId: binding.rowId, workId: binding.workId, artifactId: binding.artifactId,
            bindingId: binding.bindingId, fileId: binding.fileId, expectedHash: binding.expectedHash,
            expectedSize: binding.expectedSize, aliasOccurrence: binding.aliasOccurrence, mediaKind: binding.mediaKind
        )
        _ = await host.dispatchWorkspace(.doubleClickMedia(tabId: tabId, paneId: "pane-view-1", media: renamed))
        try await eventually { workspace.withOwner { $0.completed.filter { $0 == "open_media_in_pane" }.count == 2 } }
        XCTAssertEqual(host.mediaStageSnapshot(for: paneId), ended)
        let confirmed = try XCTUnwrap(workspace.currentSnapshot.tabs[tabId]?.root.findPane(paneId)?.mediaState)
        XCTAssertEqual(confirmed.binding, renamed)
        XCTAssertEqual(confirmed.positionMs, 0)
        XCTAssertFalse(confirmed.isPlaying)
    }

    func testS4AB05AndP15TrueRestoreFlowPreserves83sAcrossOpenFailureAndExplicitSeekZeroOverrides() async throws {
        let vidBinding = MediaPaneBinding(
            title: "Restored Feature", rowId: "r-b05", workId: "w-b05", artifactId: nil, bindingId: nil,
            fileId: "f-b05-1", expectedHash: "hb05", expectedSize: 2048, aliasOccurrence: nil, mediaKind: .video
        )
        let mediaPane = Pane(
            paneId: "pane-b05",
            kind: .media(MediaPaneState(
                binding: vidBinding, positionMs: 83_000, isPlaying: false,
                wasPlayingBeforeLeave: false, playerPinned: true, volume: 1.0, userMuted: false
            ))
        )
        let ws = WorkspaceSnapshot(
            workspaceId: "ws-b05", activeTabId: "tab-b05", activeFixedEntry: nil, focusedPaneId: "pane-b05",
            activeAudioPaneId: nil, iconOnlyTabs: [], normalTabs: ["tab-b05"], unpinnedTabs: [], fixedBottom: [],
            tabs: ["tab-b05": WorkspaceTab(
                tabId: "tab-b05", title: "Clip", pinState: .normal,
                kind: .independent(viewId: "recent_imports"), root: .leaf(mediaPane)
            )],
            closed: false
        )
        let appDriver = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: ws))
        appDriver.deferMediaOpenForNewStages.withLock { $0 = true }

        let host = try await UiHostController.open(appDriver: appDriver)
        self.host = host
        let tree = PaneTreeContainerViewController(host: host, layoutChrome: .zeroDividerNet)
        _ = try mountInWindow(tree, size: CGSize(width: 960, height: 600))
        let mediaVC = try XCTUnwrap(tree.mediaStageController(for: "pane-b05"))
        let stageDriver = try XCTUnwrap(appDriver.mediaDrivers.withLock { $0["pane-b05"] })

        // 1. Restore dispatches `RestoreTarget(83_000)` -> `restorePendingPositionMs == 83_000`, `positionIsExplicit == false`.
        try await eventually { mediaVC.currentSnapshot?.currentTarget?.fileId == "f-b05-1" }
        XCTAssertEqual(stageDriver.restoreTargetPositions, [83_000])
        XCTAssertTrue(stageDriver.seekTargets.isEmpty)
        XCTAssertEqual(mediaVC.pendingInitialSeekMs, 83_000)
        XCTAssertEqual(mediaVC.currentSnapshot?.restorePendingPositionMs, 83_000)
        XCTAssertEqual(mediaVC.currentSnapshot?.positionIsExplicit, false)

        // 2. Transient 0ms + open failure BEFORE player ready -> `83_000` MUST stay preserved everywhere!
        let gen = try XCTUnwrap(mediaVC.currentSnapshot?.mediaGeneration)
        await mediaVC.processPlaybackObservation(
            mediaGeneration: gen, expectedFileId: "f-b05-1", positionMs: 0, durationMs: 240_000, isPlaying: false
        )
        try stageDriver.simulateMediaOpenFailed(message: "Temporary read timeout")
        try await eventually {
            if case .error = mediaVC.currentSnapshot?.playbackState { return true }
            return false
        }
        XCTAssertEqual(mediaVC.pendingInitialSeekMs, 83_000, "B05: open failure must NOT disarm restore guard")
        XCTAssertEqual(mediaVC.currentSnapshot?.restorePendingPositionMs, 83_000)
        XCTAssertEqual(host.workspaceSnapshot?.tabs["tab-b05"]?.root.findPane("pane-b05")?.mediaState?.positionMs, 83_000)

        // 3. Complete open -> real player observes 83_000 ms -> calls `restorePositionSettled` -> clears restore guard!
        try stageDriver.completeDeferredMediaOpen()
        await mediaVC.processPlaybackObservation(
            mediaGeneration: gen, expectedFileId: "f-b05-1", positionMs: 83_000, durationMs: 240_000, isPlaying: false
        )
        try await eventually {
            mediaVC.pendingInitialSeekMs == nil
                && mediaVC.currentSnapshot?.restorePendingPositionMs == nil
                && mediaVC.currentSnapshot?.positionMs == 83_000
        }
        XCTAssertEqual(stageDriver.restoreSettledCalls.count, 1)
        XCTAssertEqual(stageDriver.restoreSettledCalls.first?.positionMs, 83_000)

        // 4. Re-arm restore guard, then user explicitly seeks to `0` -> explicit seek wins (`positionIsExplicit == true, positionMs == 0`),
        //    and a late `restorePositionSettled(gen, 83_000)` MUST NOT overwrite explicit user seek `0`!
        _ = await host.armMediaStageRestorePosition(paneId: "pane-b05", positionMs: 83_000)
        try await eventually { mediaVC.currentSnapshot?.restorePendingPositionMs == 83_000 && mediaVC.pendingInitialSeekMs == 83_000 }

        _ = await mediaVC.performExplicitUserSeek(targetMs: 0)
        try await eventually {
            mediaVC.currentSnapshot?.positionMs == 0
                && mediaVC.currentSnapshot?.positionIsExplicit == true
                && mediaVC.currentSnapshot?.restorePendingPositionMs == nil
                && mediaVC.pendingInitialSeekMs == nil
                && host.workspaceSnapshot?.tabs["tab-b05"]?.root.findPane("pane-b05")?.mediaState?.positionMs == 0
        }

        // Late `restorePositionSettled(gen, 83_000)` after explicit Seek(0) must be a no-op!
        _ = await host.notifyMediaStageRestorePositionSettled(paneId: "pane-b05", mediaGeneration: gen, positionMs: 83_000)
        XCTAssertEqual(mediaVC.currentSnapshot?.positionMs, 0, "S3A P1-5: late restorePositionSettled MUST NOT overwrite explicit user seek to 0")
        XCTAssertEqual(mediaVC.currentSnapshot?.positionIsExplicit, true)

        // P1-5: Real late `processPlaybackObservation(positionMs: 83_000)` arriving AFTER `performExplicitUserSeek(0)`
        // on the SAME `mediaGeneration` MUST be discarded — position stays `0` in BOTH MediaStage AND Workspace!
        await mediaVC.processPlaybackObservation(
            mediaGeneration: gen, expectedFileId: "f-b05-1", positionMs: 83_000, durationMs: 240_000, isPlaying: false
        )
        XCTAssertEqual(mediaVC.currentSnapshot?.positionMs, 0, "P1-5: stale pre-seek 83_000 ms observation MUST NOT overwrite explicit Seek(0) on MediaStage")
        XCTAssertEqual(
            host.workspaceSnapshot?.tabs["tab-b05"]?.root.findPane("pane-b05")?.mediaState?.positionMs,
            0,
            "P1-5: stale pre-seek 83_000 ms observation MUST NOT overwrite explicit Seek(0) in Workspace"
        )

        // 5. Real Rust `TroveUiCoordinatorHandle` verification of `restoreTarget` -> `Seek(0)` -> late `restorePositionSettled(83_000)`!
        let tempBase = FileManager.default.temporaryDirectory.appendingPathComponent("trove-s4a-b05-rust-\(UUID().uuidString)", isDirectory: true)
        tempURLs.append(tempBase)
        let realLib = try await TroveLibrary.initializeLocal(root: tempBase.path, workspaceId: "default")
        let realApp = try TroveUiApp.fromLibrary(library: realLib, nodeId: "apple-b05", commandStorePath: nil)
        let realPaneId = "rust-b05-pane"
        let realWs = WorkspaceSnapshot(
            workspaceId: "default", activeTabId: "tab-real-b05", activeFixedEntry: nil,
            focusedPaneId: realPaneId, activeAudioPaneId: nil,
            iconOnlyTabs: [], normalTabs: ["tab-real-b05"], unpinnedTabs: [], fixedBottom: [],
            tabs: ["tab-real-b05": WorkspaceTab(
                tabId: "tab-real-b05", title: "Clip", pinState: .normal,
                kind: .independent(viewId: "recent_imports"),
                root: .leaf(Pane(paneId: realPaneId, kind: .media(MediaPaneState(
                    binding: nil, positionMs: 83_000, isPlaying: false, wasPlayingBeforeLeave: false,
                    playerPinned: false, volume: 1.0, userMuted: false
                ))))
            )],
            closed: false
        )
        let realCoord = try await realApp.openCoordinator(
            persistedWorkspaceJson: try UiJson.encode(realWs),
            workspaceStorePath: tempBase.appendingPathComponent("workspace-b05.sqlite").path
        )
        _ = try await realCoord.reconcilePanesJson()
        let target = MediaOpenTarget(
            sessionId: "ws", queryGeneration: 1, rowId: "r-b05", title: "Clip", workId: "w-b05",
            artifactId: nil, bindingId: nil, fileId: "f-missing-b05", expectedHash: "hb05", expectedSize: 2048,
            aliasOccurrence: nil, mediaKind: .video
        )
        _ = try await realCoord.dispatchMediaStageJson(
            paneId: realPaneId,
            intentJson: try UiJson.encode(MediaStageIntent.restoreTarget(target: target, positionMs: 83_000))
        )
        let restoreSnap = try UiJson.decode(
            MediaStageSnapshot.self,
            from: try realCoord.mediaStageSnapshotEnvelope(paneId: realPaneId).json
        )
        XCTAssertEqual(restoreSnap.restorePendingPositionMs, 83_000)
        XCTAssertEqual(restoreSnap.positionIsExplicit, false)
        _ = try await realCoord.dispatchMediaStageJson(
            paneId: realPaneId,
            intentJson: try UiJson.encode(MediaStageIntent.seek(targetMs: 0))
        )
        let seekZeroSnap = try UiJson.decode(
            MediaStageSnapshot.self,
            from: try realCoord.mediaStageSnapshotEnvelope(paneId: realPaneId).json
        )
        XCTAssertEqual(seekZeroSnap.positionMs, 0)
        XCTAssertEqual(seekZeroSnap.positionIsExplicit, true)
        XCTAssertNil(seekZeroSnap.restorePendingPositionMs)
        _ = try await realCoord.mediaStageRestorePositionSettled(
            paneId: realPaneId,
            mediaGeneration: seekZeroSnap.mediaGeneration,
            positionMs: 83_000
        )
        let lateSettledSnap = try UiJson.decode(
            MediaStageSnapshot.self,
            from: try realCoord.mediaStageSnapshotEnvelope(paneId: realPaneId).json
        )
        XCTAssertEqual(lateSettledSnap.positionMs, 0, "Real Rust Coordinator MediaStage must ignore late restorePositionSettled after explicit Seek(0)")
        XCTAssertEqual(lateSettledSnap.positionIsExplicit, true)
        // Drain close directives emitted by realCoord.close() via ordered observeMediaStage stream.
        let realAckTask: Task<Void, Never> = {
            guard let obs = try? realCoord.observeMediaStage(paneId: realPaneId),
                  let updates = try? obs.updates()
            else { return Task {} }
            return Task {
                var done = Set<HostTask>()
                do {
                    for try await env in updates {
                        guard let snap = try? UiJson.decode(MediaStageSnapshot.self, from: env.json) else { continue }
                        for pending in snap.pendingWork where !done.contains(pending.identity) {
                            let reply: String?
                            switch pending.work {
                            case .stopAudio: reply = #"{"kind":"audio_stopped","error":null}"#
                            case .releaseSurfaces: reply = #"{"kind":"surfaces_released","error":null}"#
                            case .awaitBackendClose: reply = #"{"kind":"backend_closed","acknowledged":true,"error":null}"#
                            default: reply = nil
                            }
                            if let reply {
                                done.insert(pending.identity)
                                _ = try? await realCoord.completeMediaStageWorkTwoPhaseJson(paneId: realPaneId, task: pending.identity.native, replyJson: reply)
                                _ = try? realCoord.acknowledgeMediaStageWork(paneId: realPaneId, task: pending.identity.native)
                            }
                        }
                        if case .closed = snap.closePhase { break }
                    }
                } catch {}
                updates.cancel()
            }
        }()
        _ = try await realCoord.close()
        await realAckTask.value
        _ = try await realApp.close()
        _ = try await realLib.close()
    }

    private func mountPagedList(_ driver: ContractViewDriver) async throws -> ViewPaneViewController {
        let app = ContractAppDriver(
            workspace: ContractWorkspaceDriver(initial: makeSplitWorkspace()),
            views: ["sess-view-1": driver]
        )
        let host = try await UiHostController.open(appDriver: app)
        self.host = host
        let pane = ViewPaneViewController(
            host: host, tabId: "tab-main", paneId: "pane-view-1",
            sessionId: "sess-view-1", viewId: "recent_imports"
        )
        _ = try mountInWindow(pane, size: CGSize(width: 960, height: 530))
        try await eventually { pane.currentSnapshot != nil }
        pane.view.layoutIfNeeded()
        return pane
    }

    private func scrollList(_ pane: ViewPaneViewController, to index: IndexPath, offset: CGFloat) throws {
        let list = pane.compactListCollectionView
        list.layoutIfNeeded()
        let top = try XCTUnwrap(list.layoutAttributesForItem(at: index)).frame.minY
        list.setContentOffset(CGPoint(x: 0, y: top + offset), animated: false)
        list.layoutIfNeeded()
        pane.scrollViewDidScroll(list)
    }

    func testListRetainsVisibleMenuAndOffsetAcrossVersionAndWindowChanges() async throws {
        let day = "2026-12-18"
        let section = SectionSnapshot(sectionId: day, level: 0, label: day, path: [day],
                                      continuedFromPrevious: false, totalItems: 96)
        let rate = AvailableAction(key: "work.rate", scope: .row, enabled: true, disabledReason: nil, input: "stars")
        func rows(start: Int, version: UInt32) -> [ViewRow] {
            let stamp = [ItemPeerVersion(peerId: "18446744073709551615", counter: version)]
            return (start..<(start + 64)).map { index in
                ViewRow(rowId: "r\(index)", workId: "w\(index)", groupPath: [day], title: "Row \(index)",
                        availableActions: [rate], workVersion: stamp)
            }
        }
        let initial = ViewSnapshot(sessionId: "sess-view-1", viewId: "recent_imports", title: "Recent",
                                   sections: [section], rows: rows(start: 0, version: 1), totalRows: 96)
        let driver = ContractViewDriver(initial: initial)
        let pane = try await mountPagedList(driver)
        let app = try XCTUnwrap(pane.host.appDriver as? ContractAppDriver)
        let list = pane.compactListCollectionView
        let path = IndexPath(item: 32, section: 0)
        try scrollList(pane, to: path, offset: 11)
        let cell = try XCTUnwrap(list.cellForItem(at: path))
        let button = try XCTUnwrap(findView(withAccessibilityId: "trove.row.action.r32.work.rate", in: cell) as? UIButton)
        let menu = try XCTUnwrap(button.menu)
        let choice = try XCTUnwrap(menu.children.first as? UIAction)

        // Refresh the same window, evict an uneven prefix, then prepend it again.
        let windows: [(Int, UInt32)] = [(0, 2), (17, 3), (0, 4)]
        for (start, version) in windows {
            let next = rows(start: start, version: version)
            try driver.pushCustomSnapshot { old in
                ViewSnapshot(sessionId: old.sessionId, viewId: old.viewId, title: old.title,
                             generation: old.generation, sections: old.sections, rows: next,
                             selection: "r32", totalRows: 96, listColumns: old.listColumns)
            }
            try await eventually { pane.currentSnapshot?.rows.first?.workVersion?.first?.counter == version }
            list.layoutIfNeeded()
            let position = IndexPath(item: 32 - start, section: 0)
            XCTAssertEqual(pane.renderedSections.first?.rows, next)
            XCTAssertTrue(list.cellForItem(at: position) === cell)
            XCTAssertTrue(findView(withAccessibilityId: "trove.row.action.r32.work.rate", in: cell) === button)
            XCTAssertTrue(button.menu === menu)
            XCTAssertEqual(cell.accessibilityIdentifier, "trove.view.list.row.r32")
            XCTAssertEqual(list.contentOffset.y - cell.frame.minY, 11, accuracy: 0.5)
        }
        XCTAssertEqual(pane.staleCollectionRequestCount, 0)
        app.actionCenter.setWorkState(workId: "w32", rating100: nil, versionCounter: 4)
        button.sendAction(choice)
        try await eventually { app.actionCenter.currentRating(for: "w32") == 100 }
        XCTAssertEqual(app.actionCenter.rowActionDispatches.map { $0.rowId }, ["r32"])
    }

    func testRetainedRatingMenusCheckLiveTargetBeforeSwiftConsumesReplacement() async throws {
        let rate = AvailableAction(key: "work.rate", scope: .row, enabled: true, disabledReason: nil, input: "stars")
        func row(work: String?, binding: String = "binding-a", version: UInt32 = 1) -> ViewRow {
            ViewRow(rowId: "group/file", itemId: "file", workId: work,
                    binding: RowBinding(bindingId: binding, fileId: "file"), title: "File",
                    availableActions: [rate], workVersion: [ItemPeerVersion(peerId: "1", counter: version)])
        }
        let original = row(work: "a")
        func page(_ row: ViewRow) -> ViewSnapshot {
            ViewSnapshot(sessionId: "sess-view-1", viewId: "recent_imports", title: "Similar",
                         sourceKind: .similar, rows: [row])
        }
        let driver = ContractViewDriver(initial: page(original))
        let pane = try await mountPagedList(driver)
        let app = try XCTUnwrap(pane.host.appDriver as? ContractAppDriver)
        let list = pane.compactListCollectionView
        list.layoutIfNeeded()
        let button = try XCTUnwrap(findView(withAccessibilityId: "trove.row.action.group/file.work.rate", in: list) as? UIButton)
        let choice = try XCTUnwrap(button.menu?.children.first as? UIAction)
        let menu = try XCTUnwrap(pane.rowContextMenu(in: list, at: IndexPath(item: 0, section: 0)))
        let rating = try XCTUnwrap(menu.children.compactMap { $0 as? UIMenu }.first)
        let contextChoice = try XCTUnwrap(rating.children[1] as? UIAction)
        var errors: [String] = []
        pane.host.onErrorPresented = { errors.append($0) }

        // Advance the writer without publishing the state stream. The retained menu and
        // Swift's own identity guard still see A throughout these dispatches.
        driver.stageSnapshot(page(row(work: "b")))
        button.sendAction(choice)
        try await eventually { errors.count == 1 }
        driver.stageSnapshot(page(row(work: "a", binding: "binding-b")))
        button.sendAction(contextChoice)
        try await eventually { errors.count == 2 }
        driver.stageSnapshot(page(row(work: nil)))
        button.sendAction(choice)
        try await eventually { errors.count == 3 }
        XCTAssertEqual(errors, Array(repeating: "Row target changed", count: 3))
        XCTAssertEqual(pane.currentSnapshot?.rows.first, original)
        XCTAssertTrue(app.actionCenter.rowActionDispatches.isEmpty)
        XCTAssertTrue(app.actionCenter.committedReceipts.isEmpty)
        XCTAssertNil(app.actionCenter.currentRating(for: "a"))
        XCTAssertNil(app.actionCenter.currentRating(for: "b"))

        let updated = row(work: "a", version: 2)
        try driver.pushCustomSnapshot { _ in page(updated) }
        try await eventually { pane.currentSnapshot?.rows.first == updated }
        // The menu was created at v1, Swift sees v2 and the writer is already at v3.
        driver.stageSnapshot(page(row(work: "a", version: 3)))
        app.actionCenter.setWorkState(workId: "a", rating100: nil, versionCounter: 3)
        button.sendAction(contextChoice)
        try await eventually { app.actionCenter.currentRating(for: "a") == 80 }
        XCTAssertEqual(app.actionCenter.committedReceipts.map(\.workId), ["a"])
        XCTAssertEqual(app.actionCenter.committedReceipts.first?.confirmedVersion.first?.counter, 4)
    }

    func testListRebindsChangedContentAndPermissionsEvenWithSameRowID() async throws {
        let column = ListColumnSpec(fieldKey: "work.title", label: "Title", width: 240, minWidth: 140,
                                    sortable: true, compactPriority: 0)
        func row(_ title: String, enabled: Bool = true, work: String = "original") -> ViewRow {
            let rate = AvailableAction(key: "work.rate", scope: .row, enabled: enabled, disabledReason: nil, input: "stars")
            return ViewRow(rowId: "same", workId: work, title: title, availableActions: [rate],
                           workVersion: [ItemPeerVersion(peerId: "1", counter: 1)])
        }
        let initial = ViewSnapshot(
            sessionId: "sess-view-1", viewId: "recent_imports", title: "Recent", rows: [row("Before")],
            listColumns: ListColumnsLayoutSnapshot(minWideWidth: 200, visibleColumns: [column])
        )
        let driver = ContractViewDriver(initial: initial)
        let pane = try await mountPagedList(driver)
        let app = try XCTUnwrap(pane.host.appDriver as? ContractAppDriver)
        let list = pane.compactListCollectionView
        func button() throws -> UIButton {
            list.layoutIfNeeded()
            return try XCTUnwrap(findView(withAccessibilityId: "trove.row.action.same.work.rate", in: list) as? UIButton)
        }
        func update(_ replacement: ViewRow) async throws {
            try driver.pushCustomSnapshot { old in
                ViewSnapshot(sessionId: old.sessionId, viewId: old.viewId, title: old.title,
                             generation: old.generation, rows: [replacement], listColumns: old.listColumns)
            }
            try await eventually { pane.currentSnapshot?.rows.first == replacement }
            list.layoutIfNeeded()
        }
        let original = try button()
        let oldChoice = try XCTUnwrap(original.menu?.children.first as? UIAction)
        try await update(row("After"))
        let label = try XCTUnwrap(findView(withAccessibilityId: "trove.view.list.row.same.col.work.title", in: list) as? UILabel)
        XCTAssertEqual(label.text?.trimmingCharacters(in: .whitespaces), "After")
        try await update(row("After", enabled: false))
        XCTAssertFalse(try button().isEnabled)
        try await update(row("After"))
        XCTAssertTrue(try button().isEnabled)
        try await update(row("After", work: "replacement"))
        let rebound = try button()
        XCTAssertTrue(rebound.isEnabled)
        original.sendAction(oldChoice)
        rebound.sendAction(try XCTUnwrap(rebound.menu?.children.first as? UIAction))
        try await eventually { app.actionCenter.currentRating(for: "replacement") == 100 }
        XCTAssertEqual(app.actionCenter.rowActionDispatches.count, 1)
    }

    func testGroupedPageAppendPreservesLiveFirstRowBeforeTrailingViewportReport() async throws {
        let dates = ["2026-12-18", "2026-12-17"]
        let sections = dates.map {
            SectionSnapshot(sectionId: $0, level: 0, label: $0, path: [$0], continuedFromPrevious: false,
                            totalItems: $0 == dates[0] ? 32 : 96)
        }
        let rows = (1...128).map { i in
            ViewRow(rowId: "r\(i)", groupPath: [dates[i <= 32 ? 0 : 1]], title: "Row \(i)")
        }
        let initial = ViewSnapshot(
            sessionId: "sess-view-1", viewId: "recent_imports", title: "Recent",
            sections: sections, rows: Array(rows.prefix(64)), hasNext: true, totalRows: 128
        )
        let driver = ContractViewDriver(initial: initial, pagedDataset: rows)
        let pane = try await mountPagedList(driver)
        let list = pane.compactListCollectionView
        XCTAssertEqual(list.numberOfSections, 2)
        let (hold, release) = AsyncStream<Void>.makeStream()
        defer { release.finish() }
        driver.viewportReplyGate.withLock { $0 = ("r35", hold) }
        try scrollList(pane, to: IndexPath(item: 2, section: 1), offset: 4)
        try await eventually { driver.reportedViewportAnchors.last?.firstVisibleRowId == "r35" }
        let live = IndexPath(item: 16, section: 1)
        try scrollList(pane, to: live, offset: 11)
        try await eventually { pane.currentSnapshot?.rows.count == 128 }
        XCTAssertEqual(pane.currentSnapshot?.anchor?.rowId, "r35")
        list.layoutIfNeeded()
        let cell = try XCTUnwrap(list.cellForItem(at: live))
        XCTAssertEqual(cell.accessibilityIdentifier, "trove.view.list.row.r49")
        XCTAssertEqual(list.contentOffset.y - cell.frame.minY, 11, accuracy: 0.5)
        release.finish()
        try await eventually { driver.reportedViewportAnchors.last?.firstVisibleRowId == "r49" }
        XCTAssertEqual(list.contentOffset.y - cell.frame.minY, 11, accuracy: 0.5)
    }

    func testImmediateSearchFlushesThirdPageBeforeEnterAndRestoresAfterLoading() async throws {
        let rows = (1...192).map { ViewRow(rowId: "r\($0)", title: "Row \($0)") }
        let initial = ViewSnapshot(
            sessionId: "sess-view-1", viewId: "recent_imports", title: "Recent",
            rows: rows, residentPageCount: 3, totalRows: 192
        )
        let driver = ContractViewDriver(initial: initial, pagedDataset: rows)
        let pane = try await mountPagedList(driver)
        let (hold, release) = AsyncStream<Void>.makeStream()
        defer { release.finish() }
        driver.viewportReplyGate.withLock { $0 = ("r35", hold) }
        try scrollList(pane, to: IndexPath(item: 34, section: 0), offset: 4)
        try await eventually { driver.reportedViewportAnchors.last?.firstVisibleRowId == "r35" }
        let start = driver.receivedIntents.count
        try scrollList(pane, to: IndexPath(item: 149, section: 0), offset: 13)
        pane.focusSearchBar()
        release.finish()
        try await eventually { pane.currentSnapshot?.search.inputExpanded == true && pane.inlineSearchTextField.isFirstResponder }
        let order = driver.receivedIntents.dropFirst(start).filter { $0 == "set_viewport_anchor" || $0 == "enter_search" }
        XCTAssertEqual(order, ["set_viewport_anchor", "enter_search"])
        XCTAssertEqual(driver.reportedViewportAnchors.last?.firstVisibleRowId, "r150")
        XCTAssertEqual(driver.reportedViewportAnchors.last?.pixelOffset, 13)
        pane.inlineSearchTextField.text = "Row"
        pane.handleSearchTextEdited(immediateDebounceForTesting: true)
        try await eventually { pane.currentSnapshot?.search.isActive == true }
        // The same row is a hit at another offset. Loading must not consume the saved offset.
        try driver.pushCustomSnapshot { old in
            ViewSnapshot(sessionId: old.sessionId, viewId: old.viewId, title: old.title,
                         generation: 2, rows: Array(rows[140...]), search: old.search)
        }
        try await eventually { pane.currentSnapshot?.generation == 2 }
        try scrollList(pane, to: IndexPath(item: 9, section: 0), offset: 2)
        try await eventually {
            let report = driver.reportedViewportAnchors.last
            return report?.firstVisibleRowId == "r150" && report?.pixelOffset == 2
        }
        pane.exitSearch()
        try await eventually { pane.currentSnapshot?.phase == .loading }
        let saved = try XCTUnwrap(pane.currentSnapshot?.anchor)
        XCTAssertEqual(saved.rowId, "r150")
        let pageStart = try XCTUnwrap(rows.firstIndex { $0.rowId == saved.rowId }) / 64 * 64
        try driver.pushCustomSnapshot { old in
            ViewSnapshot(sessionId: old.sessionId, viewId: old.viewId, title: old.title,
                         generation: old.generation, rows: Array(rows[pageStart..<(pageStart + 64)]), anchor: saved)
        }
        try await eventually { pane.currentSnapshot?.phase == .ready }
        let list = pane.compactListCollectionView
        list.layoutIfNeeded()
        let cell = try XCTUnwrap(list.cellForItem(at: IndexPath(item: 21, section: 0)))
        XCTAssertEqual(cell.accessibilityIdentifier, "trove.view.list.row.r150")
        XCTAssertEqual(list.contentOffset.y - cell.frame.minY, 13, accuracy: 0.5)
    }

    // MARK: Wave S4A-4 (A02/A03/A04/A07/E02): Gallery Anchor, Page-4 Eviction Compensation & Column Search/Bidirectional Paging

    func testS4AA02A03A04A07E02GalleryViewportAnchorPage4EvictionCompensationAndColumnSearchBidirectionalPaging() async throws {
        // Part 1: Gallery scroll reports firstVisibleRowId + pixelOffset to Rust, AND Page-4 sliding-window eviction
        // in List preserves exact visible row screen Y (ZERO visual jump!) for an unselected user!
        let allRows: [ViewRow] = (1...256).map { idx in
            ViewRow(rowId: String(format: "row-%03d", idx), workId: "work-\(idx)", title: "Work #\(idx)")
        }
        let initialListSnap = ViewSnapshot(
            sessionId: "sess-evict", viewId: "recent_imports", title: "Recent Imports",
            generation: 1, phase: .ready, layout: .list,
            rows: Array(allRows[0..<192]),
            selection: nil, // Explicitly UNSELECTED user!
            anchor: nil,
            hasPrevious: false, hasNext: true, residentPageCount: 3, totalRows: 256
        )
        let paneList = Pane(paneId: "pane-evict", kind: .view(ViewPaneState(
            sessionId: "sess-evict", context: ViewPaneContext(viewId: "recent_imports", layout: .list)
        )))
        let wsList = WorkspaceSnapshot(
            workspaceId: "ws-evict", activeTabId: "tab-evict", activeFixedEntry: nil, focusedPaneId: "pane-evict",
            activeAudioPaneId: nil, iconOnlyTabs: [], normalTabs: ["tab-evict"], unpinnedTabs: [], fixedBottom: [],
            tabs: ["tab-evict": WorkspaceTab(
                tabId: "tab-evict", title: "Recent", pinState: .normal,
                kind: .independent(viewId: "recent_imports"), root: .leaf(paneList)
            )],
            closed: false
        )
        let listDriver = ContractViewDriver(initial: initialListSnap, pagedDataset: allRows, pageSize: 64, maxResidentPages: 3)
        let host = try await UiHostController.open(appDriver: ContractAppDriver(workspace: ContractWorkspaceDriver(initial: wsList), views: ["sess-evict": listDriver]))
        self.host = host
        let root = WorkspaceRootViewController(host: host, layoutChrome: .zeroDividerNet)
        _ = try mountInWindow(root, size: CGSize(width: 960, height: 600))
        try await eventually { root.paneTreeController.viewPaneController(for: "pane-evict")?.currentSnapshot?.rows.count == 192 }
        let vp = try XCTUnwrap(root.paneTreeController.viewPaneController(for: "pane-evict"))

        // The first 192 rows can arrive before the measured width hides the sticky
        // header. Compare two equal viewports, including partially visible rows.
        try await eventually {
            root.view.layoutIfNeeded()
            let width = vp.compactListCollectionView.bounds.width
            guard let columns = vp.currentSnapshot?.listColumns, width > 0 else { return false }
            return columns.availableWidth == width && columns.isCompact == (width < columns.minWideWidth)
                && vp.stickyListHeader.isHidden == columns.isCompact
        }
        let pageSizeBefore = vp.compactListCollectionView.bounds.size

        // Scroll unselected List down near bottom of Page 3 so `row-170` (index 169) is visibly positioned with a sub-row offset!
        vp.compactListCollectionView.layoutIfNeeded()
        let anchorIndexBefore = IndexPath(item: 169, section: 0) // row-170
        let cellTopBefore = try XCTUnwrap(vp.compactListCollectionView.layoutAttributesForItem(at: anchorIndexBefore)?.frame.minY)
        let desiredOffsetY = cellTopBefore + 14.0 // 14pt scrolled into row-170 -> savedDelta = -14.0
        vp.compactListCollectionView.setContentOffset(CGPoint(x: 0, y: desiredOffsetY), animated: false)
        vp.compactListCollectionView.layoutIfNeeded()
        let savedVisualDelta = cellTopBefore - vp.compactListCollectionView.contentOffset.y
        // UICollectionView may reassign a cell to a prefetched path during the batch.
        // Capture the rendered identity and position, not a reference to a reusable cell.
        func visibleRows() throws -> [String: CGFloat] {
            let list = vp.compactListCollectionView
            var positions: [String: CGFloat] = [:]
            for path in list.indexPathsForVisibleItems {
                let cell = try XCTUnwrap(list.cellForItem(at: path))
                let id = try XCTUnwrap(cell.accessibilityIdentifier)
                let row = try XCTUnwrap(vp.currentSnapshot?.rows[path.item])
                XCTAssertEqual(id, "trove.view.list.row." + row.rowId)
                XCTAssertNil(positions.updateValue(cell.frame.minY - list.contentOffset.y, forKey: id))
            }
            return positions
        }
        let beforePage = try visibleRows()
        XCTAssertNotNil(beforePage["trove.view.list.row.row-170"])

        XCTAssertEqual(savedVisualDelta, -14, accuracy: 1, "The fixture must start inside the row")

        // Trigger Page 4 load -> Page 1 (`row-001..row-064`) evicts, window shifts to `row-065..row-256`!
        _ = await host.dispatchView(sessionId: "sess-evict", .requestPage(direction: .next))
        try await eventually { vp.currentSnapshot?.rows.first?.rowId == "row-065" && vp.currentSnapshot?.rows.last?.rowId == "row-256" }
        vp.compactListCollectionView.layoutIfNeeded()

        // Locate `row-170` in the post-eviction window (now at index 169 - 64 = 105) and verify ZERO visual jump!
        let newIdx = try XCTUnwrap(vp.currentSnapshot?.rows.firstIndex(where: { $0.rowId == "row-170" }))
        let cellTopAfter = try XCTUnwrap(vp.compactListCollectionView.layoutAttributesForItem(at: IndexPath(item: newIdx, section: 0))?.frame.minY)
        let visualDeltaAfter = cellTopAfter - vp.compactListCollectionView.contentOffset.y
        let visibleAnchor = try XCTUnwrap(vp.compactListCollectionView.cellForItem(at: IndexPath(item: newIdx, section: 0)))
        XCTAssertEqual(visibleAnchor.accessibilityIdentifier, "trove.view.list.row.row-170")
        XCTAssertEqual(vp.compactListCollectionView.bounds.size, pageSizeBefore)
        let afterPage = try visibleRows()
        XCTAssertEqual(Set(beforePage.keys), Set(afterPage.keys))
        for (id, position) in beforePage {
            XCTAssertEqual(try XCTUnwrap(afterPage[id]), position, accuracy: 1.0, id)
        }
        XCTAssertEqual(vp.staleCollectionRequestCount, 0)
        XCTAssertEqual(visualDeltaAfter, savedVisualDelta, accuracy: 1.0,
                       "A03/E02: Page-4 eviction MUST compensate contentOffset so visible row-170 stays at the exact same screen Y (zero jump)")

        // A pending safe-area update may arrive immediately after a window
        // shift. It may resize the pane but must not scroll its content again.
        let originalInsets = vp.additionalSafeAreaInsets
        let list = vp.compactListCollectionView
        let originalTop = list.convert(list.bounds, to: vp.view).minY
        var changedInsets = originalInsets
        changedInsets.top += max(0, originalTop - vp.view.safeAreaInsets.top) + 14
        vp.additionalSafeAreaInsets = changedInsets
        vp.view.layoutIfNeeded()
        list.layoutIfNeeded()
        XCTAssertGreaterThanOrEqual(list.convert(list.bounds, to: vp.view).minY,
                                    vp.view.safeAreaLayoutGuide.layoutFrame.minY,
                                    "The pane must still keep the row clear of the safe area")
        let topWithInsets = try XCTUnwrap(list.layoutAttributesForItem(at: IndexPath(item: newIdx, section: 0))?.frame.minY)
        XCTAssertEqual(topWithInsets - list.contentOffset.y, savedVisualDelta, accuracy: 1,
                       "A safe-area change must preserve the compensated row offset")
        vp.additionalSafeAreaInsets = originalInsets
        vp.view.layoutIfNeeded()
        list.layoutIfNeeded()
        XCTAssertEqual(try XCTUnwrap(list.layoutAttributesForItem(at: IndexPath(item: newIdx, section: 0))).frame.minY
                       - list.contentOffset.y, savedVisualDelta, accuracy: 1)

        // Switch to Gallery mode -> scroll -> verify Gallery reports BOTH `firstVisibleRowId` AND finite `pixelOffset` to Rust!
        _ = await host.dispatchView(sessionId: "sess-evict", .setLayout(layout: .gallery))
        try await eventually { vp.currentSnapshot?.layout == .gallery }
        vp.galleryGridCollectionView.layoutIfNeeded()
        let reportsBeforeScroll = listDriver.reportedViewportAnchors.count
        for y in stride(from: 20, through: 220, by: 20) {
            vp.galleryGridCollectionView.setContentOffset(CGPoint(x: 0, y: CGFloat(y)), animated: false)
            vp.galleryGridCollectionView.layoutIfNeeded()
            vp.scrollViewDidScroll(vp.galleryGridCollectionView)
        }
        let galleryTargetY: CGFloat = 240.0
        vp.galleryGridCollectionView.setContentOffset(CGPoint(x: 0, y: galleryTargetY), animated: false)
        vp.galleryGridCollectionView.layoutIfNeeded()
        vp.scrollViewDidScroll(vp.galleryGridCollectionView)
        let finalAnchor = try XCTUnwrap(vp.lastKnownViewportAnchor)
        try await eventually {
            let last = listDriver.reportedViewportAnchors.last
            return last?.firstVisibleRowId == finalAnchor.firstVisibleRowId && last?.pixelOffset == finalAnchor.pixelOffset
        }
        XCTAssertEqual(listDriver.reportedViewportAnchors.count, reportsBeforeScroll + 1)
        let galleryAnchor = try XCTUnwrap(host.viewViewportAnchor(sessionId: "sess-evict"))
        XCTAssertFalse(galleryAnchor.firstVisibleRowId.isEmpty, "A07: Gallery scroll must report firstVisibleRowId to Rust")
        XCTAssertTrue(galleryAnchor.pixelOffset.isFinite, "A07: Gallery scroll must report finite pixelOffset to Rust")

        // Part 2: Column mode active search rendering, search pagination (`ColumnRequestPage` / `ColumnRequestPrevPage`),
        // directory column bidirectional paging, and restoring deep directory columns + scroll anchor on search exit!
        let dirCol0Rows: [ViewRow] = (1...256).map { i in
            ViewRow(rowId: String(format: "dir-%03d", i), binding: RowBinding(isDirectory: true), title: "Dir \(i)")
        }
        let dirCol1Rows: [ViewRow] = (1...30).map { i in
            ViewRow(rowId: "sub-\(i)", binding: RowBinding(isDirectory: false), title: "SubFile \(i)")
        }
        let searchHits: [ViewRow] = (1...140).map { i in
            ViewRow(rowId: String(format: "hit-%03d", i), workId: "w-hit-\(i)", title: "UniqueHit \(i)")
        }
        let deepNav = ColumnNavigatorSnapshot(
            breadcrumbCollapsedAncestors: [],
            visibleColumnIndices: [0, 1],
            columns: [
                ColumnState(
                    columnIndex: 0, title: "Root", path: [], rows: Array(dirCol0Rows[0..<192]),
                    selection: "dir-010", hasMore: true, hasPrev: false, windowStartIndex: 0, residentPageCount: 3
                ),
                ColumnState(
                    columnIndex: 1, title: "Dir 10", path: ["Dir 10"], rows: dirCol1Rows,
                    selection: "sub-5", hasMore: false, hasPrev: false, windowStartIndex: 0, residentPageCount: 1
                ),
            ],
            inspectorFile: nil
        )
        let colSnap = ViewSnapshot(
            sessionId: "sess-col-s4a", viewId: "native", title: "Native",
            sourceKind: .directory, layout: .column, columnNavigator: deepNav
        )
        let paneCol = Pane(paneId: "pane-col-s4a", kind: .view(ViewPaneState(
            sessionId: "sess-col-s4a", context: ViewPaneContext(viewId: "native", layout: .column)
        )))
        let wsCol = WorkspaceSnapshot(
            workspaceId: "ws-col-s4a", activeTabId: "tab-col-s4a", activeFixedEntry: nil, focusedPaneId: "pane-col-s4a",
            activeAudioPaneId: nil, iconOnlyTabs: [], normalTabs: ["tab-col-s4a"], unpinnedTabs: [], fixedBottom: [],
            tabs: ["tab-col-s4a": WorkspaceTab(
                tabId: "tab-col-s4a", title: "Native", pinState: .normal,
                kind: .independent(viewId: "native"), root: .leaf(paneCol)
            )],
            closed: false
        )
        let colDriver = ContractViewDriver(
            initial: colSnap,
            searchPagedDataset: searchHits,
            columnPagedDatasets: [0: dirCol0Rows],
            pageSize: 64,
            maxResidentPages: 3
        )
        let colHost = try await UiHostController.open(appDriver: ContractAppDriver(workspace: ContractWorkspaceDriver(initial: wsCol), views: ["sess-col-s4a": colDriver]))
        let colRoot = WorkspaceRootViewController(host: colHost, layoutChrome: .zeroDividerNet)
        _ = try mountInWindow(colRoot, size: CGSize(width: 1200, height: 600))
        try await eventually { colRoot.paneTreeController.viewPaneController(for: "pane-col-s4a")?.renderedColumnCount == 2 }
        let colVP = try XCTUnwrap(colRoot.paneTreeController.viewPaneController(for: "pane-col-s4a"))
        colVP.view.layoutIfNeeded()

        // Directory column 0: scroll to bottom -> triggers `ColumnRequestPage` (Page 4 -> window shifts to dir-065..dir-256)!
        let dir0Table = try XCTUnwrap(colVP.columnTableView(at: 0))
        dir0Table.layoutIfNeeded()
        dir0Table.setContentOffset(CGPoint(x: 0, y: max(0, dir0Table.contentSize.height - dir0Table.bounds.height)), animated: false)
        colVP.evaluateColumnPagination(at: 0)
        try await eventually {
            colVP.currentSnapshot?.columnNavigator?.columns.first?.rows.first?.rowId == "dir-065"
                && colVP.currentSnapshot?.columnNavigator?.columns.first?.hasPrev == true
        }

        // Scroll back to top of directory column 0 -> triggers `ColumnRequestPrevPage` (window returns to dir-001..dir-192)!
        dir0Table.layoutIfNeeded()
        dir0Table.setContentOffset(.zero, animated: false)
        colVP.evaluateColumnPagination(at: 0)
        try await eventually {
            colVP.currentSnapshot?.columnNavigator?.columns.first?.rows.first?.rowId == "dir-001"
                && colDriver.receivedIntents.contains("column_request_prev_page")
        }

        // Set a distinct scroll anchor on Column 0 (`y = 220`) before entering search!
        dir0Table.layoutIfNeeded()
        dir0Table.setContentOffset(CGPoint(x: 0, y: 220), animated: false)

        // Enter & submit search while in Column mode -> renders active search column (`Search: UniqueHit`) with 64 hits!
        _ = await colHost.dispatchView(sessionId: "sess-col-s4a", .enterSearch)
        _ = await colHost.dispatchView(sessionId: "sess-col-s4a", .updateSearchText(text: "UniqueHit"))
        _ = await colHost.dispatchView(sessionId: "sess-col-s4a", .submitSearch)
        try await eventually {
            colVP.renderedColumnCount == 1
                && colVP.columnTableView(at: 0)?.numberOfRows(inSection: 0) == 64
                && colVP.visibleBreadcrumbText?.contains("Search: UniqueHit") == true
        }

        // Paginate search results in Column mode via bottom scroll -> `ColumnRequestPage` loads Page 2 (128 hits)!
        let searchTable = try XCTUnwrap(colVP.columnTableView(at: 0))
        searchTable.layoutIfNeeded()
        searchTable.setContentOffset(CGPoint(x: 0, y: max(0, searchTable.contentSize.height - searchTable.bounds.height)), animated: false)
        colVP.evaluateColumnPagination(at: 0)
        try await eventually {
            colVP.columnTableView(at: 0)?.numberOfRows(inSection: 0) == 128
        }

        // Exit search -> restores exact prior 2 deep directory columns, selection, AND scroll anchor (`y ≈ 220`)!
        colVP.exitSearch()
        try await eventually {
            colVP.renderedColumnCount == 2
                && colVP.currentSnapshot?.columnNavigator?.columns.last?.title == "Dir 10"
                && colVP.currentSnapshot?.columnNavigator?.columns.last?.selection == "sub-5"
        }
        let restoredDir0Table = try XCTUnwrap(colVP.columnTableView(at: 0))
        XCTAssertEqual(restoredDir0Table.contentOffset.y, 220, accuracy: 2.0,
                       "A04/A07: Exiting Column search MUST restore prior directory column scroll anchor")

        // P1-6: Deep active column on Page 4+ (`dir-210`), enter search, exit search while post-search refresh
        // resets column 0 back to Page 1 (`dir-001..dir-064`, `hasMore: true`) -> Swift MUST retain anchor,
        // automatically page forward via `ColumnRequestPage` until `dir-210` enters window, and restore exact offset!
        restoredDir0Table.layoutIfNeeded()
        restoredDir0Table.setContentOffset(CGPoint(x: 0, y: max(0, restoredDir0Table.contentSize.height - restoredDir0Table.bounds.height)), animated: false)
        colVP.evaluateColumnPagination(at: 0)
        try await eventually {
            colVP.currentSnapshot?.columnNavigator?.columns.first?.rows.first?.rowId == "dir-065"
                && colVP.currentSnapshot?.columnNavigator?.columns.first?.rows.contains(where: { $0.rowId == "dir-210" }) == true
        }
        let page4Rows = try XCTUnwrap(colVP.currentSnapshot?.columnNavigator?.columns.first?.rows)
        let dir210IdxBefore = try XCTUnwrap(page4Rows.firstIndex(where: { $0.rowId == "dir-210" }))
        let dir210RectBefore = restoredDir0Table.rectForRow(at: IndexPath(row: dir210IdxBefore, section: 0))
        let targetPage4OffsetY = dir210RectBefore.minY + 6.0
        restoredDir0Table.setContentOffset(CGPoint(x: 0, y: targetPage4OffsetY), animated: false)
        restoredDir0Table.layoutIfNeeded()
        let expectedDir210DeltaY = dir210RectBefore.minY - restoredDir0Table.contentOffset.y

        colDriver.setResetColumnToPage1OnExitSearch(true)
        _ = await colHost.dispatchView(sessionId: "sess-col-s4a", .enterSearch)
        _ = await colHost.dispatchView(sessionId: "sess-col-s4a", .updateSearchText(text: "UniqueHit"))
        _ = await colHost.dispatchView(sessionId: "sess-col-s4a", .submitSearch)
        try await eventually { colVP.renderedColumnCount == 1 }

        colVP.exitSearch()
        try await eventually {
            colVP.renderedColumnCount == 2
                && colVP.currentSnapshot?.columnNavigator?.columns.first?.rows.contains(where: { $0.rowId == "dir-210" }) == true
        }
        let finalDir0Table = try XCTUnwrap(colVP.columnTableView(at: 0))
        finalDir0Table.layoutIfNeeded()
        let finalRows = try XCTUnwrap(colVP.currentSnapshot?.columnNavigator?.columns.first?.rows)
        let dir210IdxAfter = try XCTUnwrap(finalRows.firstIndex(where: { $0.rowId == "dir-210" }))
        let dir210RectAfter = finalDir0Table.rectForRow(at: IndexPath(row: dir210IdxAfter, section: 0))
        let actualDir210DeltaY = dir210RectAfter.minY - finalDir0Table.contentOffset.y
        XCTAssertEqual(actualDir210DeltaY, expectedDir210DeltaY, accuracy: 2.0,
                       "P1-6: Exiting Column search when post-search refresh resets to Page 1 MUST page forward and restore deep Page-4+ row dir-210")
        _ = await colHost.closeAll()
    }

    // MARK: Wave S4A-5 (A05): Custom View `presentation.columns` (Wide & Compact) & Row `availableActions` Execution

    func testS4AA05ReusedRatingButtonKeepsPresentedMenuBoundToOriginalRow() async throws {
        let cell = CompactListRowCell(frame: CGRect(x: 0, y: 0, width: 300, height: 40))
        var rows: [String] = []
        var payloads: [String?] = []
        func bind(_ id: String, input: String = "stars", readOnly: Bool = false) throws -> UIButton {
            let action = AvailableAction(key: "work.rate", scope: .row, enabled: true, disabledReason: nil, input: input)
            cell.configure(
                row: ViewRow(rowId: id, title: id, availableActions: [action]),
                sourceKind: .works, columnsLayout: ListColumnsLayoutSnapshot(isCompact: true),
                widths: [220], selected: false, isReadOnlyCeiling: readOnly
            ) { rowId, _, payload in
                rows.append(rowId)
                payloads.append(payload)
            }
            return try XCTUnwrap(findView(withAccessibilityId: "trove.row.action.\(id).work.rate", in: cell) as? UIButton)
        }

        let button = try bind("first")
        let oldChoice = try XCTUnwrap(button.menu?.children.first as? UIAction)
        cell.prepareForReuse()
        XCTAssertTrue(try bind("second") === button)
        XCTAssertTrue(button.showsMenuAsPrimaryAction)
        button.sendAction(oldChoice)
        button.sendAction(try XCTUnwrap(button.menu?.children.first as? UIAction))
        XCTAssertEqual(rows, ["first", "second"])
        XCTAssertEqual(payloads, [#"{"stars":5}"#, #"{"stars":5}"#])

        cell.prepareForReuse()
        XCTAssertTrue(try bind("direct", input: "4") === button)
        XCTAssertNil(button.menu)
        XCTAssertFalse(button.showsMenuAsPrimaryAction)
        cell.prepareForReuse()
        XCTAssertTrue(try bind("preset", input: "3") === button)
        XCTAssertEqual(button.configuration?.title, "★3")
        button.sendActions(for: .touchUpInside)
        XCTAssertEqual(rows, ["first", "second", "preset"])
        XCTAssertEqual(payloads, [#"{"stars":5}"#, #"{"stars":5}"#, nil])

        cell.prepareForReuse()
        XCTAssertTrue(try bind("locked", readOnly: true) === button)
        XCTAssertFalse(button.isEnabled)
        button.sendAction(try XCTUnwrap(button.menu?.children.first as? UIAction))
        cell.prepareForReuse()
        XCTAssertTrue(try bind("last") === button)
        XCTAssertTrue(button.isEnabled)
        XCTAssertTrue(button.showsMenuAsPrimaryAction)
        button.sendActions(for: .touchUpInside)
        XCTAssertEqual(rows, ["first", "second", "preset"])
    }

    func testS4AA05RowRatingButtonRequiresExplicitMenuSelection() async throws {
        let initial = ViewSnapshot(sessionId: "sess-view-1", viewId: "recent_imports", title: "Works")
        let driver = ContractViewDriver(initial: initial)
        let app = ContractAppDriver(
            workspace: ContractWorkspaceDriver(initial: makeSplitWorkspace()),
            views: [initial.sessionId: driver]
        )
        let host = try await UiHostController.open(appDriver: app)
        self.host = host
        let pane = ViewPaneViewController(
            host: host, tabId: "tab-main", paneId: "pane-view-1",
            sessionId: initial.sessionId, viewId: initial.viewId
        )
        _ = try mountInWindow(pane, size: CGSize(width: 800, height: 600))
        try await eventually { pane.currentSnapshot != nil }

        func rowButton(id: String, key: String) throws -> UIButton {
            pane.view.layoutIfNeeded()
            pane.compactListCollectionView.layoutIfNeeded()
            let cell = try XCTUnwrap(pane.compactListCollectionView.cellForItem(at: IndexPath(item: 0, section: 0)))
            return try XCTUnwrap(findView(withAccessibilityId: "trove.row.action.\(id).\(key)", in: cell) as? UIButton)
        }

        let cases: [(source: ViewSourceKind, key: String, input: String?, choice: String?, rating: Int64?)] = [
            (.works, "work.clearRating", nil, nil, nil),
            (.works, "work.clear_rating", nil, nil, nil),
            (.works, "work.rate", nil, "1 ★", 20),
            (.works, "work.rate", "stars", "2 ★", 40),
            (.works, "work.rate", "  ", "3 ★", 60),
            (.works, "work.rate", "preset", "4 ★", 80),
            (.search, "work.rate", "stars", "5 ★", 100),
            (.search, "work.rate", "stars", "Clear Rating", nil),
        ]
        for (index, test) in cases.enumerated() {
            let id = "row-\(index)"
            app.actionCenter.setWorkState(workId: id, rating100: 60, versionCounter: 1)
            let row = ViewRow(
                rowId: id, workId: id, title: id,
                availableActions: [AvailableAction(key: test.key, scope: .row, enabled: true, disabledReason: nil, input: test.input)],
                currentRating100: 60, workVersion: app.actionCenter.currentVersion(for: id)
            )
            try driver.pushCustomSnapshot { old in
                ViewSnapshot(sessionId: old.sessionId, viewId: old.viewId, title: old.title,
                             sourceKind: test.source, generation: old.generation + 1, rows: [row])
            }
            try await eventually { pane.currentSnapshot?.rows.first?.rowId == id }
            let button = try rowButton(id: id, key: test.key)
            XCTAssertTrue(button.isEnabled)
            if let choice = test.choice {
                XCTAssertEqual(button.configuration?.title, "★")
                XCTAssertTrue(button.showsMenuAsPrimaryAction)
                let actions = try XCTUnwrap(button.menu).children.compactMap { $0 as? UIAction }
                XCTAssertEqual(actions.map(\.title), ["5 ★", "4 ★", "3 ★", "2 ★", "1 ★", "Clear Rating"])
                button.sendActions(for: [.primaryActionTriggered, .touchUpInside])
                button.sendAction(try XCTUnwrap(actions.first { $0.title == choice }))
            } else {
                XCTAssertNil(button.menu)
                button.sendActions(for: .touchUpInside)
            }
            try await eventually { app.actionCenter.committedReceipts.last?.workId == id }
            let dispatches = app.actionCenter.rowActionDispatches.filter { $0.rowId == id }
            XCTAssertEqual(dispatches.count, 1, "Opening the menu must not dispatch a rating")
            XCTAssertEqual(dispatches.first?.actionKey, test.key)
            let expectedPayload = test.rating.map { #"{"stars":\#($0 / 20)}"# } ?? #"{"clear":true}"#
            XCTAssertEqual(dispatches.first?.payloadJson, expectedPayload)
            XCTAssertEqual(app.actionCenter.currentRating(for: id), test.rating)
        }

        _ = await host.setReadOnlyCeiling(true)
        try await eventually { pane.currentSnapshot?.readOnlyCeiling == true }
        let readOnlyRow = try XCTUnwrap(pane.currentSnapshot?.rows.first)
        XCTAssertFalse(try rowButton(id: readOnlyRow.rowId, key: "work.rate").isEnabled)
    }

    func testS4AA05CustomViewPresentationColumnsWideCompactAndRowAvailableActionsExecution() async throws {
        let defaultWideCols = [
            ListColumnSpec(fieldKey: "work.title", label: "Title", width: 300, minWidth: 280, sortable: true, compactPriority: 0),
            ListColumnSpec(fieldKey: "work.source", label: "Source", width: 110, minWidth: 80, sortable: true, compactPriority: 1),
            ListColumnSpec(fieldKey: "work.rating100", label: "Rating", width: 100, minWidth: 80, sortable: true, compactPriority: 1),
        ]
        let customWideCols = [
            ListColumnSpec(fieldKey: "work.title", label: "Title", width: 300, minWidth: 280, sortable: true, compactPriority: 0),
            ListColumnSpec(fieldKey: "work.rating100", label: "Rating", width: 100, minWidth: 80, sortable: true, compactPriority: 1),
        ]
        let workVer: ItemVersion = [ItemPeerVersion(peerId: "18446744073709551615", counter: 1)]

        let defaultRow = ViewRow(
            rowId: "w-row-1", workId: "work-a05", title: "Sunset Artwork", subtitle: "StudioSource",
            fields: [
                RowFieldValue(key: "work.source", format: .badge, value: .text("StudioSource")),
                RowFieldValue(key: "work.rating100", format: .rating, value: .rating100(60)),
            ],
            availableActions: [],
            currentRating100: 60,
            workVersion: workVer
        )
        // Custom view hides `work.source` (even if `subtitle` still carries `"StudioSource"`!) AND adds row-level `work.rate`!
        let customRow = ViewRow(
            rowId: "w-row-1", workId: "work-a05", title: "Sunset Artwork", subtitle: "StudioSource",
            fields: [
                RowFieldValue(key: "work.rating100", format: .rating, value: .rating100(60)),
            ],
            availableActions: [
                AvailableAction(key: "work.rate", scope: .row, enabled: true, disabledReason: nil, input: "5"),
            ],
            currentRating100: 60,
            workVersion: workVer
        )

        let defaultSnap = ViewSnapshot(
            sessionId: "sess-a05-default", viewId: "view-default", title: "Default Works", sourceKind: .works,
            layout: .list, rows: [defaultRow],
            listColumns: ListColumnsLayoutSnapshot(isCompact: false, showStickyHeader: true, availableWidth: 800, minWideWidth: 440, visibleColumns: defaultWideCols)
        )
        let customSnap = ViewSnapshot(
            sessionId: "sess-a05-custom", viewId: "view-custom", title: "Custom No-Source Works", sourceKind: .works,
            layout: .list, rows: [customRow],
            listColumns: ListColumnsLayoutSnapshot(isCompact: false, showStickyHeader: true, availableWidth: 800, minWideWidth: 360, visibleColumns: customWideCols)
        )

        let paneDefault = Pane(paneId: "pane-a05-def", kind: .view(ViewPaneState(sessionId: "sess-a05-default", context: ViewPaneContext(viewId: "view-default", layout: .list))))
        let paneCustom = Pane(paneId: "pane-a05-cus", kind: .view(ViewPaneState(sessionId: "sess-a05-custom", context: ViewPaneContext(viewId: "view-custom", layout: .list))))
        let ws = WorkspaceSnapshot(
            workspaceId: "ws-a05", activeTabId: "tab-a05", activeFixedEntry: nil, focusedPaneId: "pane-a05-cus",
            activeAudioPaneId: nil, iconOnlyTabs: [], normalTabs: ["tab-a05"], unpinnedTabs: [], fixedBottom: [],
            tabs: ["tab-a05": WorkspaceTab(
                tabId: "tab-a05", title: "Compare", pinState: .normal, kind: .independent(viewId: "view-custom"),
                root: .split(id: "s-a05", axis: .horizontal, ratio: 0.5, first: .leaf(paneDefault), second: .leaf(paneCustom))
            )],
            closed: false
        )

        let defDriver = ContractViewDriver(initial: defaultSnap)
        let cusDriver = ContractViewDriver(initial: customSnap)
        let appDriver = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: ws), views: ["sess-a05-default": defDriver, "sess-a05-custom": cusDriver])
        appDriver.actionCenter.setWorkState(workId: "work-a05", rating100: 60, versionCounter: 1, enforceOcc: true)

        let host = try await UiHostController.open(appDriver: appDriver)
        self.host = host
        let tree = PaneTreeContainerViewController(host: host, layoutChrome: .zeroDividerNet)
        let window = try mountInWindow(tree, size: CGSize(width: 1800, height: 600))
        try await eventually {
            tree.viewPaneController(for: "pane-a05-def")?.currentSnapshot?.rows.count == 1
                && tree.viewPaneController(for: "pane-a05-cus")?.currentSnapshot?.rows.count == 1
        }
        let vpDef = try XCTUnwrap(tree.viewPaneController(for: "pane-a05-def"))
        let vpCus = try XCTUnwrap(tree.viewPaneController(for: "pane-a05-cus"))

        func allLabelTexts(in view: UIView) -> [String] {
            var texts: [String] = []
            if let lbl = view as? UILabel, let t = lbl.text { texts.append(t) }
            for sub in view.subviews { texts.append(contentsOf: allLabelTexts(in: sub)) }
            return texts
        }

        func hasLayout(_ pane: ViewPaneViewController, sessionId: String, compact: Bool) -> Bool {
            guard let snapshot = pane.currentSnapshot, snapshot.sessionId == sessionId else { return false }
            let columns = snapshot.listColumns
            return columns.availableWidth == Double(pane.compactListCollectionView.bounds.width)
                && columns.isCompact == compact && pane.stickyListHeader.isHidden == compact
        }
        try await eventually {
            hasLayout(vpDef, sessionId: defaultSnap.sessionId, compact: false)
                && hasLayout(vpCus, sessionId: customSnap.sessionId, compact: false)
        }

        // 1. WIDE layout comparison: Default shows `"StudioSource"` + `work.source` column; Custom HIDES `"StudioSource"` AND shows row action button!
        vpDef.compactListCollectionView.layoutIfNeeded()
        vpCus.compactListCollectionView.layoutIfNeeded()
        let defWideCell = try XCTUnwrap(vpDef.compactListCollectionView.cellForItem(at: IndexPath(item: 0, section: 0)))
        let cusWideCell = try XCTUnwrap(vpCus.compactListCollectionView.cellForItem(at: IndexPath(item: 0, section: 0)))
        XCTAssertTrue(allLabelTexts(in: defWideCell).joined(separator: " ").contains("StudioSource"), "Default wide row must display work.source")
        XCTAssertFalse(allLabelTexts(in: cusWideCell).joined(separator: " ").contains("StudioSource"), "A05: Custom wide row MUST hide work.source")
        let wideActionBtn = try XCTUnwrap(findView(withAccessibilityId: "trove.row.action.w-row-1.work.rate", in: cusWideCell) as? UIButton)
        XCTAssertTrue(wideActionBtn.isEnabled)
        XCTAssertNil(wideActionBtn.menu)
        XCTAssertFalse(wideActionBtn.showsMenuAsPrimaryAction)
        XCTAssertNil(findView(withAccessibilityId: "trove.row.action.w-row-1.work.rate", in: defWideCell))

        // 2. Tap the custom view's row action button -> executes through ActionCenter & receives a real confirmed write receipt!
        wideActionBtn.sendActions(for: .touchUpInside)
        try await eventually {
            appDriver.actionCenter.committedReceipts.contains(where: { $0.workId == "work-a05" && $0.newRating100 == 100 })
        }
        XCTAssertEqual(appDriver.actionCenter.rowActionDispatches.first?.actionKey, "work.rate")
        XCTAssertNil(appDriver.actionCenter.rowActionDispatches.first?.payloadJson)
        XCTAssertEqual(appDriver.actionCenter.currentRating(for: "work-a05"), 100)

        // Keep both panes above the split minimum but below either list's wide threshold.
        window.frame.size.width = 680
        tree.view.frame = window.bounds
        tree.view.setNeedsLayout()
        tree.view.layoutIfNeeded()
        XCTAssertFalse(tree.isStackedDegradationBarVisible)
        try await eventually {
            hasLayout(vpDef, sessionId: defaultSnap.sessionId, compact: true)
                && hasLayout(vpCus, sessionId: customSnap.sessionId, compact: true)
        }
        vpDef.compactListCollectionView.layoutIfNeeded()
        vpCus.compactListCollectionView.layoutIfNeeded()
        let defCompactCell = try XCTUnwrap(vpDef.compactListCollectionView.cellForItem(at: IndexPath(item: 0, section: 0)))
        let cusCompactCell = try XCTUnwrap(vpCus.compactListCollectionView.cellForItem(at: IndexPath(item: 0, section: 0)))
        XCTAssertTrue(allLabelTexts(in: defCompactCell).joined(separator: " ").contains("StudioSource"), "Default compact row shows work.source when in visibleColumns")
        XCTAssertFalse(allLabelTexts(in: cusCompactCell).joined(separator: " ").contains("StudioSource"), "A05: Custom compact row MUST hide work.source even when subtitle is populated")
        XCTAssertNil(findView(withAccessibilityId: "trove.row.action.w-row-1.work.rate", in: defCompactCell))
        let compactAction = try XCTUnwrap(findView(withAccessibilityId: "trove.row.action.w-row-1.work.rate", in: cusCompactCell) as? UIButton)
        XCTAssertTrue(compactAction.isEnabled)

        // 4. Read-only ceiling disables the row action button!
        _ = await host.setReadOnlyCeiling(true)
        try await eventually { vpCus.currentSnapshot?.readOnlyCeiling == true }
        vpCus.compactListCollectionView.layoutIfNeeded()
        let roCell = try XCTUnwrap(vpCus.compactListCollectionView.cellForItem(at: IndexPath(item: 0, section: 0)))
        let roBtn = try XCTUnwrap(findView(withAccessibilityId: "trove.row.action.w-row-1.work.rate", in: roCell) as? UIButton)
        XCTAssertEqual(appDriver.actionCenter.rowActionDispatches.map(\.rowId), [customRow.rowId])
        XCTAssertEqual(appDriver.actionCenter.committedReceipts.map(\.workId), ["work-a05"])
        XCTAssertFalse(roBtn.isEnabled, "A05: Row action button MUST be disabled when read-only ceiling is active")
    }

    // MARK: Wave S4A-6 (A06): Inspector Undo Consumes Token Cleanly (79, 0, Unrated) & OCC Conflict Banner

    func testS4AA06InspectorUndoConsumesTokenFor79And0AndUnratedAndConflictBanner() async throws {
        let pane = Pane(paneId: "pane-a06", kind: .view(ViewPaneState(
            sessionId: "sess-a06", context: ViewPaneContext(viewId: "rated", layout: .list)
        )))
        let ws = WorkspaceSnapshot(
            workspaceId: "ws-a06", activeTabId: "tab-a06", activeFixedEntry: nil, focusedPaneId: "pane-a06",
            activeAudioPaneId: nil, iconOnlyTabs: [], normalTabs: ["tab-a06"], unpinnedTabs: [], fixedBottom: [],
            tabs: ["tab-a06": WorkspaceTab(
                tabId: "tab-a06", title: "Rated", pinState: .normal, kind: .independent(viewId: "rated"), root: .leaf(pane)
            )],
            closed: false
        )
        let appDriver = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: ws))
        let host = try await UiHostController.open(appDriver: appDriver)
        self.host = host

        let inspectorVC = InspectorViewController(host: host, paneId: "pane-a06")
        _ = try mountInWindow(inspectorVC, size: CGSize(width: 320, height: 600))
        let inspDriver = try XCTUnwrap(appDriver.inspectorDrivers.withLock { $0.first })

        func selectWork(id: String, title: String, rating: Int64?, versionCounter: UInt32, gen: UInt64) throws {
            let nextGen = max(gen, inspectorVC.currentSnapshot.generation + 1)
            appDriver.actionCenter.setWorkState(workId: id, rating100: rating, versionCounter: versionCounter, enforceOcc: true)
            let ver = appDriver.actionCenter.currentVersion(for: id)
            try inspDriver.setSnapshot(InspectorSnapshot(
                generation: nextGen, phase: .ready,
                target: InspectorTarget(rowId: "row-\(id)", itemId: id, workId: id, artifactId: nil, bindingId: nil, fileId: nil, expectedHash: nil, expectedSize: nil),
                detail: InspectorDetail(
                    title: title, rating100: rating,
                    disambiguation: .singleWork(workId: id, workTitle: title, rating100: rating),
                    expectedVersion: ver
                ),
                canPreview: true, canRate: true, ratingDisabledReason: nil,
                resolvedWorkId: id
            ))
        }

        // Case 1: Historical 79 -> 100 (5★) -> Undo restores 79 -> undoRow hidden & second Undo rejected (no deletion)!
        try selectWork(id: "w-79", title: "Work 79", rating: 79, versionCounter: 1, gen: 1)
        try await eventually { inspectorVC.displayedRatingStatusText == "79/100" }
        XCTAssertTrue(inspectorVC.dispatchRating(stars: 5))
        try await eventually {
            inspectorVC.isUndoToastVisible
                && inspectorVC.currentSnapshot.detail?.rating100 == 100
                && appDriver.actionCenter.currentRating(for: "w-79") == 100
        }
        let undoToken79 = try XCTUnwrap(inspectorVC.currentActionCenter.latestUndo)
        let firstUndo = await inspectorVC.triggerUndoAndAwait()
        XCTAssertTrue(firstUndo)
        try await eventually {
            !inspectorVC.isUndoToastVisible
                && !inspectorVC.isUndoButtonEnabled
                && inspectorVC.currentSnapshot.detail?.rating100 == 79
                && appDriver.actionCenter.currentRating(for: "w-79") == 79
        }
        // Second Undo attempt via UI MUST be rejected immediately; direct replay to ActionCenter MUST also reject without deleting 79!
        XCTAssertFalse(inspectorVC.triggerUndo(), "A06: consumed Undo token MUST reject second tap")
        _ = await host.dispatchAction(.dispatchUndo(newCommandId: "cmd-dup-undo", undoToken: undoToken79))
        XCTAssertEqual(appDriver.actionCenter.rejectedUndoCount, 1, "A06: ActionCenter must reject duplicate Undo replay")
        XCTAssertEqual(appDriver.actionCenter.currentRating(for: "w-79"), 79, "A06: Duplicate Undo must NEVER delete rating 79")

        // Case 2: Historical 0 -> 80 (4★) -> P1-7 async Pending Undo keeps button DISABLED until terminal receipt restores 0!
        try selectWork(id: "w-0", title: "Work Zero", rating: 0, versionCounter: 1, gen: 2)
        try await eventually { inspectorVC.displayedRatingStatusText == "0 (Historical)" }
        XCTAssertTrue(inspectorVC.dispatchRating(stars: 4))
        try await eventually { inspectorVC.isUndoToastVisible && appDriver.actionCenter.currentRating(for: "w-0") == 80 }
        appDriver.actionCenter.setDeferNextUndoCompletion(true)
        let zeroUndoStarted = await inspectorVC.triggerUndoAndAwait()
        XCTAssertTrue(zeroUndoStarted)
        // While real ActionCenter Undo is still Pending (latestUndo still present), button MUST stay DISABLED and duplicate tap rejected!
        XCTAssertTrue(inspectorVC.isUndoToastVisible, "P1-7: Undo toast stays visible while Pending")
        XCTAssertFalse(inspectorVC.isUndoButtonEnabled, "P1-7: Undo button MUST remain disabled while ActionCenter Undo is Pending")
        XCTAssertFalse(inspectorVC.triggerUndo(), "P1-7: Duplicate Undo tap MUST be blocked while Undo is Pending")
        try appDriver.actionCenter.completeDeferredUndo()
        try await eventually {
            !inspectorVC.isUndoToastVisible
                && !inspectorVC.isUndoButtonEnabled
                && inspectorVC.currentSnapshot.detail?.rating100 == 0
                && inspectorVC.displayedRatingStatusText == "0 (Historical)"
                && appDriver.actionCenter.currentRating(for: "w-0") == 0
        }

        // Case 3: Unrated (nil) -> 60 (3★) -> Undo clears back to nil ("Unrated")!
        try selectWork(id: "w-nil", title: "Work Unrated", rating: nil, versionCounter: 1, gen: 3)
        try await eventually { inspectorVC.displayedRatingStatusText == "Unrated" }
        XCTAssertTrue(inspectorVC.dispatchRating(stars: 3))
        try await eventually { inspectorVC.isUndoToastVisible && appDriver.actionCenter.currentRating(for: "w-nil") == 60 }
        let unratedUndoOk = await inspectorVC.triggerUndoAndAwait()
        XCTAssertTrue(unratedUndoOk)
        try await eventually {
            !inspectorVC.isUndoToastVisible
                && inspectorVC.currentSnapshot.detail?.rating100 == nil
                && inspectorVC.displayedRatingStatusText == "Unrated"
                && appDriver.actionCenter.currentRating(for: "w-nil") == nil
        }

        // Case 4: Concurrent OCC version bump -> Undo emits `ConflictRequiresReloadFact` -> conflict banner displayed cleanly!
        try selectWork(id: "w-occ", title: "Work OCC", rating: 40, versionCounter: 1, gen: 4)
        try await eventually { inspectorVC.currentSnapshot.detail?.rating100 == 40 }
        XCTAssertTrue(inspectorVC.dispatchRating(stars: 5))
        try await eventually { inspectorVC.isUndoToastVisible && appDriver.actionCenter.currentRating(for: "w-occ") == 100 }
        // Simulate concurrent external write bumping version counter from 2 -> 9!
        appDriver.actionCenter.setWorkState(workId: "w-occ", rating100: 20, versionCounter: 9, enforceOcc: true)
        _ = await inspectorVC.triggerUndoAndAwait()
        try await eventually {
            inspectorVC.isConflictPromptVisible
                && inspectorVC.activeConflict?.targetEntityId == "w-occ"
        }

        // Case 5: Real Rust `TroveUiCoordinatorHandle` ActionCenter smoke verification.
        let tempBase = FileManager.default.temporaryDirectory.appendingPathComponent("trove-s4a-a06-rust-\(UUID().uuidString)", isDirectory: true)
        tempURLs.append(tempBase)
        let realLib = try await TroveLibrary.initializeLocal(root: tempBase.path, workspaceId: "default")
        let realApp = try TroveUiApp.fromLibrary(library: realLib, nodeId: "apple-a06", commandStorePath: nil)
        let realCoord = try await realApp.openCoordinator(
            persistedWorkspaceJson: nil,
            workspaceStorePath: tempBase.appendingPathComponent("workspace-a06.sqlite").path
        )
        let acSnap = try UiJson.decode(ActionCenterSnapshot.self, from: try realCoord.actionCenterSnapshotEnvelope().json)
        XCTAssertNil(acSnap.latestUndo)
        _ = try await realCoord.close()
        _ = try await realApp.close()
        _ = try await realLib.close()
    }

    // MARK: Wave S4A-7 (G02/G03): Multi-Layer Re-Randomize Rule Selection Menu & OCC Conflict Banner

    func testS4AG02G03MultiLayerReRandomizeMenuTargetedRuleAndConflictBanner() async throws {
        let layer1 = RandomOrderRuleDescriptor(
            ruleKey: "scope::seed:aaaa1111aaaa1111",
            orderIndex: 0,
            scope: [],
            seedFingerprint: "aaaa1111aaaa1111"
        )
        let layer2 = RandomOrderRuleDescriptor(
            ruleKey: "scope:similar.band:seed:bbbb2222bbbb2222",
            orderIndex: 1,
            scope: ["similar.band"],
            seedFingerprint: "bbbb2222bbbb2222"
        )
        let defVer: ItemVersion = [ItemPeerVersion(peerId: "42", counter: 3)]
        let caps = ViewCapabilities(canSearch: true, canRate: true, canEditView: true, canRerandomize: true)
        let snap = ViewSnapshot(
            sessionId: "sess-g02", viewId: "view-two-layer-rand", title: "Two-Layer Random",
            definitionVersion: defVer, phase: .ready, capabilities: caps, layout: .list,
            rows: [
                ViewRow(rowId: "r-1", workId: "w-1", title: "One"),
                ViewRow(rowId: "r-2", workId: "w-2", title: "Two"),
            ],
            randomOrderRules: [layer1, layer2]
        )
        let pane = Pane(paneId: "pane-g02", kind: .view(ViewPaneState(
            sessionId: "sess-g02", context: ViewPaneContext(viewId: "view-two-layer-rand", layout: .list)
        )))
        let ws = WorkspaceSnapshot(
            workspaceId: "ws-g02", activeTabId: "tab-g02", activeFixedEntry: nil, focusedPaneId: "pane-g02",
            activeAudioPaneId: nil, iconOnlyTabs: [], normalTabs: ["tab-g02"], unpinnedTabs: [], fixedBottom: [],
            tabs: ["tab-g02": WorkspaceTab(
                tabId: "tab-g02", title: "Two-Layer Random", pinState: .normal,
                kind: .independent(viewId: "view-two-layer-rand"), root: .leaf(pane)
            )],
            closed: false
        )

        let viewDriver = ContractViewDriver(initial: snap)
        let appDriver = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: ws), views: ["sess-g02": viewDriver])
        let host = try await UiHostController.open(appDriver: appDriver)
        self.host = host
        let root = WorkspaceRootViewController(host: host, layoutChrome: .zeroDividerNet)
        _ = try mountInWindow(root, size: CGSize(width: 960, height: 600))
        try await eventually {
            root.paneTreeController.viewPaneController(for: "pane-g02")?.currentSnapshot?.randomOrderRules.count == 2
        }
        let vp = try XCTUnwrap(root.paneTreeController.viewPaneController(for: "pane-g02"))

        // 1. Multi-layer random view MUST expose BOTH layers in `rerandomizeButton.menu` (`showsMenuAsPrimaryAction == true`)!
        XCTAssertTrue(vp.toolbarRerandomizeButton.showsMenuAsPrimaryAction, "G02/G03: multi-layer random view must show UIMenu")
        let menu = try XCTUnwrap(vp.toolbarRerandomizeButton.menu)
        let menuActions = menu.children.compactMap { $0 as? UIAction }
        XCTAssertEqual(menuActions.count, 2, "G02/G03: UIMenu must list both random order layers")
        XCTAssertEqual(menuActions[0].identifier.rawValue, "trove.view.rerandomize.rule.\(layer1.ruleKey)")
        XCTAssertEqual(menuActions[1].identifier.rawValue, "trove.view.rerandomize.rule.\(layer2.ruleKey)")

        // Untargeted call on multi-layer view MUST NOT mutate either layer!
        _ = await vp.triggerRerandomize()
        XCTAssertTrue(viewDriver.reRandomizeRuleRequests.isEmpty, "G02/G03: ambiguous untargeted re-randomize must be blocked on multi-layer views")

        // 2. Targeting Layer 2 dispatches `ReRandomizeRule` with Layer 2's exact `ruleKey` + `scope` + `expectedVersion`!
        _ = await vp.triggerReRandomize(ruleKey: layer2.ruleKey)
        try await eventually { viewDriver.reRandomizeRuleRequests.count == 1 }
        let req = try XCTUnwrap(viewDriver.reRandomizeRuleRequests.first)
        XCTAssertEqual(req.ruleKey, layer2.ruleKey)
        XCTAssertEqual(req.scope, ["similar.band"])
        XCTAssertEqual(req.orderIndex, 1)
        XCTAssertEqual(req.expectedVersion, defVer)

        // 3. Concurrent reorder conflict -> surfaces `conflictBannerView` prompting reload without mutating wrong layer!
        viewDriver.setNextReRandomizeConflictMessage("Order rules were reordered concurrently; reload view before re-randomizing")
        let countBeforeConflict = viewDriver.rerandomizeCount
        _ = await vp.triggerReRandomize(ruleKey: layer2.ruleKey)
        try await eventually {
            vp.isViewConflictBannerVisible
                && vp.visibleViewConflictText?.contains("reordered concurrently") == true
        }
        XCTAssertEqual(viewDriver.rerandomizeCount, countBeforeConflict, "G02/G03: conflict must NOT mutate the wrong layer")

        // 4. P1-8: Tapping Conflict banner Reload MUST reload the persisted view definition + OCC `definitionVersion`,
        //    update the Re-randomize menu rules to the new server order, hide the banner, and allow targeting Layer 2 cleanly!
        let bumpedVer: ItemVersion = [ItemPeerVersion(peerId: "42", counter: 4)]
        let reorderedSpec = ViewSpec(
            name: "Two-Layer Random (Reordered)",
            source: .works,
            query: AppViewQuery(orders: [
                ScopedOrder(scope: ["similar.band"], kind: .random(seed: "cccc3333cccc3333")),
                ScopedOrder(scope: [], kind: .random(seed: "dddd4444dddd4444")),
            ]),
            presentation: ViewPresentation(layout: .list)
        )
        appDriver.resolvedViewReferences.withLock {
            $0["view-two-layer-rand"] = ResolvedViewReference(
                viewId: "view-two-layer-rand",
                persistedItemId: "view-two-layer-rand",
                definitionVersion: bumpedVer,
                spec: reorderedSpec
            )
        }
        let reloaded = await vp.triggerConflictReload()
        XCTAssertTrue(reloaded, "P1-8: Conflict banner Reload must succeed via resolveViewReferenceJson + DefinitionVersionedRefreshed")
        XCTAssertFalse(vp.isViewConflictBannerVisible, "P1-8: Conflict banner must hide once definition reload succeeds")
        XCTAssertEqual(vp.currentSnapshot?.definitionVersion, bumpedVer)
        let reloadedRules = try XCTUnwrap(vp.currentSnapshot?.randomOrderRules)
        XCTAssertEqual(reloadedRules.count, 2)
        XCTAssertEqual(reloadedRules[0].scope, ["similar.band"])
        XCTAssertEqual(reloadedRules[1].scope, [])

        let reloadedMenu = try XCTUnwrap(vp.toolbarRerandomizeButton.menu)
        let reloadedActions = reloadedMenu.children.compactMap { $0 as? UIAction }
        XCTAssertEqual(reloadedActions.map(\.identifier.rawValue), reloadedRules.map { "trove.view.rerandomize.rule.\($0.ruleKey)" })

        // Targeting the reloaded second rule MUST now dispatch with the updated OCC `bumpedVer` and succeed!
        _ = await vp.triggerReRandomize(ruleKey: reloadedRules[1].ruleKey)
        try await eventually { viewDriver.rerandomizeCount == countBeforeConflict + 1 }
        let postReloadReq = try XCTUnwrap(viewDriver.reRandomizeRuleRequests.last)
        XCTAssertEqual(postReloadReq.ruleKey, reloadedRules[1].ruleKey)
        XCTAssertEqual(postReloadReq.expectedVersion, bumpedVer, "P1-8: Post-reload re-randomize MUST send refreshed OCC definitionVersion")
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

extension WorkspaceUIKitContracts {
    private func keyboardInspector(_ number: Int, generation: UInt64, binding: String? = nil) -> InspectorSnapshot {
        let work = "work-\(number)"
        return InspectorSnapshot(
            generation: generation, phase: .ready,
            target: InspectorTarget(
                rowId: "row-hit-\(number)", itemId: nil, workId: work, artifactId: nil,
                bindingId: nil, fileId: nil, expectedHash: nil, expectedSize: nil
            ),
            detail: InspectorDetail(
                title: work, rating100: nil,
                disambiguation: .singleWork(workId: work, workTitle: work, bindingId: binding, rating100: nil)
            ),
            canPreview: true, canRate: true, resolvedWorkId: work
        )
    }

    private func listClickFixture() -> ViewSnapshot {
        let columns = [
            ListColumnSpec(fieldKey: "work.title", label: "Title", width: 240, minWidth: 160, sortable: true, compactPriority: 0),
            ListColumnSpec(fieldKey: "work.rating100", label: "Rating", width: 110, minWidth: 88, sortable: true, compactPriority: 1),
            ListColumnSpec(fieldKey: "work.mediaCount", label: "Files", width: 90, minWidth: 72, sortable: true, compactPriority: 2),
            ListColumnSpec(fieldKey: "work.latestImport", label: "Imported", width: 140, minWidth: 100, sortable: true, compactPriority: 3),
        ]
        let rate = AvailableAction(key: "work.rate", scope: .row, enabled: true, disabledReason: nil, input: "stars")
        let clear = AvailableAction(key: "work.clearRating", scope: .row, enabled: true, disabledReason: nil, input: nil)
        let open = AvailableAction(key: "item.open", scope: .row, enabled: true, disabledReason: nil, input: nil)
        let actions = [[open], [rate], [clear], [open, rate, clear]]
        let rows = actions.enumerated().map { index, actions in
            ViewRow(rowId: "row-hit-\(index + 1)", workId: "work-\(index + 1)",
                    title: index == 3 ? "Mountain Lake" : "Work \(index + 1)", availableActions: actions)
        }
        return ViewSnapshot(
            sessionId: "sess-view-1", viewId: "recent_imports", title: "Works",
            rows: rows, selection: rows[0].rowId,
            listColumns: ListColumnsLayoutSnapshot(availableWidth: 480, minWideWidth: 420, visibleColumns: columns)
        )
    }

    private func mountRowMenuPane() async throws -> (ViewPaneViewController, ContractViewDriver, ContractAppDriver) {
        let initial = listClickFixture()
        let driver = ContractViewDriver(initial: initial)
        let app = ContractAppDriver(
            workspace: ContractWorkspaceDriver(initial: makeSplitWorkspace()), views: [initial.sessionId: driver]
        )
        let host = try await UiHostController.open(appDriver: app)
        self.host = host
        try host.ensureInspectorSession(paneId: "pane-view-1")
        let pane = ViewPaneViewController(
            host: host, tabId: "tab-main", paneId: "pane-view-1", sessionId: initial.sessionId, viewId: initial.viewId
        )
        _ = try mountInWindow(pane, size: CGSize(width: 600, height: 600))
        try await eventually { pane.currentSnapshot?.rows.count == 4 }
        return (pane, driver, app)
    }

    func testListAndGalleryContextMenusActOnlyOnClickedRow() async throws {
        let (pane, driver, app) = try await mountRowMenuPane()
        let inspector = try XCTUnwrap(app.inspectorDrivers.withLock { $0.first })
        let sender = UIButton()
        let path = IndexPath(item: 3, section: 0)
        let list = pane.compactListCollectionView
        let gallery = pane.galleryGridCollectionView
        XCTAssertNil(pane.collectionView(gallery, contextMenuConfigurationForItemsAt: [path], point: .zero))
        XCTAssertNil(pane.collectionView(list, contextMenuConfigurationForItemsAt: [path, IndexPath(item: 0, section: 0)], point: .zero))
        XCTAssertNotNil(pane.collectionView(list, contextMenuConfigurationForItemsAt: [path], point: .zero))
        let menu = try XCTUnwrap(pane.rowContextMenu(in: list, at: path))
        let rating = try XCTUnwrap(menu.children.compactMap { $0 as? UIMenu }.first)
        XCTAssertEqual(rating.children.map(\.title), ["5 ★", "4 ★", "3 ★", "2 ★", "1 ★"])
        XCTAssertEqual(menu.children.filter { $0.title == "Clear Rating" }.count, 1)
        XCTAssertEqual(pane.currentSnapshot?.selection, "row-hit-1")
        XCTAssertTrue(app.actionCenter.rowActionDispatches.isEmpty)
        sender.sendAction(try XCTUnwrap(rating.children[1] as? UIAction))
        try await eventually { app.actionCenter.currentRating(for: "work-4") == 80 }
        XCTAssertEqual(app.actionCenter.rowActionDispatches.map { $0.rowId }, ["row-hit-4"])
        XCTAssertTrue(driver.openedRowIds.isEmpty)

        _ = await pane.host.dispatchView(sessionId: pane.sessionId, .setLayout(layout: .gallery))
        try await eventually { pane.currentSnapshot?.layout == .gallery }
        XCTAssertNotNil(pane.collectionView(gallery, contextMenuConfigurationForItemsAt: [path], point: .zero))
        func galleryAction(_ title: String) throws -> UIAction {
            let menu = try XCTUnwrap(pane.rowContextMenu(in: gallery, at: path))
            return try XCTUnwrap(menu.children.first { $0.title == title } as? UIAction)
        }
        sender.sendAction(try galleryAction("Open"))
        try await eventually { driver.openedRowIds == ["row-hit-4"] }
        sender.sendAction(try galleryAction("Show in Inspector"))
        try await eventually { inspector.selectedTargets.withLock { $0.last?.rowId == "row-hit-4" } }
        XCTAssertEqual(pane.currentSnapshot?.selection, "row-hit-4")
        XCTAssertEqual(pane.inspectorController.view.superview?.isHidden, false)
        sender.sendAction(try galleryAction("Clear Rating"))
        try await eventually { app.actionCenter.committedReceipts.count == 2 }
        XCTAssertEqual(app.actionCenter.rowActionDispatches.map { $0.actionKey }, ["work.rate", "work.clearRating"])
        XCTAssertNil(app.actionCenter.currentRating(for: "work-4"))
    }

    func testRowContextMenuRejectsStalePageSearchSelectionAndPermissions() async throws {
        let (pane, driver, app) = try await mountRowMenuPane()
        let list = pane.compactListCollectionView
        let sender = UIButton()
        let path = IndexPath(item: 3, section: 0)
        func stars() throws -> UIAction {
            let menu = try XCTUnwrap(pane.rowContextMenu(in: list, at: path))
            let rating = try XCTUnwrap(menu.children.compactMap { $0 as? UIMenu }.first)
            return try XCTUnwrap(rating.children.first as? UIAction)
        }

        let beforeSelection = try stars()
        _ = await pane.host.dispatchView(sessionId: pane.sessionId, .select(rowId: "row-hit-2"))
        try await eventually { pane.currentSnapshot?.selection == "row-hit-2" }
        sender.sendAction(beforeSelection)
        await Task.yield()

        let beforePage = try stars()
        let rows = try XCTUnwrap(pane.currentSnapshot?.rows)
        let replacement = ViewRow(rowId: rows[3].rowId, workId: "replacement", title: "Replacement",
                                  availableActions: rows[3].availableActions)
        try driver.pushCustomSnapshot { old in
            ViewSnapshot(sessionId: old.sessionId, viewId: old.viewId, title: old.title, generation: old.generation,
                         rows: Array(rows.prefix(3)) + [replacement], selection: old.selection)
        }
        try await eventually { pane.currentSnapshot?.rows.last?.workId == "replacement" }
        sender.sendAction(beforePage)
        await Task.yield()

        let beforeSearch = try stars()
        try driver.pushCustomSnapshot { old in
            ViewSnapshot(sessionId: old.sessionId, viewId: old.viewId, title: old.title, generation: old.generation + 1,
                         rows: old.rows, selection: old.selection, search: SearchUiState(isActive: true, queryText: "Replacement"))
        }
        try await eventually { pane.currentSnapshot?.search.isActive == true }
        sender.sendAction(beforeSearch)
        await Task.yield()

        let beforeReadOnly = try stars()
        _ = await pane.host.setReadOnlyCeiling(true)
        try await eventually { pane.currentSnapshot?.readOnlyCeiling == true }
        _ = await pane.host.setReadOnlyCeiling(false)
        try await eventually { pane.currentSnapshot?.readOnlyCeiling == false }
        sender.sendAction(beforeReadOnly)
        await Task.yield()
        XCTAssertTrue(app.actionCenter.rowActionDispatches.isEmpty)

        _ = await pane.host.setReadOnlyCeiling(true)
        try await eventually { pane.currentSnapshot?.readOnlyCeiling == true }
        let readOnly = try XCTUnwrap(pane.rowContextMenu(in: list, at: path))
        XCTAssertEqual(readOnly.children.map(\.title), ["Open", "Open in Split Pane", "Show in Inspector"])
        _ = await pane.host.setReadOnlyCeiling(false)
        try await eventually { pane.currentSnapshot?.readOnlyCeiling == false }

        let blocked = ViewRow(rowId: "blocked", workId: "blocked", title: "Blocked", availableActions: [
            AvailableAction(key: "work.rate", scope: .row, enabled: false, disabledReason: "blocked", input: "stars"),
            AvailableAction(key: "work.clearRating", scope: .group, enabled: true, disabledReason: nil, input: nil),
            AvailableAction(key: "item.preview", scope: .row, enabled: true, disabledReason: nil, input: nil),
        ])
        try driver.pushCustomSnapshot { old in
            ViewSnapshot(sessionId: old.sessionId, viewId: old.viewId, title: old.title, generation: old.generation + 1, rows: [blocked])
        }
        try await eventually { pane.currentSnapshot?.rows.first?.rowId == "blocked" }
        XCTAssertNil(pane.rowContextMenu(in: list, at: path))
        let menu = try XCTUnwrap(pane.rowContextMenu(in: list, at: IndexPath(item: 0, section: 0)))
        XCTAssertEqual(menu.children.map(\.title), ["Preview", "Open in Split Pane", "Show in Inspector"])
        sender.sendAction(try XCTUnwrap(menu.children.first as? UIAction))
        try await eventually { driver.openedRowIds == ["blocked"] }
        XCTAssertTrue(app.actionCenter.rowActionDispatches.isEmpty)
    }

    func testListHeaderAndMixedActionRowsStayAlignedAcrossResizeAndSearch() async throws {
        let initial = listClickFixture()
        let driver = ContractViewDriver(initial: initial)
        let app = ContractAppDriver(
            workspace: ContractWorkspaceDriver(initial: makeSplitWorkspace()), views: [initial.sessionId: driver]
        )
        let host = try await UiHostController.open(appDriver: app)
        self.host = host
        let pane = ViewPaneViewController(
            host: host, tabId: "tab-main", paneId: "pane-view-1", sessionId: initial.sessionId, viewId: initial.viewId
        )
        let container = UIViewController()
        _ = try mountInWindow(container, size: CGSize(width: 912, height: 684))
        container.addChild(pane)
        pane.view.frame = CGRect(x: 0, y: 0, width: 740, height: 684)
        container.view.addSubview(pane.view)
        pane.didMove(toParent: container)
        let list = pane.compactListCollectionView
        func resize(_ width: CGFloat) {
            pane.view.frame.size.width = width
            pane.view.setNeedsLayout()
            pane.view.layoutIfNeeded()
            list.layoutIfNeeded()
        }
        func checkAlignment(rows: [ViewRow], reserved: CGFloat) throws {
            pane.view.layoutIfNeeded()
            list.layoutIfNeeded()
            XCTAssertFalse(pane.stickyListHeader.isHidden)
            XCTAssertEqual(list.numberOfItems(inSection: 0), rows.count)
            let cells = try rows.enumerated().map { index, row in
                let cell = try XCTUnwrap(list.cellForItem(at: IndexPath(item: index, section: 0)))
                XCTAssertEqual(cell.accessibilityIdentifier, "trove.view.list.row.\(row.rowId)")
                cell.layoutIfNeeded()
                XCTAssertEqual(cell.frame.width, list.bounds.width, accuracy: 0.5)
                return cell
            }
            var edge: CGFloat = 0
            for col in initial.listColumns.visibleColumns {
                let header = try XCTUnwrap(findView(withAccessibilityId: "trove.view.list.header.\(col.fieldKey)", in: pane.stickyListHeader))
                let frame = header.convert(header.bounds, to: pane.view)
                XCTAssertEqual(frame.minX, edge, accuracy: 1)
                edge = frame.maxX
                for (row, cell) in zip(rows, cells) {
                    let label = try XCTUnwrap(findView(withAccessibilityId: "trove.view.list.row.\(row.rowId).col.\(col.fieldKey)", in: cell))
                    let rect = label.convert(label.bounds, to: pane.view)
                    XCTAssertEqual(rect.minX, frame.minX, accuracy: 1)
                    XCTAssertEqual(rect.maxX, frame.maxX, accuracy: 1)
                }
            }
            XCTAssertEqual(edge, list.bounds.width - reserved, accuracy: 1)
            for (row, cell) in zip(rows, cells) {
                for action in row.availableActions where action.key != "item.open" {
                    let id = "trove.row.action.\(row.rowId).\(action.key)"
                    let button = try XCTUnwrap(findView(withAccessibilityId: id, in: cell))
                    let rect = button.convert(button.bounds, to: pane.view)
                    XCTAssertGreaterThan(rect.width, 0)
                    XCTAssertGreaterThanOrEqual(rect.minX, edge)
                    XCTAssertLessThanOrEqual(rect.maxX, list.bounds.width)
                }
            }
        }

        resize(740)
        try await eventually { pane.currentSnapshot?.listColumns.availableWidth == 480 && list.bounds.width == 480 }
        try checkAlignment(rows: initial.rows, reserved: 136)
        let first = try XCTUnwrap(list.cellForItem(at: IndexPath(item: 0, section: 0)))
        resize(739) // A one-point divider movement is below the Rust width report threshold.
        try checkAlignment(rows: initial.rows, reserved: 136)
        resize(680)
        XCTAssertEqual(list.bounds.width, 420)
        do {
            try await eventually { pane.currentSnapshot?.listColumns.availableWidth == 420 }
        } catch {
            print("List resize pane=\(pane.view.bounds.width) list=\(list.bounds.width) "
                + "reported=\(pane.currentSnapshot?.listColumns.availableWidth ?? -1) "
                + "intents=\(driver.receivedIntents.suffix(8))")
            throw error
        }
        try checkAlignment(rows: initial.rows, reserved: 136)
        XCTAssertTrue(first === list.cellForItem(at: IndexPath(item: 0, section: 0)))
        resize(679) // A one-point movement across the compact breakpoint must reach Rust.
        try await eventually { pane.currentSnapshot?.listColumns.isCompact == true }
        resize(360)
        try await eventually { pane.currentSnapshot?.listColumns.availableWidth == 360 }
        resize(360)
        XCTAssertTrue(pane.stickyListHeader.isHidden)
        XCTAssertNotNil(findView(withAccessibilityId: "trove.row.action.row-hit-4.work.rate", in: list))
        resize(740)
        try await eventually { pane.currentSnapshot?.listColumns.availableWidth == 480 && list.bounds.width == 480 }
        try checkAlignment(rows: initial.rows, reserved: 136)

        let hits = Array(initial.rows.prefix(2))
        try driver.pushCustomSnapshot { old in
            ViewSnapshot(sessionId: old.sessionId, viewId: old.viewId, title: "Search", sourceKind: .search,
                         generation: old.generation + 1, rows: hits,
                         search: SearchUiState(isActive: true, queryText: "Work"), listColumns: old.listColumns)
        }
        try await eventually { pane.currentSnapshot?.search.isActive == true }
        try checkAlignment(rows: hits, reserved: 74)
    }

    func testInspectorShowsOneRatingCardAndRetainsOtherFields() async throws {
        let app = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: makeSplitWorkspace()))
        let host = try await UiHostController.open(appDriver: app)
        self.host = host
        let inspector = InspectorViewController(host: host, paneId: "pane-view-1")
        _ = try mountInWindow(inspector, size: CGSize(width: 320, height: 600))
        let driver = try XCTUnwrap(app.inspectorDrivers.withLock { $0.first })
        try driver.setSnapshot(InspectorSnapshot(
            generation: 1, phase: .ready, target: keyboardInspector(4, generation: 1).target,
            detail: InspectorDetail(title: "Mountain Lake", rating100: 80, fields: [
                RowFieldValue(key: "work.source", format: .text, value: .text("Studio")),
                RowFieldValue(key: "work.rating100", format: .rating, value: .rating100(80)),
                RowFieldValue(key: "review.rating100", format: .rating, value: .rating100(60)),
            ]), canPreview: true, canRate: true, resolvedWorkId: "work-4"
        ))
        try await eventually { inspector.displayedRatingStatusText == "4 ★ (80/100)" }
        func texts(_ view: UIView) -> [String] {
            if let label = view as? UILabel, let text = label.text { return [text] }
            return view.subviews.flatMap { texts($0) }
        }
        let labels = texts(inspector.view)
        XCTAssertFalse(labels.contains("work.rating100"))
        XCTAssertFalse(labels.contains("work.source"))
        XCTAssertTrue(labels.contains("Source"))
        XCTAssertTrue(labels.contains("Studio"))
        XCTAssertFalse(labels.contains("review.rating100"))
        XCTAssertTrue(labels.contains("Review Rating"))
        XCTAssertEqual(labels.filter { $0 == "4 ★ (80/100)" }.count, 1)
    }

    func testListTextClickTargetsInspectorAndKeyboardRatingOnceAndDoubleClickOpens() async throws {
        let initial = listClickFixture()
        let driver = ContractViewDriver(initial: initial)
        let app = ContractAppDriver(
            workspace: ContractWorkspaceDriver(initial: makeSplitWorkspace(ratio: 0.65)), views: [initial.sessionId: driver]
        )
        let host = try await UiHostController.open(appDriver: app)
        self.host = host
        let id = "pane-view-1"
        try host.ensureInspectorSession(paneId: id)
        let inspector = try XCTUnwrap(app.inspectorDrivers.withLock { $0.first })
        let root = WorkspaceRootViewController(host: host, layoutChrome: .zeroDividerNet)
        let window = try mountInWindow(root, size: CGSize(width: 1400, height: 684))
        try inspector.setSnapshot(keyboardInspector(1, generation: 1))
        try await eventually { host.keyboardRatingInspector(paneId: id)?.resolvedWorkId == "work-1" }
        let pane = try XCTUnwrap(root.paneTreeController.viewPaneController(for: id))
        let list = pane.compactListCollectionView
        XCTAssertFalse(list.allowsSelection)
        let tap = try XCTUnwrap(list.gestureRecognizers?.compactMap { $0 as? UITapGestureRecognizer }.first { $0.delegate === pane })
        XCTAssertEqual(tap.numberOfTapsRequired, 1)
        XCTAssertFalse(tap.delaysTouchesEnded)
        XCTAssertFalse(tap.cancelsTouchesInView)

        // UIKit unit tests cannot synthesize UITouch. Use the window's actual hit view
        // and drive the same start/end routing as the recognizer.
        func click(_ identifier: String, count: Int, accepted: Bool = true) throws {
            root.view.layoutIfNeeded()
            list.layoutIfNeeded()
            let view = try XCTUnwrap(findView(withAccessibilityId: identifier, in: list))
            let point = view.convert(CGPoint(x: view.bounds.midX, y: view.bounds.midY), to: window)
            let hit = try XCTUnwrap(window.hitTest(point, with: nil))
            XCTAssertTrue(hit.isDescendant(of: list))
            XCTAssertEqual(pane.beginListTap(on: hit, count: count), accepted)
            pane.finishListTap(at: window.convert(point, to: list))
        }
        let before = driver.receivedIntents.count
        try click("trove.row.action.row-hit-4.work.rate", count: 1, accepted: false)
        try click("trove.row.action.row-hit-4.work.clearRating", count: 2, accepted: false)
        try click("trove.view.list.row.row-hit-4.col.work.title", count: 1)
        XCTAssertTrue(pane.isSelectingRow)
        root.handleKeyRate5() // Before the selection has even reached the driver.
        try await eventually { inspector.selectedTargets.withLock { $0.last?.rowId == "row-hit-4" } }
        XCTAssertEqual(pane.currentSnapshot?.selection, "row-hit-4")
        XCTAssertNil(host.keyboardRatingInspector(paneId: id))
        root.handleKeyRate4()
        try inspector.setSnapshot(keyboardInspector(4, generation: 2))
        try await eventually { host.keyboardRatingInspector(paneId: id)?.resolvedWorkId == "work-4" }
        root.handleKeyRate4()
        try await eventually { app.actionCenter.currentRating(for: "work-4") == 80 }
        XCTAssertEqual(app.actionCenter.committedReceipts.map(\.workId), ["work-4"])
        XCTAssertTrue(app.actionCenter.rowActionDispatches.isEmpty)
        XCTAssertTrue(driver.openedRowIds.isEmpty)
        let title = "trove.view.list.row.row-hit-2.col.work.title"
        try click(title, count: 1)
        try click(title, count: 2)
        try await eventually { driver.openedRowIds == ["row-hit-2"] && pane.currentSnapshot?.selection == "row-hit-2" }
        XCTAssertEqual(driver.receivedIntents.dropFirst(before).filter { $0 == "select" }.count, 2)
    }

    func testEscapeBlocksSearchRatingUntilRestoredInspectorIsReady() async throws {
        let app = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: makeSplitWorkspace()))
        let host = try await UiHostController.open(appDriver: app)
        self.host = host
        let pane = "pane-view-1"
        let session = "sess-view-1"
        try host.ensureInspectorSession(paneId: pane)
        let driver = try XCTUnwrap(app.inspectorDrivers.withLock { $0.first })
        let root = WorkspaceRootViewController(host: host, layoutChrome: .zeroDividerNet)
        _ = try mountInWindow(root, size: CGSize(width: 1200, height: 640))
        try await eventually { host.viewSnapshot(for: session)?.phase == .ready }
        await host.dispatchView(sessionId: session, .select(rowId: "row-hit-1"))
        try driver.setSnapshot(keyboardInspector(1, generation: 1))
        try await eventually { host.keyboardRatingInspector(paneId: pane)?.resolvedWorkId == "work-1" }
        await host.dispatchView(sessionId: session, .enterSearch)
        await host.dispatchView(sessionId: session, .updateSearchText(text: "Hit 2"))
        await host.dispatchView(sessionId: session, .select(rowId: "row-hit-2"))
        try driver.setSnapshot(keyboardInspector(2, generation: 2))
        try await eventually { host.keyboardRatingInspector(paneId: pane)?.resolvedWorkId == "work-2" }

        let before = try driver.snapshot().revision
        root.handleKeyEscape()
        root.handleKeyRate5()
        try await eventually {
            host.viewSnapshot(for: session)?.selection == "row-hit-1"
                && ((try? driver.snapshot().revision) ?? 0) > before
        }
        // The contract inspector leaves the old detail in place until its stream delivers the new one.
        XCTAssertNil(host.keyboardRatingInspector(paneId: pane))
        let restoredRevision = try driver.snapshot().revision
        let staleTarget = try XCTUnwrap(keyboardInspector(2, generation: 2).target)
        await host.dispatchInspector(paneId: pane, .select(target: staleTarget))
        XCTAssertEqual(try driver.snapshot().revision, restoredRevision)
        root.handleKeyRate0()
        try driver.setSnapshot(keyboardInspector(1, generation: 3))
        try await eventually { host.keyboardRatingInspector(paneId: pane)?.resolvedWorkId == "work-1" }
        // A stale writer must reject a key even when the visible inspector still points at A.
        try driver.setSnapshot(keyboardInspector(2, generation: 2))
        await host.requestInspectorRating(
            paneId: pane, stars: 5, keyboardTarget: try XCTUnwrap(host.keyboardRatingInspector(paneId: pane))
        )
        try driver.setSnapshot(keyboardInspector(1, generation: 4))
        try await eventually { host.keyboardRatingInspector(paneId: pane)?.generation == 4 }
        // A frozen write for a new binding of the same work must not consume the old key.
        let presented = try XCTUnwrap(host.keyboardRatingInspector(paneId: pane))
        try driver.setSnapshot(keyboardInspector(1, generation: 5, binding: "replacement"))
        await host.requestInspectorRating(paneId: pane, stars: 5, keyboardTarget: presented)
        try await eventually { host.keyboardRatingInspector(paneId: pane)?.generation == 5 }
        // A delayed stream event must not interfere with a valid write after recovery.
        try driver.replay(keyboardInspector(2, generation: 2))
        root.handleKeyRate4()
        try await eventually { app.actionCenter.currentRating(for: "work-1") == 80 }
        XCTAssertEqual(app.actionCenter.committedReceipts.map(\.workId), ["work-1"])
    }

    func testStackedSwitcherRejectsHiddenFocusAndRoutesKeysToVisibleList() async throws {
        func list(_ id: String, _ selection: String) -> PaneNode {
            .leaf(Pane(paneId: id, kind: .view(ViewPaneState(
                sessionId: "session-\(id)",
                context: ViewPaneContext(viewId: "recent_imports", layout: .list, selection: selection)
            ))))
        }
        let tab = WorkspaceTab(
            tabId: "tab", title: "Lists", pinState: .normal, kind: .independent(viewId: "recent_imports"),
            root: .split(id: "split", axis: .horizontal, ratio: 0.5,
                         first: list("a", "row-hit-1"), second: list("b", "row-hit-2"))
        )
        let workspace = WorkspaceSnapshot(
            workspaceId: "stack", activeTabId: "tab", activeFixedEntry: nil, focusedPaneId: "a",
            activeAudioPaneId: nil, iconOnlyTabs: [], normalTabs: ["tab"], unpinnedTabs: [], fixedBottom: [],
            tabs: ["tab": tab], closed: false
        )
        let app = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: workspace))
        let host = try await UiHostController.open(appDriver: app)
        self.host = host
        for (index, id) in ["a", "b"].enumerated() {
            try host.ensureInspectorSession(paneId: id)
            let driver = try XCTUnwrap(app.inspectorDriversByPane.withLock { $0[id] })
            try driver.setSnapshot(keyboardInspector(index + 1, generation: 1))
        }
        let root = WorkspaceRootViewController(host: host, layoutChrome: .zeroDividerNet)
        let window = try mountInWindow(root, size: CGSize(width: 1200, height: 640))
        let tree = root.paneTreeController
        try await eventually {
            host.keyboardRatingInspector(paneId: "a")?.resolvedWorkId == "work-1"
                && host.viewSnapshot(for: "session-b")?.selection == "row-hit-2"
        }
        window.frame = CGRect(x: 0, y: 0, width: 510, height: 640)
        root.view.frame = window.bounds
        root.view.setNeedsLayout()
        root.view.layoutIfNeeded()
        let bar = try XCTUnwrap(findView(withAccessibilityId: "trove.pane-tree.stacked-bar", in: tree.view))
        let control = try XCTUnwrap(bar.subviews.compactMap { $0 as? UISegmentedControl }.first)
        XCTAssertTrue(tree.isStackedDegradationBarVisible)
        control.selectedSegmentIndex = 1
        control.sendActions(for: .valueChanged)
        root.handleKeyDown()
        root.handleKeyRate5()
        try await eventually { tree.canReceiveKeyboardInput("b") }
        XCTAssertFalse(tree.canReceiveKeyboardInput("a"))
        // The contract driver emits visibility separately. Exercise the stale-focus interval explicitly.
        root.handleKeyDown()
        root.handleKeyRate0()
        await host.dispatchWorkspace(.focusPane(tabId: "tab", paneId: "b"))
        root.handleKeyRate3()
        try await eventually { app.actionCenter.currentRating(for: "work-2") == 60 }
        root.handleKeyUp()
        try await eventually { host.viewSnapshot(for: "session-b")?.selection == "row-hit-1" }
        XCTAssertEqual(host.viewSnapshot(for: "session-a")?.selection, "row-hit-1")
        XCTAssertEqual(app.actionCenter.committedReceipts.map(\.workId), ["work-2"])
    }

    // MARK: - Independent Review Regression Tests (Findings 6, 7, 8, 9, 11)

    func testAuthRevocationDrainsThumbnailReleaseLeaseAndEvictWithoutRepublishing() async throws {
        let app = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: makeSplitWorkspace()))
        app.thumbnails.withOwner { $0.requireAllLeasesReleasedOnClose = true }
        let host = try await UiHostController.open(appDriver: app)
        self.host = host

        let context = try XCTUnwrap(CGContext(
            data: nil, width: 2, height: 2, bitsPerComponent: 8, bytesPerRow: 8,
            space: CGColorSpaceCreateDeviceRGB(), bitmapInfo: CGImageAlphaInfo.premultipliedLast.rawValue
        ))
        let cgImage = try XCTUnwrap(context.makeImage())
        let decodeCount = LockedBox(0)
        host.thumbnailDecoder = { _ in
            decodeCount.withLock { $0 += 1 }
            return (cgImage, 16)
        }

        let key = ThumbnailKey(fileHash: String(repeating: "c", count: 64), derivationKind: .imagePreview, pixelTier: .medium)
        let evictKey = ThumbnailKey(fileHash: String(repeating: "d", count: 64), derivationKind: .imagePreview, pixelTier: .medium)
        let request = ThumbnailRequest(key: key, fileId: "file-revoke-thumb", expectedSize: 16)
        await host.updateGalleryThumbnailViewport(paneId: "gallery", visible: [request], prefetch: [])
        try await eventually { host.decodedThumbnails[key] != nil }
        let leaseId = try XCTUnwrap(app.thumbnails.withOwner { $0.ready.first?.leaseId })
        XCTAssertEqual(decodeCount.withLock { $0 }, 1)

        var revokedSnapshotNotifications = 0
        _ = host.observeThumbnails { _ in revokedSnapshotNotifications += 1 }
        // Ignore the initial current-snapshot replay on observer registration; count only updates during/after revocation.
        revokedSnapshotNotifications = 0
        var revokedImagePublishes = 0
        _ = host.observeThumbnailImage { _, img in
            if img != nil { revokedImagePublishes += 1 }
        }

        await host.handleAuthorizationRevoked(reason: "Contract thumbnail revocation drain")

        try await eventually {
            app.thumbnails.withOwner {
                $0.released.contains(leaseId) && $0.pendingWork.isEmpty && $0.receipts.accepted.isEmpty
            }
        }
        XCTAssertNil(host.thumbnailSnapshot)
        XCTAssertNil(host.decodedThumbnails[key])
        XCTAssertEqual(revokedSnapshotNotifications, 0)
        XCTAssertEqual(revokedImagePublishes, 0)
        XCTAssertEqual(decodeCount.withLock { $0 }, 1)

        // EvictCacheEntry arriving after revocation MUST still drain and acknowledge cleanly without republishing.
        try app.thumbnails.enqueueEvictCacheEntry(evictKey)
        try await eventually {
            app.thumbnails.withOwner {
                $0.evictedKeys.contains(evictKey) && $0.pendingWork.isEmpty && $0.receipts.accepted.isEmpty
            }
        }
        XCTAssertEqual(revokedSnapshotNotifications, 0)
        XCTAssertNil(host.thumbnailSnapshot)

        let report = await host.closeAll()
        self.host = nil
        XCTAssertTrue(report.clean, "Revocation thumbnail close must be clean: \(report.errors)")
        XCTAssertTrue(report.errors.isEmpty)
    }

    func testRevocationCloseAndCoalescedWatchEOFJoinCleanMediaReport() async throws {
        // 1. Revocation close with coalesced terminal state (no mediaStageSnapshots cached during revocation).
        do {
            let app = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: makeSplitWorkspace()))
            let host = try await UiHostController.open(appDriver: app)
            let pane = "pane-media-1"
            let stage = MediaStageViewController(host: host, tabId: "tab-main", paneId: pane)
            stage.loadViewIfNeeded()
            let driver = try XCTUnwrap(app.mediaDrivers.withLock { $0[pane] })
            driver.withOwner {
                $0.nativeHostAttached = true
                $0.endStreamWithoutTerminalSnapshot = true
            }
            driver.coalesceTerminalState()
            await host.handleAuthorizationRevoked(reason: "Revocation coalesced EOF")
            let report = await host.closeAll()
            XCTAssertTrue(report.clean, "Revocation close with coalesced EOF must be clean: \(report.errors)")
            XCTAssertEqual(driver.completedReplies, ["audio_stopped", "surfaces_released", "backend_closed"])
        }

        // 2. Normal close where watch finishes immediately after backend_closed without delivering a terminal snapshot.
        do {
            let app = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: makeSplitWorkspace()))
            let host = try await UiHostController.open(appDriver: app)
            let pane = "pane-media-1"
            let stage = MediaStageViewController(host: host, tabId: "tab-main", paneId: pane)
            stage.loadViewIfNeeded()
            let driver = try XCTUnwrap(app.mediaDrivers.withLock { $0[pane] })
            driver.withOwner {
                $0.nativeHostAttached = true
                $0.endStreamWithoutTerminalSnapshot = true
            }
            driver.coalesceTerminalState()
            let report = await host.closeAll()
            XCTAssertTrue(report.clean, "Coalesced watch EOF after backend_closed must join clean report: \(report.errors)")
            XCTAssertEqual(driver.completedReplies, ["audio_stopped", "surfaces_released", "backend_closed"])
        }

        // 3. Workspace-initiated close reaches terminal state & ends stream BEFORE host.closeAll() creates mediaStageCloses[pane].
        do {
            let app = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: makeSplitWorkspace()))
            let host = try await UiHostController.open(appDriver: app)
            let pane = "pane-media-1"
            let stage = MediaStageViewController(host: host, tabId: "tab-main", paneId: pane)
            stage.loadViewIfNeeded()
            let driver = try XCTUnwrap(app.mediaDrivers.withLock { $0[pane] })
            driver.withOwner { $0.nativeHostAttached = true }
            _ = try await driver.dispatchJson(intentJson: UiJson.encode(MediaStageIntent.close))
            try await eventually {
                if case .closed = driver.withOwner({ $0.snapshot.closePhase }) { return true }
                return false
            }
            driver.finishStateStreamCleanly()
            // Yield so mediaStreamEnded runs BEFORE host.closeAll().
            try await Task.sleep(for: .milliseconds(30))
            let report = await host.closeAll()
            XCTAssertTrue(report.clean, "Workspace-initiated terminal EOF before closeAll must remain clean: \(report.errors)")
        }
    }

    private func withSuspendedNavigation(
        holdReply: Bool = false, deferNextItem: Bool = false,
        _ exercise: @MainActor (MediaStageViewController, ContractMediaStageDriver, AsyncStream<Void>.Continuation) async throws -> Void
    ) async throws {
        let app = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: makeSplitWorkspace()))
        let host = try await UiHostController.open(appDriver: app)
        self.host = host
        let pane = "pane-media-1"
        let stage = MediaStageViewController(host: host, tabId: "tab-main", paneId: pane)
        stage.loadViewIfNeeded()
        let driver = try XCTUnwrap(app.mediaDrivers.withLock { $0[pane] })
        defer {
            if !host.isClosed { host.retainMediaParticipantForRetirement(paneId: pane, participant: stage) }
        }
        driver.setDeferActiveMediaOpen(true)
        func target(_ work: String, _ file: String, video: Bool = false) -> MediaOpenTarget {
            MediaOpenTarget(
                sessionId: "source", queryGeneration: 7, rowId: work, title: file,
                workId: work, artifactId: file, bindingId: file, fileId: file,
                expectedHash: "hash-\(file)", expectedSize: 100, aliasOccurrence: nil,
                mediaKind: video ? .video : .image
            )
        }
        let sequence = MediaSequence.works(groups: [
            WorkMediaGroup(workId: "a", title: "A", rating100: nil, members: [
                target("a", "first"), target("a", "video", video: true),
            ]),
            WorkMediaGroup(workId: "b", title: "B", rating100: nil, members: [target("b", "third")]),
        ])
        await stage.openMediaSequenceFromWorkspace(sequence, groupIndex: 0, memberIndex: 0, tabId: "tab-main")
        try await eventually { stage.currentSnapshot?.currentTarget?.fileId == "first" }
        let (hold, release) = AsyncStream<Void>.makeStream()
        defer { release.finish() }
        driver.withOwner {
            $0.firstNavigationGate = hold
            $0.holdNavigationReply = holdReply
            $0.deferNextItem = deferNextItem
        }
        stage.performNavigateNextItem()
        try await eventually { driver.withOwner { $0.navigationEntries == ["navigate_next_item"] } }
        try await exercise(stage, driver, release)
    }

    func testMediaNavigationSerializesItemAndWorkReversalsAtBoundary() async throws {
        try await withSuspendedNavigation { stage, driver, release in
            let initial = try XCTUnwrap(stage.currentSnapshot).mediaGeneration
            stage.performNavigatePrevItem()
            stage.performNavigateNextWork()
            stage.performNavigatePrevWork()
            // Let already submitted main-actor jobs enter the stub while the first call is suspended.
            await Task { @MainActor in }.value
            let entries = driver.withOwner { $0.navigationEntries }
            XCTAssertEqual(entries, ["navigate_next_item"])
            // On the broken path, finish every overtaking call before releasing the delayed step.
            try await self.eventually { driver.withOwner { $0.reducedNavigation.count >= entries.count - 1 } }
            release.finish()
            try await self.eventually { driver.withOwner { $0.reducedNavigation.count == 4 } }
            let expected = ["navigate_next_item", "navigate_prev_item", "navigate_next_work", "navigate_prev_work"]
            XCTAssertEqual(driver.withOwner { $0.navigationEntries }, expected)
            XCTAssertEqual(driver.withOwner { $0.reducedNavigation }, expected)
            let final = driver.withOwner { $0.snapshot }
            XCTAssertEqual(final.mediaGeneration, initial + 4)
            try await self.eventually { stage.currentSnapshot?.mediaGeneration == final.mediaGeneration }
            XCTAssertEqual(stage.currentSnapshot?.currentTarget?.fileId, "first")
        }
    }

    func testMediaNavigationStopsOnClose() async throws {
        try await checkNavigationInvalidation { $0.beginMediaClose() }
    }

    func testMediaNavigationStopsOnRevocation() async throws {
        try await checkNavigationInvalidation { $0.detachProtectedMediaForAuthRevocation() }
    }

    private func checkNavigationInvalidation(_ invalidate: @MainActor (MediaStageViewController) -> Void) async throws {
        try await withSuspendedNavigation { stage, driver, release in
            stage.performNavigatePrevItem()
            invalidate(stage)
            stage.performNavigateNextWork()
            await Task { @MainActor in }.value
            XCTAssertEqual(driver.withOwner { $0.navigationEntries }, ["navigate_next_item"])
            release.finish()
            await stage.navigationTask?.value
            XCTAssertEqual(driver.withOwner { $0.navigationEntries }, ["navigate_next_item"])
        }
    }

    func testMediaNavigationDropsQueuedInputOnWorkspaceReplacement() async throws {
        try await withSuspendedNavigation { stage, driver, release in
            stage.performNavigatePrevItem()
            let replacement = MediaOpenTarget(
                sessionId: "source", queryGeneration: 7, rowId: "new", title: "New",
                workId: "new", artifactId: "new", bindingId: "new", fileId: "new",
                expectedHash: "hash-new", expectedSize: 100, aliasOccurrence: nil, mediaKind: .image
            )
            await stage.openMediaSequenceFromWorkspace(
                .flat(items: [replacement]), groupIndex: 0, memberIndex: 0, tabId: "tab-main"
            )
            release.finish()
            await stage.navigationTask?.value
            XCTAssertEqual(driver.withOwner { $0.navigationEntries }, ["navigate_next_item"])
            XCTAssertEqual(stage.currentSnapshot?.currentTarget, replacement)
            XCTAssertTrue(driver.withOwner { $0.reducedNavigation.isEmpty })
            stage.performNavigatePrevItem()
            await stage.navigationTask?.value
            XCTAssertEqual(driver.withOwner { $0.navigationEntries }, ["navigate_next_item", "navigate_prev_item"])
            XCTAssertEqual(driver.withOwner { $0.reducedNavigation }, ["navigate_prev_item"])
        }
    }

    func testMediaNavigationDropsQueuedInputOnSameQueryInspectorOpen() async throws {
        try await withSuspendedNavigation(holdReply: true) { stage, driver, release in
            try await self.eventually { stage.currentSnapshot?.currentTarget?.fileId == "video" }
            stage.performNavigatePrevItem()
            let replacement = MediaOpenTarget(
                sessionId: "source", queryGeneration: 7, rowId: "a", title: "Other member",
                workId: "a", artifactId: "other", bindingId: "other", fileId: "other",
                expectedHash: "hash-other", expectedSize: 100, aliasOccurrence: nil, mediaKind: .image
            )
            let pane = await stage.host.openMediaFromView(
                tabId: "tab-main", viewPaneId: "pane-view-1", target: replacement
            )
            XCTAssertEqual(pane, stage.paneId)
            try await self.eventually { stage.currentSnapshot?.currentTarget == replacement }
            release.finish()
            await stage.navigationTask?.value
            XCTAssertEqual(driver.withOwner { $0.navigationEntries }, ["navigate_next_item"])
            XCTAssertEqual(stage.currentSnapshot?.currentTarget, replacement)
        }
    }

    func testMediaNavigationPreservesReverseAcrossDeferredStep() async throws {
        try await withSuspendedNavigation(deferNextItem: true) { stage, driver, release in
            release.finish()
            await stage.navigationTask?.value
            XCTAssertEqual(stage.currentSnapshot?.currentTarget?.fileId, "first")
            // Recovery applies the initial envelope synchronously on the main actor. Queue the
            // reverse key inside that call, before the deferred step reaches the stage observer.
            var delivered = false
            let token = stage.host.observeMediaStage(paneId: stage.paneId) { snapshot in
                guard snapshot.currentTarget?.fileId == "video", !delivered else { return }
                XCTAssertNotNil(stage.navigationTask)
                XCTAssertEqual(driver.withOwner { $0.navigationEntries }, ["navigate_next_item"])
                delivered = true
            }
            defer { stage.host.removeMediaStageObserver(paneId: stage.paneId, token: token) }
            driver.withOwner { state in
                state.beforeNextObservation = { [weak driver, weak stage] in
                    guard let driver, let stage else { return }
                    XCTAssertEqual(stage.currentSnapshot?.currentTarget?.fileId, "first")
                    stage.performNavigatePrevItem()
                    driver.withOwner { state in
                        guard case let .works(groups)? = state.sequence else {
                            return XCTFail("Missing navigation fixture")
                        }
                        state.memberIndex = 1
                        state.revision += 1
                        state.snapshot = MediaStageSnapshot(
                            paneId: stage.paneId, openId: state.snapshot.openId, mediaGeneration: state.snapshot.mediaGeneration + 1,
                            currentTarget: groups[0].members[1]
                        )
                    }
                }
            }
            driver.signalDeliveryGap()
            try await self.eventually { delivered }
            await stage.navigationTask?.value
            XCTAssertEqual(driver.withOwner { $0.navigationEntries }, ["navigate_next_item", "navigate_prev_item"])
            XCTAssertEqual(driver.withOwner { $0.snapshot.currentTarget?.fileId }, "first")
            XCTAssertEqual(stage.currentSnapshot?.currentTarget?.fileId, "first")
        }
    }

    func testMediaNavigationStopsDuringWorkspaceCloseDrain() async throws {
        try await withSuspendedNavigation(holdReply: true) { stage, driver, release in
            try await self.eventually { stage.currentSnapshot?.currentTarget?.fileId == "video" }
            stage.performNavigatePrevItem()
            let host = stage.host
            let (hold, resume) = AsyncStream<Void>.makeStream()
            var draining = false
            let token = host.registerActiveViewEditorInvalidator {
                draining = true
                for await _ in hold {}
            }
            defer {
                resume.finish()
                host.unregisterActiveViewEditorInvalidator(token)
            }
            let closing = Task { @MainActor in await host.closeAll() }
            try await self.eventually { draining }
            XCTAssertFalse(host.isClosed)
            release.finish()
            await stage.navigationTask?.value
            stage.performNavigateNextWork()
            await stage.navigationTask?.value
            XCTAssertEqual(driver.withOwner { $0.navigationEntries }, ["navigate_next_item"])
            resume.finish()
            let report = await closing.value
            self.host = nil
            XCTAssertTrue(report.clean, "\(report.errors)")
        }
    }

    func testMediaNavigationRejectsReusedPaneId() async throws {
        try await withSuspendedNavigation { stage, driver, release in
            stage.performNavigatePrevItem()
            let app = try XCTUnwrap(stage.host.appDriver as? ContractAppDriver)
            let replacement = ContractMediaStageDriver(paneId: stage.paneId)
            app.mediaDrivers.withLock { $0[stage.paneId] = replacement }
            defer { app.mediaDrivers.withLock { $0[stage.paneId] = driver } }
            release.finish()
            await stage.navigationTask?.value
            stage.performNavigateNextWork()
            await stage.navigationTask?.value
            XCTAssertTrue(replacement.withOwner { $0.navigationEntries.isEmpty })
            XCTAssertEqual(driver.withOwner { $0.navigationEntries }, ["navigate_next_item"])
        }
    }

    func testWorkspaceParticipantPreservesSequenceAcrossGroupsAndDrainsOnce() async throws {
        let workspace = ContractWorkspaceDriver(initial: makeSplitWorkspace())
        let app = ContractAppDriver(workspace: workspace)
        let host = try await UiHostController.open(appDriver: app)
        self.host = host
        let pane = "pane-media-1"
        let stage = MediaStageViewController(host: host, tabId: "tab-main", paneId: pane)
        stage.loadViewIfNeeded()
        let participant: any MediaStageDrainParticipant = stage
        let driver = try XCTUnwrap(app.mediaDrivers.withLock { $0[pane] })
        driver.withOwner {
            $0.nativeHostAttached = true
            $0.deferActiveMediaOpen = true
        }
        func target(_ work: String, _ file: String) -> MediaOpenTarget {
            MediaOpenTarget(
                sessionId: "source", queryGeneration: 7, rowId: work, title: file,
                workId: work, artifactId: file, bindingId: file, fileId: file,
                expectedHash: "hash-\(file)", expectedSize: 100, aliasOccurrence: nil, mediaKind: .image
            )
        }
        let binding = target("x", "single").asPaneBinding
        let selected = await host.dispatchWorkspace(
            .doubleClickMedia(tabId: "tab-main", paneId: "pane-view-1", media: binding)
        )
        XCTAssertEqual(selected?.tabs["tab-main"]?.root.findPane(pane)?.mediaState?.binding, binding)
        try await eventually {
            host.mediaStageSnapshot(for: pane)?.currentTarget?.asPaneBinding == binding
                && workspace.withOwner { $0.completed.contains("open_media_in_pane") }
                && driver.withOwner { $0.sequence == .flat(items: [binding.workspaceTarget(tabId: "tab-main")]) }
        }

        let second = target("a", "second")
        let third = target("b", "third")
        let sequence = MediaSequence.works(groups: [
            WorkMediaGroup(workId: "a", title: "A", rating100: nil, members: [target("a", "first"), second]),
            WorkMediaGroup(workId: "b", title: "B", rating100: nil, members: [third]),
        ])
        await participant.openMediaSequenceFromWorkspace(sequence, groupIndex: 0, memberIndex: 1, tabId: "tab-main")
        XCTAssertEqual(driver.withOwner { $0.sequence }, sequence)
        XCTAssertEqual(host.mediaStageSnapshot(for: pane)?.currentTarget, second)
        let openId = try XCTUnwrap(host.mediaStageSnapshot(for: pane)?.openId)
        let next = await host.dispatchMediaStage(paneId: pane, .navigateNextItem(expectedOpenId: openId))
        XCTAssertEqual(next?.currentTarget, third)

        host.retainMediaParticipantForRetirement(paneId: pane, participant: participant)
        let report = await host.closeAll()
        self.host = nil
        XCTAssertTrue(report.clean, "\(report.errors)")
        XCTAssertEqual(driver.completedReplies, ["audio_stopped", "surfaces_released", "backend_closed"])
        XCTAssertEqual(driver.withOwner { $0.closeCalls }, 1)
    }

    func testMediaCloseCancelsAndAwaitsInFlightAttachTaskBeforeAwaitBackendClose() async throws {
        let app = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: makeSplitWorkspace()))
        let host = try await UiHostController.open(appDriver: app)
        self.host = host
        let pane = "pane-media-1"
        let stage = MediaStageViewController(host: host, tabId: "tab-main", paneId: pane)
        stage.loadViewIfNeeded()
        let driver = try XCTUnwrap(app.mediaDrivers.withLock { $0[pane] })
        driver.withOwner { $0.nativeHostAttached = true }

        let attachCancelled = LockedBox(false)
        let attachCompleted = LockedBox(false)
        let releaseAttach = ContractReturnBarrier()
        let attachTask = Task<Void, Never> {
            await withTaskCancellationHandler {
                await releaseAttach.hold()
            } onCancel: {
                attachCancelled.withLock { $0 = true }
            }
            attachCompleted.withLock { $0 = true }
        }
        stage.installInFlightAttachTaskForTesting(attachTask)

        var report: UiCloseReport?
        let closeTask = Task { @MainActor in
            report = await host.closeAll()
        }

        // Wait until awaitBackendClose cancels attachTask; backend_closed MUST NOT be sent while attachTask is still running!
        try await eventually { attachCancelled.withLock { $0 } }
        XCTAssertFalse(driver.completedReplies.contains("backend_closed"),
                       "backend_closed must wait until in-flight attachTask finishes")
        XCTAssertNil(report)

        await releaseAttach.release()
        await closeTask.value
        self.host = nil

        XCTAssertTrue(attachCompleted.withLock { $0 })
        let finalReport = try XCTUnwrap(report)
        XCTAssertTrue(finalReport.clean, "Close after awaiting attachTask must be clean: \(finalReport.errors)")
        XCTAssertEqual(driver.completedReplies, ["audio_stopped", "surfaces_released", "backend_closed"])
    }

    func testRetiredMediaAndWorkspaceTasksDuringShutdownDoNotLeakUnacknowledgedReceipts() async throws {
        @MainActor
        final class RetiringAudioParticipant: MediaStageDrainParticipant {
            let mediaPaneId: String
            let onMute: @MainActor () -> Void
            init(mediaPaneId: String, onMute: @escaping @MainActor () -> Void) {
                self.mediaPaneId = mediaPaneId
                self.onMute = onMute
            }
            func applyMuteAudioImmediately() async { onMute() }
            func applyAudioState(volume: Float, effectiveMuted: Bool) async {}
            func stopAudioTrackImmediately() async {}
            func pauseMediaFromWorkspace() {}
            func resumeMediaFromWorkspace(positionMs: UInt64) {}
            func openMediaSequenceFromWorkspace(_ sequence: MediaSequence, groupIndex: Int, memberIndex: Int, tabId: String) async {
                XCTFail("A retiring audio participant must not receive a new sequence")
            }
            func receiveMediaDrainProgress(pendingWork: [PendingMediaStageWork]) {}
            func detachProtectedMediaForAuthRevocation() {}
            func beginMediaClose() {}
            func finishMediaClose() -> [String] { [] }
        }

        let workspace = ContractWorkspaceDriver(initial: makeSplitWorkspace())
        let app = ContractAppDriver(workspace: workspace)
        let host = try await UiHostController.open(appDriver: app)
        self.host = host
        let pane = "pane-media-1"
        let stage = MediaStageViewController(host: host, tabId: "tab-main", paneId: pane)
        stage.loadViewIfNeeded()
        let mediaDriver = try XCTUnwrap(app.mediaDrivers.withLock { $0[pane] })
        mediaDriver.withOwner { $0.nativeHostAttached = true }

        // 1. Exercise `startWorkspaceWork` hitting `.retired` while `completeWorkJson` and `reconcileWork` throw Closed!
        let wsMuteExecuted = LockedBox(false)
        let retiringParticipant = RetiringAudioParticipant(mediaPaneId: "pane-retiring-ws") {
            workspace.withOwner { s in
                s.queue.removeAll()
                s.receipts.closeOnCompleteAndReconcile = true
            }
            wsMuteExecuted.withLock { $0 = true }
        }
        host.registerMediaParticipant(retiringParticipant)
        let wsEnv: UiSnapshotEnvelope = try workspace.withOwner { s in
            let work = s.receipts.issue(JSONValue.object([
                "kind": .string("mute_audio_pane"),
                "pane_id": .string("pane-retiring-ws"),
            ]))
            s.queue.append(work)
            s.receipts.pendingRevision += 1
            s.revision += 1
            return try workspace.makeSnapshot(s: s)
        }
        workspace.publish(wsEnv)
        try await eventually { wsMuteExecuted.withLock { $0 } }
        // Yield a tick for `startWorkspaceWork`'s catch branch to observe `.retired` and prune `submittedWorkspaceReplies`.
        try await Task.sleep(for: .milliseconds(30))
        host.unregisterMediaParticipant(paneId: "pane-retiring-ws")

        // 2. Exercise `completeMediaStageWork` hitting `.retired` while `completeWorkJson` and `reconcileWork` throw Closed!
        let mediaTask = mediaDriver.withOwner { s in
            s.receipts.issue(MediaStageWork.applyAudio(paneId: pane, volume: 0.5, userMuted: false), generation: 1)
        }
        mediaDriver.withOwner { $0.receipts.closeOnCompleteAndReconcile = true }
        await host.completeMediaStageWork(paneId: pane, task: mediaTask.identity, reply: .audioStopped(error: nil))

        // Restore normal close flow and verify zero unacknowledged receipt errors!
        workspace.withOwner { $0.receipts.closeOnCompleteAndReconcile = false }
        mediaDriver.withOwner { $0.receipts.closeOnCompleteAndReconcile = false }
        let wsReport = await host.closeAll()
        self.host = nil
        XCTAssertTrue(wsReport.clean, "Retired task errors during shutdown must not leak receipts: \(wsReport.errors)")
        XCTAssertFalse(wsReport.errors.contains { $0.contains("Native work receipts remain unacknowledged") })
    }

    func testContractMediaStageDriverCloseEliminatesLostWakeup() async throws {
        let driver = ContractMediaStageDriver(paneId: "pane-lost-wakeup")
        driver.withOwner {
            $0.nativeHostAttached = true
            $0.closeWatchdogSeconds = nil
            $0.snapshot = MediaStageSnapshot(
                paneId: "pane-lost-wakeup", openId: $0.snapshot.openId,
                closePhase: .closed(report: MediaStageCloseReport(
                    paneId: "pane-lost-wakeup",
                    readErrors: [],
                    backendErrors: [],
                    cleanupErrors: [],
                    coalescedCloseRequests: 0,
                    skippedRustReaderClose: false
                ))
            )
        }
        let report = try await driver.close()
        XCTAssertTrue(report.clean)
        XCTAssertTrue(report.errors.isEmpty)
    }

    // MARK: W0D: Mac Catalyst P0 Pure Visual Fixes & Raw Identifier Cleanup

    func testW0DSidebarDeduplicatesImportedFileAndNewViewAndNeutralizesFooter() async throws {
        let builtinTabSpecs: [(String, String, SidebarPinState)] = [
            ("subscriptions", "Subscriptions", .iconOnly),
            ("recent_imports", "Recent Imports", .iconOnly),
            ("rated", "Rated", .iconOnly),
            ("native", "native", .normal),
            ("imported-file", "imported-file", .normal),
            ("stash", "stash", .normal),
            ("similar", "similar", .normal),
        ]
        var tabs: [String: WorkspaceTab] = [:]
        for (id, title, pin) in builtinTabSpecs {
            let pane = Pane(
                paneId: "pane-\(id)",
                kind: .view(ViewPaneState(sessionId: "sess-\(id)", context: ViewPaneContext(viewId: id)))
            )
            tabs[id] = WorkspaceTab(
                tabId: id, title: title, pinState: pin, kind: .independent(viewId: id), root: .leaf(pane)
            )
        }
        let ws = WorkspaceSnapshot(
            workspaceId: "ws-w0d-sidebar",
            activeTabId: "recent_imports",
            activeFixedEntry: nil,
            focusedPaneId: "pane-recent_imports",
            activeAudioPaneId: nil,
            iconOnlyTabs: ["subscriptions", "recent_imports", "rated"],
            normalTabs: ["native", "imported-file", "stash", "similar"],
            unpinnedTabs: [],
            fixedBottom: [],
            tabs: tabs,
            closed: false
        )
        let linkedMountId = "0194b3a2-7c9d-7e81-a4f2-8c91d4a30b12"
        let importedPresetSpec = ViewSpec(
            name: "imported-file",
            source: .directory(viewId: linkedMountId, subroot: ["imported-files"]),
            presentation: ViewPresentation(layout: .column)
        )
        let customSpec = ViewSpec(
            name: "Favorites",
            source: .works,
            presentation: ViewPresentation(layout: .list)
        )
        let appDriver = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: ws))
        let host = try await UiHostController.open(appDriver: appDriver)
        self.host = host
        let catalogJson = try UiJson.encode(ViewListEnvelope(
            builtin: [
                AppBuiltinViewPreset(id: "imported_file", pinState: .normal, spec: importedPresetSpec),
            ],
            persisted: [
                ViewRecord(itemId: linkedMountId, spec: importedPresetSpec, enabled: true),
                ViewRecord(itemId: "custom-fav-1", spec: customSpec, enabled: true),
            ]
        ))
        appDriver.customViewsCatalogJson.withLock { $0 = catalogJson }
        await host.reloadViewsCatalog()

        let sidebarVC = SidebarViewController(host: host)
        _ = try mountInWindow(sidebarVC, size: CGSize(width: 240, height: 640))
        sidebarVC.view.layoutIfNeeded()
        sidebarVC.sidebarCollectionView.layoutIfNeeded()

        // Translucent sidebar material spans full height.
        let material = try XCTUnwrap(findView(withAccessibilityId: "trove.sidebar.material", in: sidebarVC.view) as? UIVisualEffectView)
        XCTAssertEqual(material.frame, sidebarVC.view.bounds)

        // Single New View entry in header; zero duplicate catalog `imported-file` or `New View…` rows!
        XCTAssertNotNil(findView(withAccessibilityId: "trove.sidebar.new-view", in: sidebarVC.view))
        XCTAssertNil(findView(withAccessibilityId: "trove.sidebar.item.new-view", in: sidebarVC.view))
        XCTAssertNil(findView(withAccessibilityId: "trove.sidebar.catalog.imported_file", in: sidebarVC.view))
        XCTAssertNil(findView(withAccessibilityId: "trove.sidebar.catalog.imported-file", in: sidebarVC.view))
        XCTAssertNil(findView(withAccessibilityId: "trove.sidebar.catalog.\(linkedMountId)", in: sidebarVC.view))
        XCTAssertNotNil(findView(withAccessibilityId: "trove.sidebar.tab.imported-file", in: sidebarVC.view))
        XCTAssertNotNil(findView(withAccessibilityId: "trove.sidebar.catalog.custom-fav-1", in: sidebarVC.view))

        // Consistent outline SF Symbol for `rated` (no mixed solid star.fill) and neutral secondary footer buttons.
        XCTAssertEqual(SidebarViewController.symbolName(forViewId: "rated"), "star")
        for control in sidebarVC.fixedBottomControls {
            XCTAssertEqual(control.configuration?.baseForegroundColor, .secondaryLabel)
            XCTAssertEqual(control.configuration?.background.backgroundColor, .clear)
        }
    }

    func testW0DPaneFocusRemovesSinglePaneBorderAndUsesTopBarWhenSplit() async throws {
        // 1. Single pane: zero outer blue rectangle and hidden top focus bar!
        let singlePane = Pane(
            paneId: "pane-single",
            kind: .view(ViewPaneState(sessionId: "sess-single", context: ViewPaneContext(viewId: "recent_imports")))
        )
        let singleWs = WorkspaceSnapshot(
            workspaceId: "ws-single",
            activeTabId: "tab-single",
            activeFixedEntry: nil,
            focusedPaneId: "pane-single",
            activeAudioPaneId: nil,
            iconOnlyTabs: [],
            normalTabs: ["tab-single"],
            unpinnedTabs: [],
            fixedBottom: [],
            tabs: [
                "tab-single": WorkspaceTab(
                    tabId: "tab-single", title: "Recent", pinState: .normal,
                    kind: .independent(viewId: "recent_imports"), root: .leaf(singlePane)
                ),
            ],
            closed: false
        )
        let singleHost = try await UiHostController.open(appDriver: ContractAppDriver(workspace: ContractWorkspaceDriver(initial: singleWs)))
        let singleTree = PaneTreeContainerViewController(host: singleHost, layoutChrome: .zeroDividerNet)
        _ = try mountInWindow(singleTree, size: CGSize(width: 900, height: 600))
        let singleWrapper = try XCTUnwrap(findView(withAccessibilityId: "trove.pane-wrapper.pane-single", in: singleTree.view))
        let singleFocusBar = try XCTUnwrap(findView(withAccessibilityId: "trove.pane-wrapper.pane-single.focus-bar", in: singleWrapper))
        XCTAssertEqual(singleWrapper.layer.borderWidth, 0, accuracy: 0.01)
        XCTAssertTrue(singleFocusBar.isHidden)
        _ = await singleHost.closeAll()

        // 2. Multi-pane split: focused pane gets 2pt top focus accent bar + subtle hairline (never 1.5pt perimeter border).
        let splitHost = try await UiHostController.open(appDriver: ContractAppDriver(workspace: ContractWorkspaceDriver(initial: makeSplitWorkspace())))
        self.host = splitHost
        let splitTree = PaneTreeContainerViewController(host: splitHost, layoutChrome: .zeroDividerNet)
        _ = try mountInWindow(splitTree, size: CGSize(width: 1000, height: 600))
        let focusedWrapper = try XCTUnwrap(findView(withAccessibilityId: "trove.pane-wrapper.pane-view-1", in: splitTree.view))
        let unfocusedWrapper = try XCTUnwrap(findView(withAccessibilityId: "trove.pane-wrapper.pane-media-1", in: splitTree.view))
        let focusedBar = try XCTUnwrap(findView(withAccessibilityId: "trove.pane-wrapper.pane-view-1.focus-bar", in: focusedWrapper))
        let unfocusedBar = try XCTUnwrap(findView(withAccessibilityId: "trove.pane-wrapper.pane-media-1.focus-bar", in: unfocusedWrapper))
        XCTAssertFalse(focusedBar.isHidden)
        XCTAssertEqual(focusedBar.frame.height, 2.0, accuracy: 0.1)
        XCTAssertTrue(unfocusedBar.isHidden)
        XCTAssertGreaterThan(focusedWrapper.layer.borderWidth, 0)
        XCTAssertLessThanOrEqual(focusedWrapper.layer.borderWidth, 1.0)
        XCTAssertLessThanOrEqual(unfocusedWrapper.layer.borderWidth, 1.0)
    }

    func testW0DInspectorWarmGoldStarsTitledUndoToastAndMediaStageGradientScrims() async throws {
        let rawUuid = "0194b3a2-7c9d-7e81-a4f2-8c91d4a30b12"
        let appDriver = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: makeSplitWorkspace()))
        let host = try await UiHostController.open(appDriver: appDriver)
        self.host = host

        let inspectorVC = InspectorViewController(host: host, paneId: "pane-view-1")
        _ = try mountInWindow(inspectorVC, size: CGSize(width: 320, height: 600))
        let inspDriver = try XCTUnwrap(appDriver.inspectorDrivers.withLock { $0.first })
        appDriver.actionCenter.setWorkState(workId: rawUuid, rating100: nil, versionCounter: 1, enforceOcc: false)
        try inspDriver.setSnapshot(InspectorSnapshot(
            generation: 1, phase: .ready,
            target: InspectorTarget(rowId: "r-sunset", itemId: rawUuid, workId: rawUuid, artifactId: nil, bindingId: nil, fileId: nil, expectedHash: nil, expectedSize: nil),
            detail: InspectorDetail(
                title: "Sunset 01",
                rating100: nil,
                disambiguation: .singleWork(workId: rawUuid, workTitle: "Sunset 01", rating100: nil)
            ),
            canPreview: true, canRate: true, ratingDisabledReason: nil, resolvedWorkId: rawUuid
        ))
        try await eventually { inspectorVC.isRatingInteractive }

        XCTAssertTrue(inspectorVC.dispatchRating(stars: 4))
        try await eventually {
            inspectorVC.isUndoToastVisible && inspectorVC.currentSnapshot.detail?.rating100 == 80
        }

        // Filled stars use warm gold; 5th unfilled star uses muted tertiaryLabel.
        let star4 = try XCTUnwrap(findView(withAccessibilityId: "trove.inspector.star.4", in: inspectorVC.view) as? UIButton)
        let star5 = try XCTUnwrap(findView(withAccessibilityId: "trove.inspector.star.5", in: inspectorVC.view) as? UIButton)
        XCTAssertEqual(star4.tintColor, InspectorViewController.warmGoldStarColor)
        XCTAssertEqual(star5.tintColor, .tertiaryLabel)

        // Undo toast displays human-readable work title from Rust `presentationFormatUndoSummaryJson` and NEVER leaks the 36-char raw UUID!
        let undoLabel = try XCTUnwrap(findView(withAccessibilityId: "trove.inspector.undo-label", in: inspectorVC.view) as? UILabel)
        XCTAssertEqual(undoLabel.text, "Rated \"Sunset 01\" 4★")
        XCTAssertFalse(undoLabel.text?.contains(rawUuid) == true)

        // Media stage overlays use CAGradientLayer scrims rather than flat opaque bars.
        let mediaVC = MediaStageViewController(host: host, tabId: "tab-main", paneId: "pane-media-1")
        _ = try mountInWindow(mediaVC, size: CGSize(width: 640, height: 480))
        let topScrim = try XCTUnwrap(findView(withAccessibilityId: "trove.media.top-scrim", in: mediaVC.view))
        let bottomScrim = try XCTUnwrap(findView(withAccessibilityId: "trove.media.bottom-scrim", in: mediaVC.view))
        XCTAssertTrue(topScrim.layer.sublayers?.contains(where: { $0 is CAGradientLayer }) == true)
        XCTAssertTrue(bottomScrim.layer.sublayers?.contains(where: { $0 is CAGradientLayer }) == true)
        XCTAssertEqual(topScrim.backgroundColor, .clear)
        XCTAssertEqual(bottomScrim.backgroundColor, .clear)

        #if targetEnvironment(macCatalyst)
        if let windowScene = UIApplication.shared.connectedScenes.compactMap({ $0 as? UIWindowScene }).first {
            let delegate = TroveSceneDelegate()
            delegate.configureTitlebar(for: windowScene)
            XCTAssertEqual(windowScene.titlebar?.titleVisibility, .hidden)
            XCTAssertEqual(windowScene.titlebar?.toolbarStyle, .unifiedCompact)
            XCTAssertEqual(windowScene.titlebar?.separatorStyle, UITitlebarSeparatorStyle.none)
            XCTAssertNotNil(windowScene.titlebar?.toolbar)
        }
        #endif
    }

    // MARK: - W3B: Mac Catalyst P1-P2 UX & High-Frequency Interaction Polish Contracts

    func testW3BListThumbnailsInlineStarRatingTargetFreezeClearAndReadOnlyGating() async throws {
        let thumbHash1 = String(repeating: "a", count: 64)
        let row1 = ViewRow(
            rowId: "r-1",
            itemId: "item-1",
            workId: "work-1",
            title: "Mountain Clip",
            subtitle: "Local",
            fields: [
                RowFieldValue(key: "work.rating100", format: .rating, value: .empty),
                RowFieldValue(key: "work.source", format: .text, value: .text("Local")),
            ],
            mediaRef: MediaRef(
                fileId: "file-1",
                expectedHash: thumbHash1,
                expectedSize: 1024,
                mediaType: "video/mp4",
                mediaKind: .video,
                width: 1920,
                height: 1080,
                durationMs: 95_000
            ),
            availableActions: [
                AvailableAction(key: "work.rate", scope: .row, enabled: true, disabledReason: nil, input: nil),
            ],
            currentRating100: nil,
            workVersion: [ItemPeerVersion(peerId: "1", counter: 1)]
        )
        let row2 = ViewRow(
            rowId: "r-2",
            itemId: "item-2",
            workId: "work-2",
            title: "Locked Work",
            subtitle: "Local",
            fields: [
                RowFieldValue(key: "work.rating100", format: .rating, value: .rating100(60)),
                RowFieldValue(key: "work.source", format: .text, value: .text("Local")),
            ],
            availableActions: [
                AvailableAction(key: "work.rate", scope: .row, enabled: false, disabledReason: "multi_work_ambiguous", input: nil),
            ],
            currentRating100: 60,
            workVersion: [ItemPeerVersion(peerId: "1", counter: 1)]
        )
        let row3Orphan = ViewRow(
            rowId: "r-3",
            itemId: nil,
            workId: nil,
            title: "Orphan Frame.png",
            subtitle: "Disk",
            fields: [
                RowFieldValue(key: "work.rating100", format: .rating, value: .empty),
                RowFieldValue(key: "work.source", format: .text, value: .text("Disk")),
            ],
            mediaRef: MediaRef(
                fileId: "file-orphan",
                expectedHash: String(repeating: "b", count: 64),
                expectedSize: 512,
                mediaType: "image/png",
                mediaKind: .image,
                width: 640,
                height: 480,
                durationMs: nil
            ),
            currentRating100: nil
        )

        let wideCols = [
            ListColumnSpec(fieldKey: "work.title", label: "Title", width: 260, minWidth: 160, sortable: true, compactPriority: 1),
            ListColumnSpec(fieldKey: "work.rating100", label: "Rating", width: 120, minWidth: 96, sortable: true, compactPriority: 2),
            ListColumnSpec(fieldKey: "work.source", label: "Source", width: 140, minWidth: 80, sortable: false, compactPriority: 3),
        ]
        let viewSnap = ViewSnapshot(
            sessionId: "sess-w3b-list",
            viewId: "recent_imports",
            title: "Recent Imports",
            sourceKind: .works,
            generation: 1,
            revision: 1,
            phase: .ready,
            capabilities: ViewCapabilities(canSearch: true, canRate: true, canEditView: true, canRerandomize: false, supportedLayouts: [.list, .gallery]),
            layout: .list,
            rows: [row1, row2, row3Orphan],
            selection: "r-1",
            listColumns: ListColumnsLayoutSnapshot(
                isCompact: false,
                showStickyHeader: true,
                availableWidth: 900,
                minWideWidth: 494,
                visibleColumns: wideCols
            )
        )
        let pane = Pane(
            paneId: "pane-list",
            kind: .view(ViewPaneState(sessionId: "sess-w3b-list", context: ViewPaneContext(viewId: "recent_imports", layout: .list)))
        )
        let ws = WorkspaceSnapshot(
            workspaceId: "ws-w3b-list",
            activeTabId: "tab-list",
            activeFixedEntry: nil,
            focusedPaneId: "pane-list",
            activeAudioPaneId: nil,
            iconOnlyTabs: [],
            normalTabs: ["tab-list"],
            unpinnedTabs: [],
            fixedBottom: [],
            tabs: ["tab-list": WorkspaceTab(tabId: "tab-list", title: "Recent", pinState: .normal, kind: .independent(viewId: "recent_imports"), root: .leaf(pane))],
            closed: false
        )
        let viewDriver = ContractViewDriver(initial: viewSnap)
        let appDriver = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: ws), views: ["sess-w3b-list": viewDriver])
        appDriver.actionCenter.setWorkState(workId: "work-1", rating100: nil, versionCounter: 1, enforceOcc: false)
        appDriver.actionCenter.setWorkState(workId: "work-2", rating100: 60, versionCounter: 1, enforceOcc: false)

        let ctx = try XCTUnwrap(CGContext(
            data: nil, width: 4, height: 3, bitsPerComponent: 8, bytesPerRow: 16,
            space: CGColorSpaceCreateDeviceRGB(), bitmapInfo: CGImageAlphaInfo.premultipliedLast.rawValue
        ))
        let decodedCg = try XCTUnwrap(ctx.makeImage())

        let host = try await UiHostController.open(appDriver: appDriver)
        self.host = host
        host.thumbnailDecoder = { _ in (decodedCg, 48) }

        let vp = ViewPaneViewController(host: host, tabId: "tab-list", paneId: "pane-list", sessionId: "sess-w3b-list", viewId: "recent_imports")
        _ = try mountInWindow(vp, size: CGSize(width: 900, height: 600))
        try await eventually { vp.compactListCollectionView.visibleCells.count == 3 }
        vp.view.layoutIfNeeded()
        vp.compactListCollectionView.layoutIfNeeded()

        // 1. Crisp 4:3 thumbnail container (48x36pt, cornerRadius 6pt) wired to thumbnail surface/cache.
        let thumbBox = try XCTUnwrap(findView(withAccessibilityId: "trove.view.list.row.r-1.thumb", in: vp.compactListCollectionView))
        XCTAssertEqual(thumbBox.frame.width, 48, accuracy: 0.5)
        XCTAssertEqual(thumbBox.frame.height, 36, accuracy: 0.5)
        XCTAssertEqual(thumbBox.layer.cornerRadius, 6, accuracy: 0.1)
        let thumbImgView = try XCTUnwrap(findView(withAccessibilityId: "trove.view.list.row.r-1.thumb.image", in: vp.compactListCollectionView) as? UIImageView)
        try await eventually { thumbImgView.image != nil }

        // 2. Inline 1-click 5-star rating on row 1 (rateable) vs disabled on locked row 2 & orphan row 3!
        let r1Star4 = try XCTUnwrap(findView(withAccessibilityId: "trove.view.list.row.r-1.star.4", in: vp.compactListCollectionView) as? UIButton)
        let r2Star4 = try XCTUnwrap(findView(withAccessibilityId: "trove.view.list.row.r-2.star.4", in: vp.compactListCollectionView) as? UIButton)
        let r3Star4 = try XCTUnwrap(findView(withAccessibilityId: "trove.view.list.row.r-3.star.4", in: vp.compactListCollectionView) as? UIButton)
        XCTAssertTrue(r1Star4.isEnabled)
        XCTAssertFalse(r2Star4.isEnabled, "Explicitly disabled rate action must disable inline list stars")
        XCTAssertFalse(r3Star4.isEnabled, "Orphan row without workId must disable inline list stars")

        // Tap star 4 on row 1 -> rates work-1 to 80!
        r1Star4.sendActions(for: .touchUpInside)
        try await eventually { appDriver.actionCenter.currentRating(for: "work-1") == 80 }

        // 3. Target freeze: change selection to r-2, then rate frozen row1 -> MUST update work-1 and NEVER touch work-2!
        try viewDriver.pushCustomSnapshot { cur in
            ViewSnapshot(
                sessionId: cur.sessionId, viewId: cur.viewId, title: cur.title, sourceKind: cur.sourceKind,
                generation: cur.generation, revision: cur.revision + 1, phase: cur.phase,
                capabilities: cur.capabilities, layout: cur.layout, rows: cur.rows,
                selection: "r-2", listColumns: cur.listColumns
            )
        }
        try await eventually { vp.currentSnapshot?.selection == "r-2" }
        let row1Rated80 = ViewRow(
            rowId: row1.rowId, itemId: row1.itemId, workId: row1.workId, title: row1.title,
            subtitle: row1.subtitle, fields: [RowFieldValue(key: "work.rating100", format: .rating, value: .rating100(80))],
            mediaRef: row1.mediaRef, availableActions: row1.availableActions,
            currentRating100: 80, workVersion: row1.workVersion
        )
        let frozeOk = await vp.performInlineRowRating(row: row1Rated80, stars: 5)
        XCTAssertTrue(frozeOk)
        XCTAssertEqual(appDriver.actionCenter.currentRating(for: "work-1"), 100)
        XCTAssertEqual(appDriver.actionCenter.currentRating(for: "work-2"), 60, "Target freeze must never misroute write to selected row")

        // 4. Repeat-clicking active star 5 clears rating to nil cleanly!
        let row1Rated100 = ViewRow(
            rowId: row1.rowId, itemId: row1.itemId, workId: row1.workId, title: row1.title,
            subtitle: row1.subtitle, fields: [RowFieldValue(key: "work.rating100", format: .rating, value: .rating100(100))],
            mediaRef: row1.mediaRef, availableActions: row1.availableActions,
            currentRating100: 100, workVersion: row1.workVersion
        )
        let clearOk = await vp.performInlineRowRating(row: row1Rated100, stars: 5)
        XCTAssertTrue(clearOk)
        XCTAssertNil(appDriver.actionCenter.currentRating(for: "work-1"), "Clicking active star must clear rating")

        // 5. Read-only ceiling disables ALL inline list stars and blocks writes!
        try viewDriver.pushCustomSnapshot { cur in
            ViewSnapshot(
                sessionId: cur.sessionId, viewId: cur.viewId, title: cur.title, sourceKind: cur.sourceKind,
                generation: cur.generation, revision: cur.revision + 1, phase: cur.phase,
                capabilities: cur.capabilities, readOnlyCeiling: true, layout: cur.layout, rows: cur.rows,
                selection: cur.selection, listColumns: cur.listColumns
            )
        }
        try await eventually {
            let btn = findView(withAccessibilityId: "trove.view.list.row.r-1.star.4", in: vp.compactListCollectionView) as? UIButton
            return btn?.isEnabled == false
        }
        let blockedInRo = await vp.performInlineRowRating(row: row1, stars: 3)
        XCTAssertFalse(blockedInRo)
        XCTAssertNil(appDriver.actionCenter.currentRating(for: "work-1"))
    }

    func testW3BGalleryMetadataBadgesCollapsedZoomBarAndInlineQuickRate() async throws {
        let videoRow = ViewRow(
            rowId: "g-1",
            itemId: "item-g1",
            workId: "work-g1",
            title: "Canyon Aerial",
            fields: [
                RowFieldValue(key: "work.rating100", format: .rating, value: .rating100(80)),
                RowFieldValue(key: "work.memberCount", format: .number, value: .integer(4)),
            ],
            mediaRef: MediaRef(
                fileId: "file-g1",
                expectedHash: String(repeating: "c", count: 64),
                expectedSize: 2048,
                mediaType: "video/mp4",
                mediaKind: .video,
                width: 1920,
                height: 1080,
                durationMs: 125_000
            ),
            currentRating100: 80,
            workVersion: [ItemPeerVersion(peerId: "1", counter: 1)]
        )
        let imageRow = ViewRow(
            rowId: "g-2",
            itemId: "item-g2",
            workId: "work-g2",
            title: "Single Still",
            fields: [RowFieldValue(key: "work.memberCount", format: .number, value: .integer(1))],
            mediaRef: MediaRef(
                fileId: "file-g2",
                expectedHash: String(repeating: "d", count: 64),
                expectedSize: 1024,
                mediaType: "image/jpeg",
                mediaKind: .image,
                width: 1200,
                height: 800,
                durationMs: nil
            ),
            currentRating100: nil
        )
        let viewSnap = ViewSnapshot(
            sessionId: "sess-w3b-gallery",
            viewId: "recent_imports",
            title: "Gallery",
            sourceKind: .works,
            generation: 1,
            revision: 1,
            phase: .ready,
            capabilities: ViewCapabilities(canSearch: true, canRate: true, canEditView: true, canRerandomize: false, supportedLayouts: [.list, .gallery]),
            layout: .gallery,
            rows: [videoRow, imageRow],
            selection: "g-1"
        )
        let pane = Pane(
            paneId: "pane-gallery",
            kind: .view(ViewPaneState(sessionId: "sess-w3b-gallery", context: ViewPaneContext(viewId: "recent_imports", layout: .gallery)))
        )
        let ws = WorkspaceSnapshot(
            workspaceId: "ws-w3b-gallery",
            activeTabId: "tab-gallery",
            activeFixedEntry: nil,
            focusedPaneId: "pane-gallery",
            activeAudioPaneId: nil,
            iconOnlyTabs: [],
            normalTabs: ["tab-gallery"],
            unpinnedTabs: [],
            fixedBottom: [],
            tabs: ["tab-gallery": WorkspaceTab(tabId: "tab-gallery", title: "Gallery", pinState: .normal, kind: .independent(viewId: "recent_imports"), root: .leaf(pane))],
            closed: false
        )
        let viewDriver = ContractViewDriver(initial: viewSnap)
        let appDriver = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: ws), views: ["sess-w3b-gallery": viewDriver])
        appDriver.actionCenter.setWorkState(workId: "work-g1", rating100: 80, versionCounter: 1, enforceOcc: false)

        let host = try await UiHostController.open(appDriver: appDriver)
        self.host = host

        let vp = ViewPaneViewController(host: host, tabId: "tab-gallery", paneId: "pane-gallery", sessionId: "sess-w3b-gallery", viewId: "recent_imports")
        _ = try mountInWindow(vp, size: CGSize(width: 960, height: 640))
        try await eventually { vp.galleryGridCollectionView.visibleCells.count == 2 }
        vp.view.layoutIfNeeded()
        vp.galleryGridCollectionView.layoutIfNeeded()

        // 1. Always-on top galleryZoomBar is collapsed; gallery grid reclaims full top viewport height!
        XCTAssertTrue(vp.isGalleryTopZoomBarCollapsed)
        XCTAssertEqual(vp.galleryGridCollectionView.frame.minY, 0, accuracy: 0.5)
        XCTAssertFalse(vp.toolbarGalleryZoomButton.isHidden)

        // 2. Popover exposes S/M/L presets + continuous `trove.view.gallery-zoom` slider!
        let popover = vp.presentGalleryZoomPopover()
        popover.loadViewIfNeeded()
        XCTAssertEqual(popover.view.accessibilityIdentifier, "trove.view.gallery-zoom-popover")
        XCTAssertNotNil(findView(withAccessibilityId: "trove.view.gallery-zoom", in: popover.view) as? UISlider)
        let largeBtn = try XCTUnwrap(findView(withAccessibilityId: "trove.view.gallery-zoom.preset.large", in: popover.view) as? UIButton)
        largeBtn.sendActions(for: .touchUpInside)
        XCTAssertEqual(vp.galleryTileWidth, 220, accuracy: 0.5)
        let smallBtn = try XCTUnwrap(findView(withAccessibilityId: "trove.view.gallery-zoom.preset.small", in: popover.view) as? UIButton)
        smallBtn.sendActions(for: .touchUpInside)
        XCTAssertEqual(vp.galleryTileWidth, 116, accuracy: 0.5)
        vp.galleryZoomControlSlider.value = 180
        vp.galleryZoomControlSlider.sendActions(for: .valueChanged)
        XCTAssertEqual(vp.galleryTileWidth, 180, accuracy: 0.5)

        // 3. Metadata overlay badges: video duration (tabular), multi-member count `4`, warm gold rating `4★`!
        let durationLbl = try XCTUnwrap(findView(withAccessibilityId: "trove.view.gallery.tile.g-1.duration", in: vp.galleryGridCollectionView) as? UILabel)
        let countLbl = try XCTUnwrap(findView(withAccessibilityId: "trove.view.gallery.tile.g-1.member-count", in: vp.galleryGridCollectionView) as? UILabel)
        let ratingLbl = try XCTUnwrap(findView(withAccessibilityId: "trove.view.gallery.tile.g-1.rating-badge", in: vp.galleryGridCollectionView) as? UILabel)
        XCTAssertFalse(durationLbl.isHidden)
        XCTAssertEqual(durationLbl.text?.trimmingCharacters(in: .whitespaces), "2:05")
        XCTAssertFalse(countLbl.isHidden)
        XCTAssertEqual(countLbl.text?.trimmingCharacters(in: .whitespaces), "4")
        XCTAssertFalse(ratingLbl.isHidden)
        XCTAssertEqual(ratingLbl.text?.trimmingCharacters(in: .whitespaces), "4★")
        XCTAssertEqual(ratingLbl.textColor, InspectorViewController.warmGoldStarColor)

        // Unrated single-member image hides duration, member-count, and rating pill badges!
        XCTAssertNil(findView(withAccessibilityId: "trove.view.gallery.tile.g-2.duration", in: vp.galleryGridCollectionView))
        XCTAssertNil(findView(withAccessibilityId: "trove.view.gallery.tile.g-2.member-count", in: vp.galleryGridCollectionView))
        XCTAssertNil(findView(withAccessibilityId: "trove.view.gallery.tile.g-2.rating-badge", in: vp.galleryGridCollectionView))

        // 4. Selected Gallery tile exposes inline quick-rate stars and dispatches rating cleanly!
        let tileStar3 = try XCTUnwrap(findView(withAccessibilityId: "trove.view.gallery.tile.g-1.star.3", in: vp.galleryGridCollectionView) as? UIButton)
        XCTAssertTrue(tileStar3.isEnabled)
        tileStar3.sendActions(for: .touchUpInside)
        try await eventually { appDriver.actionCenter.currentRating(for: "work-g1") == 60 }
    }

    func testW3BInspectorCoverPreviewClearRatingAndReadOnlyCeiling() async throws {
        let coverHash = String(repeating: "e", count: 64)
        let appDriver = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: makeSplitWorkspace()))
        let ctx = try XCTUnwrap(CGContext(
            data: nil, width: 4, height: 3, bitsPerComponent: 8, bytesPerRow: 16,
            space: CGColorSpaceCreateDeviceRGB(), bitmapInfo: CGImageAlphaInfo.premultipliedLast.rawValue
        ))
        let decodedCg = try XCTUnwrap(ctx.makeImage())
        let host = try await UiHostController.open(appDriver: appDriver)
        self.host = host
        host.thumbnailDecoder = { _ in (decodedCg, 48) }

        let inspectorVC = InspectorViewController(host: host, paneId: "pane-view-1")
        _ = try mountInWindow(inspectorVC, size: CGSize(width: 300, height: 640))
        let inspDriver = try XCTUnwrap(appDriver.inspectorDrivers.withLock { $0.first })
        appDriver.actionCenter.setWorkState(workId: "work-cover-1", rating100: 80, versionCounter: 1, enforceOcc: false)

        let member = InspectorMemberSummary(
            artifactId: "art-1",
            bindingId: "bind-1",
            fileId: "file-cover-1",
            title: "Alpine Clip.mp4",
            mediaKind: .video,
            expectedHash: coverHash,
            expectedSize: 4096
        )
        try inspDriver.setSnapshot(InspectorSnapshot(
            generation: 1,
            phase: .ready,
            target: InspectorTarget(
                rowId: "r-cover", itemId: "work-cover-1", workId: "work-cover-1",
                artifactId: "art-1", bindingId: "bind-1", fileId: "file-cover-1",
                expectedHash: coverHash, expectedSize: 4096
            ),
            detail: InspectorDetail(
                title: "Alpine Sunset",
                sourceProvider: "Local",
                mediaCount: 2,
                rating100: 80,
                members: [member],
                disambiguation: .singleWork(workId: "work-cover-1", workTitle: "Alpine Sunset", rating100: 80)
            ),
            canPreview: true,
            canRate: true,
            ratingDisabledReason: nil,
            resolvedWorkId: "work-cover-1",
            resolvedArtifactId: "art-1",
            resolvedBindingId: "bind-1"
        ))
        try await eventually { inspectorVC.isCoverPreviewVisible && inspectorVC.isRatingInteractive }
        inspectorVC.view.layoutIfNeeded()

        // 1. 4:3 cover preview card geometry + kind badge + decoded thumbnail update + exact SearchAndRateTests rating string!
        let coverPreview = try XCTUnwrap(findView(withAccessibilityId: "trove.inspector.cover-preview", in: inspectorVC.view))
        XCTAssertGreaterThan(coverPreview.bounds.width, 100)
        XCTAssertEqual(coverPreview.bounds.height / coverPreview.bounds.width, 0.75, accuracy: 0.05)
        let coverBadge = try XCTUnwrap(findView(withAccessibilityId: "trove.inspector.cover-badge", in: inspectorVC.view) as? UILabel)
        XCTAssertFalse(coverBadge.isHidden)
        XCTAssertEqual(coverBadge.text?.trimmingCharacters(in: .whitespaces), "Video · 2")
        XCTAssertEqual(inspectorVC.displayedRatingStatusText, "4 ★ (80/100)")

        try await eventually { inspectorVC.coverImageView.image != nil }
        let placeholder = try XCTUnwrap(findView(withAccessibilityId: "trove.inspector.cover-placeholder", in: inspectorVC.view))
        XCTAssertTrue(placeholder.isHidden, "Cover placeholder icon must hide once cover thumbnail decodes")

        // 2. Explicit Clear Rating button clears rating cleanly to nil ("Unrated")!
        let clearBtn = try XCTUnwrap(findView(withAccessibilityId: "trove.inspector.rating-clear", in: inspectorVC.view) as? UIButton)
        XCTAssertFalse(clearBtn.isHidden)
        XCTAssertTrue(clearBtn.isEnabled)
        clearBtn.sendActions(for: .touchUpInside)
        try await eventually { appDriver.actionCenter.currentRating(for: "work-cover-1") == nil }

        // 3. Read-only ceiling strictly disables all 5 star buttons and Clear Rating button!
        let roApp = ContractAppDriver(
            workspace: ContractWorkspaceDriver(initial: makeSplitWorkspace()),
            targetStatus: TargetStatusSnapshot(readOnlyCeiling: true)
        )
        let roHost = try await UiHostController.open(appDriver: roApp)
        let roInspector = InspectorViewController(host: roHost, paneId: "pane-view-1")
        _ = try mountInWindow(roInspector, size: CGSize(width: 300, height: 640))
        let roDriver = try XCTUnwrap(roApp.inspectorDrivers.withLock { $0.first })
        try roDriver.setSnapshot(InspectorSnapshot(
            generation: 1,
            phase: .ready,
            target: InspectorTarget(rowId: "r-ro", itemId: "work-ro", workId: "work-ro", artifactId: nil, bindingId: nil, fileId: nil, expectedHash: nil, expectedSize: nil),
            detail: InspectorDetail(
                title: "Read Only Work",
                rating100: 60,
                disambiguation: .singleWork(workId: "work-ro", workTitle: "Read Only Work", rating100: 60)
            ),
            canPreview: true,
            canRate: true,
            ratingDisabledReason: nil,
            resolvedWorkId: "work-ro"
        ))
        try await eventually { roInspector.currentSnapshot.phase == .ready }
        XCTAssertFalse(roInspector.isRatingInteractive)
        for star in 1...5 {
            let btn = try XCTUnwrap(findView(withAccessibilityId: "trove.inspector.star.\(star)", in: roInspector.view) as? UIButton)
            XCTAssertFalse(btn.isEnabled, "Read-only ceiling must disable star \(star)")
        }
        let roClearBtn = try XCTUnwrap(findView(withAccessibilityId: "trove.inspector.rating-clear", in: roInspector.view) as? UIButton)
        XCTAssertFalse(roClearBtn.isEnabled, "Read-only ceiling must disable Clear Rating")
        XCTAssertFalse(roInspector.dispatchRating(stars: 5))
        _ = await roHost.closeAll()
    }

    func testW3BMediaStageAdaptiveControlsTopBarStarsAndAutoHideHud() async throws {
        let appDriver = ContractAppDriver(workspace: ContractWorkspaceDriver(initial: makeSplitWorkspace()))
        appDriver.actionCenter.setWorkState(workId: "work-vid-1", rating100: nil, versionCounter: 1, enforceOcc: false)
        let host = try await UiHostController.open(appDriver: appDriver)
        self.host = host

        let stage = MediaStageViewController(host: host, tabId: "tab-main", paneId: "pane-media-1")
        _ = try mountInWindow(stage, size: CGSize(width: 820, height: 540))
        let mediaDriver = try XCTUnwrap(appDriver.mediaDrivers.withLock { $0["pane-media-1"] })
        mediaDriver.withOwner { $0.nativeHostAttached = true }

        func makeTarget(kind: MediaItemKind, workId: String, fileId: String, title: String) -> MediaOpenTarget {
            MediaOpenTarget(
                sessionId: "sess-m", queryGeneration: 1, rowId: fileId, title: title,
                workId: workId, artifactId: "art-\(fileId)", bindingId: "bind-\(fileId)",
                fileId: fileId, expectedHash: "hash-\(fileId)", expectedSize: 2048,
                aliasOccurrence: nil, mediaKind: kind
            )
        }

        // 1. Video target: playback transport, scrubber, audio, top-bar stars, and auto-hide gradient HUD!
        let videoTarget = makeTarget(kind: .video, workId: "work-vid-1", fileId: "f-vid", title: "Sunset Reel.mp4")
        _ = await host.dispatchMediaStage(paneId: "pane-media-1", .openTarget(target: videoTarget))
        _ = await host.dispatchMediaStage(paneId: "pane-media-1", .play)
        try await eventually {
            stage.currentControlsSpec?.mediaKind == .video
                && stage.currentSnapshot?.playbackIntent == .playing
        }

        let playPause = try XCTUnwrap(findView(withAccessibilityId: "trove.video-pause", in: stage.view))
        let seek = try XCTUnwrap(findView(withAccessibilityId: "trove.video-seek", in: stage.view))
        let mute = try XCTUnwrap(findView(withAccessibilityId: "trove.media.mute", in: stage.view))
        let volume = try XCTUnwrap(findView(withAccessibilityId: "trove.media.volume", in: stage.view))
        let stillZoom = try XCTUnwrap(findView(withAccessibilityId: "trove.media.still-zoom-controls", in: stage.view))
        let comicControls = try XCTUnwrap(findView(withAccessibilityId: "trove.media.comic-controls", in: stage.view))
        let topRating = try XCTUnwrap(findView(withAccessibilityId: "trove.media.top-rating", in: stage.view))
        let topScrim = try XCTUnwrap(findView(withAccessibilityId: "trove.media.top-scrim", in: stage.view))
        let bottomScrim = try XCTUnwrap(findView(withAccessibilityId: "trove.media.bottom-scrim", in: stage.view))

        XCTAssertFalse(playPause.isHidden)
        XCTAssertFalse(seek.isHidden)
        XCTAssertFalse(mute.isHidden)
        XCTAssertFalse(volume.isHidden)
        XCTAssertTrue(stillZoom.isHidden)
        XCTAssertTrue(comicControls.isHidden)
        XCTAssertFalse(topRating.isHidden)
        XCTAssertEqual(stage.currentControlsSpec?.hudAutoHideMs, 1_800)

        // Top-bar warm gold star rating (frozen target) + repeat-click clear!
        XCTAssertTrue(stage.triggerTopBarRating(stars: 4))
        try await eventually { appDriver.actionCenter.currentRating(for: "work-vid-1") == 80 }
        let star4 = try XCTUnwrap(findView(withAccessibilityId: "trove.media.star.4", in: stage.view) as? UIButton)
        try await eventually { star4.tintColor == InspectorViewController.warmGoldStarColor }
        XCTAssertTrue(stage.triggerTopBarRating(stars: 4))
        try await eventually { appDriver.actionCenter.currentRating(for: "work-vid-1") == nil }

        // Auto-hide gradient HUD: hides when playing, wakes on interaction, stays visible when paused!
        stage.evaluateHudAutoHideEligibilityNow()
        XCTAssertFalse(stage.isHudVisible)
        XCTAssertEqual(topScrim.alpha, 0, accuracy: 0.01)
        XCTAssertEqual(bottomScrim.alpha, 0, accuracy: 0.01)

        stage.registerHudInteraction()
        XCTAssertTrue(stage.isHudVisible)
        XCTAssertEqual(topScrim.alpha, 1, accuracy: 0.01)
        XCTAssertEqual(bottomScrim.alpha, 1, accuracy: 0.01)

        _ = await host.dispatchMediaStage(paneId: "pane-media-1", .pause)
        try await eventually { stage.currentSnapshot?.playbackIntent == .paused }
        stage.evaluateHudAutoHideEligibilityNow()
        XCTAssertTrue(stage.isHudVisible, "Paused video must NOT auto-hide HUD")

        // 2. Still Image target: HIDES transport/scrubber/audio, SHOWS still zoom controls (Fit/100%/In/Out/Reset)!
        let imageTarget = makeTarget(kind: .image, workId: "work-img-1", fileId: "f-img", title: "Poster.png")
        _ = await host.dispatchMediaStage(paneId: "pane-media-1", .openTarget(target: imageTarget))
        try await eventually { stage.currentControlsSpec?.mediaKind == .image }

        XCTAssertTrue(playPause.isHidden, "Still image must hide playback transport")
        XCTAssertTrue(seek.isHidden, "Still image must hide timeline scrubber")
        XCTAssertTrue(mute.isHidden, "Still image must hide audio mute control")
        XCTAssertTrue(volume.isHidden, "Still image must hide audio volume slider")
        XCTAssertFalse(stillZoom.isHidden, "Still image must show zoom controls")
        XCTAssertTrue(comicControls.isHidden)
        XCTAssertNotNil(findView(withAccessibilityId: "trove.media.zoom.fit", in: stage.view))
        XCTAssertNotNil(findView(withAccessibilityId: "trove.media.zoom.actual", in: stage.view))
        let zoomIn = try XCTUnwrap(findView(withAccessibilityId: "trove.media.zoom.in", in: stage.view) as? UIButton)
        XCTAssertNotNil(findView(withAccessibilityId: "trove.media.zoom.out", in: stage.view))
        XCTAssertNotNil(findView(withAccessibilityId: "trove.media.zoom.reset", in: stage.view))
        // This fixture has no image session. ImageSwitchContracts.testStillImagePhysicalZoomAndGestureContinuity
        // covers physical zoom with a live image.
        zoomIn.sendActions(for: .touchUpInside)
        XCTAssertEqual(stage.stillZoomFactor, 1.0, accuracy: 0.01)
        stage.performStillZoomAction(.resetZoom)
        XCTAssertEqual(stage.stillZoomFactor, 1.0, accuracy: 0.01)

        // 3. Comic target: HIDES playback transport/audio, SHOWS comic page navigation & LTR/RTL + spread controls!
        let comicTarget = makeTarget(kind: .comic, workId: "work-comic-1", fileId: "f-comic", title: "Chapter 01.cbz")
        _ = await host.dispatchMediaStage(paneId: "pane-media-1", .openTarget(target: comicTarget))
        try await eventually { stage.currentControlsSpec?.mediaKind == .comic }

        XCTAssertTrue(playPause.isHidden)
        XCTAssertTrue(seek.isHidden)
        XCTAssertFalse(comicControls.isHidden, "Comic must show page navigation controls")
        XCTAssertNotNil(findView(withAccessibilityId: "trove.media.comic.prev-page", in: stage.view))
        XCTAssertNotNil(findView(withAccessibilityId: "trove.media.comic.next-page", in: stage.view))
        XCTAssertNotNil(findView(withAccessibilityId: "trove.media.comic.page-indicator", in: stage.view))
        XCTAssertNotNil(findView(withAccessibilityId: "trove.media.comic.direction", in: stage.view))
        XCTAssertNotNil(findView(withAccessibilityId: "trove.media.comic.spread", in: stage.view))
        XCTAssertEqual(stage.comicReadingDirection, .leftToRight)
        stage.performComicAction(.toggleReadingDirection)
        XCTAssertEqual(stage.comicReadingDirection, .rightToLeft)
        XCTAssertFalse(stage.comicSpreadEnabled)
        stage.performComicAction(.toggleSpreadMode)
        XCTAssertTrue(stage.comicSpreadEnabled)
    }

    func testW3BKeyboardContractFocusSuppressionQuickFiltersSaveAsAndRowContextMenu() async throws {
        final class CustomKeyInputView: UIView, UIKeyInput {
            override var canBecomeFirstResponder: Bool { true }
            var hasText: Bool { false }
            func insertText(_ text: String) {}
            func deleteBackward() {}
        }

        let row1 = ViewRow(
            rowId: "r-kb-1",
            itemId: "work-kb-1",
            workId: "work-kb-1",
            title: "Keyboard Sample",
            mediaRef: MediaRef(
                fileId: "file-kb-1", expectedHash: "hash-kb-1", expectedSize: 512,
                mediaType: "image/png", mediaKind: .image, width: 640, height: 480, durationMs: nil
            ),
            availableActions: [
                AvailableAction(key: "item.open", scope: .row, enabled: true, disabledReason: nil, input: nil),
                AvailableAction(key: "work.rate", scope: .row, enabled: true, disabledReason: nil, input: nil),
            ],
            currentRating100: nil,
            workVersion: [ItemPeerVersion(peerId: "1", counter: 1)]
        )
        let viewSnap = ViewSnapshot(
            sessionId: "sess-view-1",
            viewId: "recent_imports",
            title: "Recent Imports",
            sourceKind: .works,
            generation: 1,
            revision: 1,
            phase: .ready,
            capabilities: ViewCapabilities(canSearch: true, canRate: true, canEditView: true, canRerandomize: false, supportedLayouts: [.list, .gallery]),
            layout: .list,
            rows: [row1],
            selection: "r-kb-1"
        )
        let viewDriver = ContractViewDriver(initial: viewSnap)
        let ledger = ContractSaveAsLedgerStore()
        var ws = makeSplitWorkspace()
        let unpinnedTab = WorkspaceTab(
            tabId: "tab-temp",
            title: "Temporary",
            pinState: .unpinned,
            kind: .independent(viewId: "recent_imports"),
            root: .leaf(Pane(
                paneId: "pane-temp",
                kind: .view(ViewPaneState(sessionId: "sess-temp", context: ViewPaneContext(viewId: "recent_imports", layout: .list)))
            ))
        )
        var tabs = ws.tabs
        tabs["tab-temp"] = unpinnedTab
        ws = WorkspaceSnapshot(
            workspaceId: ws.workspaceId,
            activeTabId: ws.activeTabId,
            activeFixedEntry: nil,
            focusedPaneId: "pane-view-1",
            activeAudioPaneId: nil,
            iconOnlyTabs: ws.iconOnlyTabs,
            normalTabs: ws.normalTabs,
            unpinnedTabs: ["tab-temp"],
            fixedBottom: ws.fixedBottom,
            tabs: tabs,
            closed: false
        )
        let appDriver = ContractAppDriver(
            workspace: ContractWorkspaceDriver(initial: ws),
            views: ["sess-view-1": viewDriver],
            saveAsLedger: ledger
        )
        appDriver.actionCenter.setWorkState(workId: "work-kb-1", rating100: nil, versionCounter: 1, enforceOcc: false)

        let host = try await UiHostController.open(appDriver: appDriver)
        self.host = host

        let root = WorkspaceRootViewController(host: host, layoutChrome: .zeroDividerNet)
        let window = try mountInWindow(root, size: CGSize(width: 1120, height: 700))
        try await eventually {
            root.paneTreeController.viewPaneController(for: "pane-view-1")?.currentSnapshot?.rows.count == 1
        }
        let vp = try XCTUnwrap(root.paneTreeController.viewPaneController(for: "pane-view-1"))
        let inspDriver = try XCTUnwrap(appDriver.inspectorDriversByPane.withLock { $0["pane-view-1"] })
        try inspDriver.setSnapshot(InspectorSnapshot(
            generation: 1, phase: .ready,
            target: InspectorTarget(
                rowId: "r-kb-1", itemId: "work-kb-1", workId: "work-kb-1",
                artifactId: nil, bindingId: nil, fileId: "file-kb-1",
                expectedHash: "hash-kb-1", expectedSize: 512
            ),
            detail: InspectorDetail(
                title: "Keyboard Sample",
                rating100: nil,
                disambiguation: .singleWork(workId: "work-kb-1", workTitle: "Keyboard Sample", rating100: nil)
            ),
            canPreview: true, canRate: true, ratingDisabledReason: nil, resolvedWorkId: "work-kb-1"
        ))
        try await eventually {
            vp.inspectorController.isRatingInteractive
                && host.keyboardRatingInspector(paneId: "pane-view-1")?.resolvedWorkId == "work-kb-1"
        }

        // 1. Full keyCommands table contains Space, Enter (\r), ⌘I, ⌘W, ⌘Z, 1-5, 0, ⌘K!
        let cmds = root.keyCommands ?? []
        func hasCmd(_ input: String, _ mods: UIKeyModifierFlags) -> Bool {
            cmds.contains { $0.input == input && $0.modifierFlags == mods }
        }
        XCTAssertTrue(hasCmd(" ", []))
        XCTAssertTrue(hasCmd("\r", []))
        XCTAssertTrue(hasCmd("i", .command))
        XCTAssertTrue(hasCmd("w", .command))
        XCTAssertTrue(hasCmd("z", .command))
        XCTAssertTrue(hasCmd("k", .command))
        for digit in ["0", "1", "2", "3", "4", "5"] {
            XCTAssertTrue(hasCmd(digit, []), "Expected bare shortcut for \(digit)")
        }

        // 2. Functional shortcut behaviors: ⌘I toggles inspector, 1-5/0 rate, ⌘Z undo, Enter/Space open media, ⌘K palette!
        let initialInspectorVisible = vp.isInspectorVisible
        root.handleKeyToggleInspector()
        XCTAssertEqual(vp.isInspectorVisible, !initialInspectorVisible)
        root.handleKeyToggleInspector()
        XCTAssertEqual(vp.isInspectorVisible, initialInspectorVisible)

        root.handleKeyRate4()
        try await eventually {
            appDriver.actionCenter.currentRating(for: "work-kb-1") == 80
                && vp.inspectorController.isUndoButtonEnabled
        }
        root.handleKeyUndo()
        try await eventually { appDriver.actionCenter.currentRating(for: "work-kb-1") == nil }

        root.handleKeyEnter()
        try await eventually { viewDriver.openedRowIds == ["r-kb-1"] }
        _ = await host.dispatchWorkspace(.focusPane(tabId: "tab-main", paneId: "pane-view-1"))
        try await eventually { host.workspaceSnapshot?.focusedPaneId == "pane-view-1" }
        root.handleKeySpace()
        try await eventually { viewDriver.openedRowIds == ["r-kb-1", "r-kb-1"] }
        _ = await host.dispatchWorkspace(.focusPane(tabId: "tab-main", paneId: "pane-view-1"))
        try await eventually { host.workspaceSnapshot?.focusedPaneId == "pane-view-1" }

        root.handleKeyCommandPalette()
        XCTAssertNotNil(root.activeCommandPaletteController)
        root.handleKeyEscape()
        XCTAssertNil(root.activeCommandPaletteController)

        // ⌘W closes unpinned tab cleanly via coordinator!
        _ = await host.dispatchWorkspace(.selectTab(tabId: "tab-temp"))
        try await eventually { host.workspaceSnapshot?.activeTabId == "tab-temp" }
        root.handleKeyCloseTab()
        try await eventually { host.workspaceSnapshot?.tabs["tab-temp"] == nil }
        _ = await host.dispatchWorkspace(.selectTab(tabId: "tab-main"))
        try await eventually { host.workspaceSnapshot?.activeTabId == "tab-main" }

        // 3. Strict text-input focus suppression across UITextField, UITextView, UISearchTextField, and custom UIKeyInput!
        let textField = UITextField(frame: CGRect(x: 0, y: 0, width: 120, height: 28))
        let textView = UITextView(frame: CGRect(x: 0, y: 30, width: 120, height: 40))
        let searchTextField = UISearchTextField(frame: CGRect(x: 0, y: 80, width: 140, height: 28))
        let customKeyInput = CustomKeyInputView(frame: CGRect(x: 0, y: 120, width: 80, height: 28))
        let inputs: [UIView] = [textField, textView, searchTextField, customKeyInput]
        for input in inputs {
            root.view.addSubview(input)
            window.layoutIfNeeded()
            XCTAssertTrue(input.becomeFirstResponder(), "Expected \(type(of: input)) to become first responder")
            XCTAssertTrue(root.isTextInputFirstResponder(), "\(type(of: input)) must be recognized as text input")

            let focusedCmds = root.keyCommands ?? []
            for forbidden in [" ", "\r", "0", "1", "2", "3", "4", "5", UIKeyCommand.inputUpArrow, UIKeyCommand.inputDownArrow] {
                XCTAssertFalse(
                    focusedCmds.contains { $0.input == forbidden && $0.modifierFlags.isEmpty },
                    "Bare shortcut \(forbidden.debugDescription) MUST be suppressed while \(type(of: input)) is focused"
                )
            }
            let beforeActions = root.executedKeyActions.count
            root.handleKeySpace()
            root.handleKeyEnter()
            root.handleKeyRate1()
            root.handleKeyRate5()
            root.handleKeyRate0()
            root.handleKeyUp()
            root.handleKeyDown()
            root.handleKeyDelete()
            XCTAssertEqual(root.executedKeyActions.count, beforeActions, "No bare key handler may fire while \(type(of: input)) has focus")

            input.resignFirstResponder()
            input.removeFromSuperview()
        }

        // 4. Row context menu includes Open, Open in Split Pane, Show in Inspector, and Rate Work submenu!
        let menu = try XCTUnwrap(vp.rowContextMenu(in: vp.compactListCollectionView, at: IndexPath(item: 0, section: 0)))
        let menuTitles = menu.children.map(\.title)
        XCTAssertTrue(menuTitles.contains("Open Media") || menuTitles.contains("Open"))
        XCTAssertTrue(menuTitles.contains("Open in Split Pane"))
        XCTAssertTrue(menuTitles.contains("Show in Inspector"))
        let rateSubmenu = try XCTUnwrap(menu.children.compactMap { $0 as? UIMenu }.first { $0.title == "Rate Work" })
        XCTAssertTrue(rateSubmenu.children.map(\.title).contains("5 ★"))
        XCTAssertTrue(rateSubmenu.children.map(\.title).contains("Clear Rating"))

        // 5. Quick Filter chips + Save-As filtered ViewSpec handoff!
        XCTAssertTrue(vp.isQuickFilterBarVisible)
        XCTAssertGreaterThanOrEqual(vp.availableQuickFilterChips.count, 5)
        XCTAssertTrue(vp.quickFilterSaveButton.isHidden)

        let rawFilteredSpec = await vp.toggleQuickFilter(chipId: "rated_4_plus")
        let filteredSpec = try XCTUnwrap(rawFilteredSpec)
        let rawFilteredSpec2 = await vp.toggleQuickFilter(chipId: "videos_only")
        let filteredSpec2 = try XCTUnwrap(rawFilteredSpec2)
        XCTAssertFalse(vp.quickFilterSaveButton.isHidden)
        XCTAssertTrue(vp.quickFilterSaveButton.isEnabled)
        XCTAssertTrue(viewDriver.receivedIntents.contains("change_query"))
        XCTAssertEqual(filteredSpec.query.predicate?.flattenedClauses.count, 1)
        XCTAssertEqual(filteredSpec2.query.predicate?.flattenedClauses.count, 2)

        let rawSavedRecord = await vp.triggerSaveFilteredViewAs(newName: "Top Videos")
        let savedRecord = try XCTUnwrap(rawSavedRecord)
        XCTAssertEqual(savedRecord.spec.name, "Top Videos")
        XCTAssertNil(savedRecord.spec.mount, "Save-As from Quick Filters must strip directory mounts")
        XCTAssertEqual(ledger.createdViews.count, 1)

        _ = await vp.clearQuickFilters()
        XCTAssertTrue(vp.activeQuickFilterIds.isEmpty)
        XCTAssertTrue(vp.quickFilterSaveButton.isHidden)
    }
}
