import Foundation
import TroveFfiApple

/// Thin Sendable protocol abstractions over `TroveFfiApple`'s single-root coordinator,
/// portable management, and view-editor UniFFI handles.
/// Production code always passes real `TroveUiApp` / `TroveUiCoordinatorHandle` /
/// `TroveUiPortableManagement` / `TroveUiViewEditor` handles; tests may also inject
/// deterministic in-memory Rust-contract drivers when no provisioned DB is present.

extension HostTask {
    var native: UiTaskRef {
        UiTaskRef(instanceId: instanceId, sessionId: sessionId, generation: generation, taskId: taskId)
    }
}

extension UiTaskRef {
    var hostTask: HostTask {
        HostTask(instanceId: instanceId, sessionId: sessionId, generation: generation, taskId: taskId)
    }
}

extension PendingWorkTaskRef {
    var native: UiTaskRef {
        UiTaskRef(instanceId: instanceId, sessionId: sessionId, generation: generation, taskId: taskId)
    }
}

/// Generation-checked `AdjacentImageSource` forwarding BOTH `expectedInstanceId` AND
/// `expectedMediaGeneration` to Rust `TroveUiCoordinatorHandle.mediaStageTakeAdjacentImage` (P1-07).
struct GenerationScopedAdjacentImageSource: AdjacentImageSource {
    let coordinator: TroveUiCoordinatorHandle
    let paneId: String
    let expectedInstanceId: String?
    let expectedMediaGeneration: UInt64?

    func takeAdjacentImage(image: TroveImageSession) async throws -> AdjacentImageInput {
        try await coordinator.mediaStageTakeAdjacentImage(
            paneId: paneId,
            expectedInstanceId: expectedInstanceId,
            expectedMediaGeneration: expectedMediaGeneration,
            image: image
        )
    }

    func discardAdjacentImage() throws {
        try coordinator.mediaStageDiscardAdjacentImage(paneId: paneId)
    }

    func adjacentImageReady() throws -> Bool {
        try coordinator.mediaStageAdjacentImageReady(paneId: paneId)
    }
}

// MARK: - Atomic Observation Cut Drivers

protocol UiObservedStreamDriver: AnyObject, Sendable {
    func initialEnvelope() -> UiSnapshotEnvelope
    func instanceId() -> String
    func eventCursor() -> UInt64
    func updates() throws -> UniFfiStream<UiSnapshotEnvelope>
    func facts() throws -> UniFfiStream<UiFactEvent>
}

protocol UiObservedRowStreamDriver: AnyObject, Sendable {
    func initialFrame() -> UiRowFrame
    func instanceId() -> String
    func eventCursor() -> UInt64
    func updates() throws -> UniFfiStream<UiRowFrame>
}

extension TroveUiObservedStream: UiObservedStreamDriver {}
extension TroveUiObservedRowStream: UiObservedRowStreamDriver {}
extension TroveUiPortableObservedStream: UiObservedStreamDriver {}

// MARK: - Single-Root Coordinator Driver (`TroveUiCoordinatorHandle`)

/// Unified Rust coordinator handle owning Workspace, Connection, ActionCenter, Thumbnails,
/// and all dynamic child View / Inspector / MediaStage panes behind a single root lifecycle.
protocol UiCoordinatorDriver: AnyObject, Sendable {
    // Instance IDs & authoritative snapshot envelopes
    func coordinatorInstanceId() -> String
    func workspaceInstanceId() -> String
    func connectionInstanceId() -> String
    func actionCenterInstanceId() -> String
    func thumbnailsInstanceId() -> String
    func viewPaneInstanceId(paneId: String) throws -> String
    func mediaStageInstanceId(paneId: String) throws -> String
    func inspectorPaneInstanceId(paneId: String) throws -> String

    func snapshotEnvelope() throws -> UiSnapshotEnvelope
    func workspaceSnapshotEnvelope() throws -> UiSnapshotEnvelope
    func connectionSnapshotEnvelope() throws -> UiSnapshotEnvelope
    func actionCenterSnapshotEnvelope() throws -> UiSnapshotEnvelope
    func thumbnailsSnapshotEnvelope() throws -> UiSnapshotEnvelope
    func viewSnapshotEnvelope(paneId: String) throws -> UiSnapshotEnvelope
    func mediaStageSnapshotEnvelope(paneId: String) throws -> UiSnapshotEnvelope
    func inspectorSnapshotEnvelope(paneId: String) throws -> UiSnapshotEnvelope

    // Atomic observation cuts & gap recovery
    func observeCoordinatorStream() throws -> any UiObservedStreamDriver
    func observeWorkspaceStream() throws -> any UiObservedStreamDriver
    func observeConnectionStream() throws -> any UiObservedStreamDriver
    func observeActionCenterStream() throws -> any UiObservedStreamDriver
    func observeThumbnailsStream() throws -> any UiObservedStreamDriver
    func observeViewPaneStream(paneId: String) throws -> any UiObservedStreamDriver
    func observeViewRowsStream(paneId: String) throws -> any UiObservedRowStreamDriver
    func observeMediaStageStream(paneId: String) throws -> any UiObservedStreamDriver
    func observeInspectorStream(paneId: String) throws -> any UiObservedStreamDriver

    func recoverWorkspaceStreamFromGap(expectedInstanceId: String) throws -> any UiObservedStreamDriver
    func recoverConnectionStreamFromGap(expectedInstanceId: String) throws -> any UiObservedStreamDriver
    func recoverActionCenterStreamFromGap(expectedInstanceId: String) throws -> any UiObservedStreamDriver
    func recoverThumbnailsStreamFromGap(expectedInstanceId: String) throws -> any UiObservedStreamDriver
    func recoverViewPaneStreamFromGap(paneId: String, expectedInstanceId: String) throws -> any UiObservedStreamDriver
    func recoverViewRowsStreamFromGap(paneId: String, expectedInstanceId: String) throws -> any UiObservedRowStreamDriver
    func recoverMediaStageStreamFromGap(paneId: String, expectedInstanceId: String) throws -> any UiObservedStreamDriver
    func recoverInspectorStreamFromGap(paneId: String, expectedInstanceId: String) throws -> any UiObservedStreamDriver

    // Pure `UiDispatchDecision` dispatchers (NEVER return renderable snapshot payloads)
    func dispatchWorkspaceJson(intentJson: String) async throws -> String
    func dispatchConnectionJson(intentJson: String) async throws -> String
    func dispatchActionJson(intentJson: String) async throws -> String
    func dispatchThumbnailsJson(intentJson: String) async throws -> String
    func dispatchViewJson(paneId: String, intentJson: String) async throws -> String
    func dispatchViewRowActionInPane(
        paneId: String,
        target: UiRowActionTarget,
        actionKey: String,
        commandId: String,
        payloadJson: String?
    ) async throws -> String
    func dispatchMediaStageJson(paneId: String, intentJson: String) async throws -> String
    func dispatchInspectorJson(paneId: String, intentJson: String) async throws -> String

    // Topology, layout, view, media, connection & rating helpers
    func reconcilePanesJson() async throws -> String
    func computeLayoutJson(width: Double, height: Double, chromeJson: String?) throws -> String
    func openBatchViewInPane(
        paneId: String,
        runCommandId: String,
        workIds: [String],
        batchMemberIds: [String],
        pendingSyncFileIds: [String]
    ) async throws -> String
    func openBatchViewJsonInPane(paneId: String, batchContextJson: String) async throws -> String
    func viewSetViewportAnchor(
        paneId: String,
        firstVisibleRowId: String?,
        visibleRowIds: [String],
        pixelOffset: Double?
    ) async throws -> String
    func viewViewportAnchorJson(paneId: String) throws -> String?
    func openMediaFromViewJson(tabId: String, viewPaneId: String, targetJson: String) async throws -> String?
    func mediaStageArmRestorePosition(paneId: String, positionMs: UInt64) async throws -> String
    func mediaStageRestorePositionSettled(paneId: String, mediaGeneration: UInt64, positionMs: UInt64) async throws -> String
    func mediaStageOpenSequenceJson(
        paneId: String,
        sessionId: String,
        queryGeneration: UInt64,
        sourceJson: String,
        anchorRowId: String?,
        anchorMemberIndex: UInt32?,
        anchorFileId: String?,
        pageLimit: UInt32?
    ) async throws -> String
    func activeMediaForPane(paneId: String) -> TroveLibraryMedia?
    func activeMediaForInstance(
        paneId: String,
        expectedInstanceId: String,
        expectedMediaGeneration: UInt64
    ) throws -> TroveLibraryMedia?
    func adjacentImageSource(
        paneId: String,
        expectedInstanceId: String?,
        expectedMediaGeneration: UInt64?
    ) -> (any AdjacentImageSource)?
    func mediaStageDiscardAdjacentImage(paneId: String) throws
    func mediaStageDiscardAllAdjacentImages()
    func connectionPollRemoteWatermarks() async throws -> [String]
    func connectionPollRemoteLibraryWatermarks(
        remoteNodeId: String,
        remoteLibrary: TroveLibrary
    ) async throws -> [String]
    func reportPaneThumbnailRange(
        paneId: String,
        visibleStart: UInt32,
        visibleEnd: UInt32,
        prefetchPad: UInt32,
        derivationKindJson: String,
        pixelTierJson: String
    ) async throws
    func resolveWorkRatingContextJson(workId: String) throws -> String?
    func revokeScopedSource(sourceLabel: String) throws -> UInt32

    // Real 4-tuple host work (WorkspaceWork, MediaStageWork, ThumbnailWork)
    func workspacePendingWorkJson() throws -> String
    func completeWorkspaceWorkJson(task: UiTaskRef, replyJson: String) async throws -> String
    func completeWorkspaceWorkTwoPhaseJson(task: UiTaskRef, replyJson: String) async throws -> String
    func acknowledgeWorkspaceWork(task: UiTaskRef) throws -> Bool
    func workspaceWorkDisposition(task: UiTaskRef) throws -> UiWorkDisposition
    func reconcileWorkspaceWork() async throws -> UiWorkState

    func mediaStagePendingWorkJson(paneId: String) throws -> String
    func completeMediaStageWorkJson(paneId: String, task: UiTaskRef, replyJson: String) async throws -> String
    func completeMediaStageWorkTwoPhaseJson(paneId: String, task: UiTaskRef, replyJson: String) async throws -> String
    func acknowledgeMediaStageWork(paneId: String, task: UiTaskRef) throws -> Bool
    func mediaStageWorkDisposition(paneId: String, task: UiTaskRef) throws -> UiWorkDisposition
    func reconcileMediaStageWork(paneId: String) async throws -> UiWorkState

    func thumbnailsPendingWorkJson() throws -> String
    func thumbnailsPendingMetaJson() throws -> String
    func thumbnailsPendingUpdatesJson() -> UniFfiStream<String>
    func completeThumbnailWorkJson(task: UiTaskRef, replyJson: String) async throws -> String
    func acknowledgeThumbnailWork(task: UiTaskRef) throws -> Bool
    func acknowledgeThumbnailBatch(tasks: [UiTaskRef]) throws -> UInt32
    func thumbnailsWorkDisposition(task: UiTaskRef) throws -> UiWorkDisposition
    func reconcileThumbnailsWork() async throws -> UiWorkState

    // Rust presentation helpers (column fitting, frozen rating targets, humanization, quick filters, stage controls, command palette)
    func presentationFitListColumnsJson(requestJson: String) throws -> String
    func presentationFreezeRatingTargetJson(requestJson: String) throws -> String
    func presentationFormatRating100Label(rating100: Int64?) -> String
    func presentationHumanizeActionLabelJson(actionKey: String) throws -> String
    func presentationHumanizeFieldLabelJson(fieldKey: String) throws -> String
    func presentationHumanizeRatingDisabledReason(reasonCode: String) -> String
    func presentationHumanizeStatusLabel(statusKey: String) -> String
    func presentationSanitizeDisplayText(raw: String) -> String
    func presentationFormatUndoSummaryJson(actionKey: String, workTitle: String?, newRating100: Int64?) throws -> String
    func presentationFormatConflictSummaryJson(entityTitle: String?, reason: String) throws -> String
    func presentationQuickFilterChipsJson(sourceKindJson: String?) throws -> String
    func presentationApplyQuickFiltersJson(
        baseSpecJson: String,
        activeChipIds: [String],
        saveAsTitle: String?,
        nowMs: Int64?
    ) throws -> String
    func presentationMediaStageControlsJson(
        mediaKindJson: String,
        isFullscreen: Bool,
        canRate: Bool
    ) throws -> String
    func presentationBuildCommandPaletteJson(contextJson: String, query: String) throws -> String

    #if TROVE_UI_SMOKE
    func startUiSmokeRecording() async throws
    func finishUiSmokeRecording() async throws -> Data
    #endif

    func close() async throws -> UiCloseReport
}

extension UiCoordinatorDriver {
    func adjacentImageSource(
        paneId: String,
        expectedInstanceId: String?,
        expectedMediaGeneration: UInt64?
    ) -> (any AdjacentImageSource)? {
        nil
    }

    func mediaStageDiscardAdjacentImage(paneId: String) throws {}
    func mediaStageDiscardAllAdjacentImages() {}

    func activeMediaForInstance(
        paneId: String,
        expectedInstanceId: String,
        expectedMediaGeneration: UInt64
    ) throws -> TroveLibraryMedia? {
        activeMediaForPane(paneId: paneId)
    }

    func connectionPollRemoteWatermarks() async throws -> [String] { [] }
    func connectionPollRemoteLibraryWatermarks(remoteNodeId: String, remoteLibrary: TroveLibrary) async throws -> [String] { [] }
    func resolveWorkRatingContextJson(workId: String) throws -> String? { nil }
    func revokeScopedSource(sourceLabel: String) throws -> UInt32 { 0 }
    func viewViewportAnchorJson(paneId: String) throws -> String? { nil }

    func mediaStageArmRestorePosition(paneId: String, positionMs: UInt64) async throws -> String {
        try await dispatchMediaStageJson(
            paneId: paneId,
            intentJson: try UiJson.encode(MediaStageIntent.armRestorePosition(positionMs: positionMs))
        )
    }

    func mediaStageRestorePositionSettled(
        paneId: String,
        mediaGeneration: UInt64,
        positionMs: UInt64
    ) async throws -> String {
        try await dispatchMediaStageJson(
            paneId: paneId,
            intentJson: try UiJson.encode(
                MediaStageIntent.restorePositionSettled(mediaGeneration: mediaGeneration, positionMs: positionMs)
            )
        )
    }

    func mediaStageOpenSequenceJson(
        paneId: String,
        sessionId: String,
        queryGeneration: UInt64,
        sourceJson: String,
        anchorRowId: String?,
        anchorMemberIndex: UInt32?,
        anchorFileId: String?,
        pageLimit: UInt32?
    ) async throws -> String {
        throw UiError(code: .unsupported, message: "mediaStageOpenSequenceJson requires a live coordinator")
    }

    func presentationFormatRating100Label(rating100: Int64?) -> String {
        guard let rating100 else { return "Unrated" }
        if (20...100).contains(rating100), rating100 % 20 == 0 {
            return "\(rating100 / 20)★"
        }
        return "\(rating100)/100"
    }

    func presentationHumanizeActionLabelJson(actionKey: String) throws -> String {
        #"{"label":"\#(actionKey)","short_label":"\#(actionKey)","icon_token":"circle","destructive":false}"#
    }

    func presentationHumanizeFieldLabelJson(fieldKey: String) throws -> String {
        #"{"label":"\#(fieldKey)","hidden_when_redundant":false,"format_hint":"text"}"#
    }

    func presentationHumanizeRatingDisabledReason(reasonCode: String) -> String {
        reasonCode
    }

    func presentationHumanizeStatusLabel(statusKey: String) -> String {
        statusKey
    }

    func presentationSanitizeDisplayText(raw: String) -> String {
        raw.trimmingCharacters(in: .whitespacesAndNewlines)
    }

    func presentationFormatUndoSummaryJson(actionKey: String, workTitle: String?, newRating100: Int64?) throws -> String {
        let trimmed = workTitle?.trimmingCharacters(in: .whitespacesAndNewlines) ?? ""
        let target = trimmed.isEmpty || (trimmed.count == 36 && UUID(uuidString: trimmed) != nil) ? "this item" : trimmed
        let displayTarget = target == "this item" ? target : "\"\(target)\""
        let isClear = actionKey == "work.clearRating" || actionKey == "work.clear_rating" || newRating100 == nil
        let badge = presentationFormatRating100Label(rating100: isClear ? nil : newRating100)
        let message = isClear ? "Cleared rating for \(displayTarget)" : "Rated \(displayTarget) \(badge)"
        return try UiJson.encode(UndoToastPresentation(
            message: message,
            targetLabel: target,
            undoButtonLabel: "Undo",
            ratingBadge: badge,
            autoDismissMs: 5_000
        ))
    }

    func presentationFormatConflictSummaryJson(entityTitle: String?, reason: String) throws -> String {
        let trimmed = entityTitle?.trimmingCharacters(in: .whitespacesAndNewlines) ?? ""
        let target = trimmed.isEmpty || (trimmed.count == 36 && UUID(uuidString: trimmed) != nil) ? "this item" : trimmed
        let displayTarget = target == "this item" ? target : "\"\(target)\""
        let cleanReason = presentationSanitizeDisplayText(raw: reason)
        let msg = cleanReason.isEmpty
            ? "Could not save changes to \(displayTarget). Changed elsewhere — reload to see the latest version."
            : "Could not save changes to \(displayTarget). \(cleanReason)"
        return try UiJson.encode(ConflictBannerPresentation(
            title: "Update conflict on \(displayTarget)",
            message: msg,
            targetLabel: target,
            reloadActionLabel: "Reload",
            technicalDetail: cleanReason.isEmpty ? nil : cleanReason
        ))
    }

    func presentationQuickFilterChipsJson(sourceKindJson: String?) throws -> String {
        let chips: [QuickFilterChip] = [
            QuickFilterChip(id: "unrated", label: "Unrated", predicateKind: .unrated),
            QuickFilterChip(id: "rated_4_plus", label: "4★ & Up", predicateKind: .rated4Plus),
            QuickFilterChip(id: "rated_5", label: "5★ Only", predicateKind: .rated5),
            QuickFilterChip(id: "videos_only", label: "Videos", predicateKind: .videosOnly),
            QuickFilterChip(id: "images_only", label: "Images", predicateKind: .imagesOnly),
            QuickFilterChip(id: "comics_only", label: "Comics", predicateKind: .comicsOnly),
            QuickFilterChip(id: "recent_7_days", label: "Last 7 Days", predicateKind: .recent7Days),
        ]
        return try UiJson.encode(chips)
    }

    func presentationApplyQuickFiltersJson(
        baseSpecJson: String,
        activeChipIds: [String],
        saveAsTitle: String?,
        nowMs: Int64?
    ) throws -> String {
        let base = try UiJson.decode(ViewSpec.self, from: baseSpecJson)
        var clauses = base.query.predicate?.flattenedClauses ?? []
        let ratingField = base.source.kind == .directory ? "dir.rating100" : "work.rating100"
        for chipId in activeChipIds {
            switch chipId {
            case "unrated":
                clauses.append(.field(FieldPredicate(field: ratingField, op: .missing, value: nil)))
            case "rated_4_plus":
                clauses.append(.field(FieldPredicate(field: ratingField, op: .gte, value: .int(80))))
            case "rated_5":
                clauses.append(.field(FieldPredicate(field: ratingField, op: .gte, value: .int(100))))
            case "videos_only":
                clauses.append(.field(FieldPredicate(field: "work.hasVideo", op: .eq, value: .bool(true))))
            case "images_only":
                clauses.append(.field(FieldPredicate(field: "work.hasImage", op: .eq, value: .bool(true))))
                clauses.append(.field(FieldPredicate(field: "work.hasVideo", op: .eq, value: .bool(false))))
            case "comics_only":
                clauses.append(.field(FieldPredicate(field: "work.tags", op: .contains, value: .string("comic"))))
            case "recent_7_days":
                let cutoff = (nowMs ?? Int64(Date().timeIntervalSince1970 * 1000)) - 604_800_000
                clauses.append(.timeRange(TimeRangePredicate(
                    field: "work.latestImport",
                    timezone: base.query.groupTz ?? "UTC",
                    start: .instantMs(value: cutoff),
                    end: nil
                )))
            default:
                break
            }
        }
        let trimmedTitle = saveAsTitle?.trimmingCharacters(in: .whitespacesAndNewlines)
        let resolvedName = (trimmedTitle?.isEmpty == false) ? trimmedTitle! : base.name
        let updated = ViewSpec(
            version: base.version,
            name: resolvedName,
            source: base.source,
            query: AppViewQuery(
                predicate: AppPredicate.combining(clauses),
                groups: base.query.groups,
                orders: base.query.orders,
                groupTz: base.query.groupTz
            ),
            presentation: base.presentation,
            actions: base.actions,
            mount: saveAsTitle != nil ? nil : base.mount
        )
        return try UiJson.encode(updated)
    }

    func presentationMediaStageControlsJson(
        mediaKindJson: String,
        isFullscreen: Bool,
        canRate: Bool
    ) throws -> String {
        let kind = try UiJson.decode(MediaItemKind.self, from: mediaKindJson)
        let defaultZoom: [StillZoomAction] = [.fitToWindow, .actualSize100, .zoomIn, .zoomOut, .resetZoom]
        let defaultComic: [ComicControlAction] = [.previousPage, .nextPage, .toggleSpreadMode, .toggleReadingDirection]
        let spec: MediaStageControlsSpec
        switch kind {
        case .video, .audio:
            spec = MediaStageControlsSpec(
                mediaKind: kind,
                isFullscreen: isFullscreen,
                showPlaybackTransport: true,
                showTimelineScrubber: true,
                showAudioControls: true,
                showStillZoomControls: false,
                showComicPageControls: false,
                showTopRatingStars: canRate,
                hudAutoHideMs: 1_800
            )
        case .image:
            spec = MediaStageControlsSpec(
                mediaKind: kind,
                isFullscreen: isFullscreen,
                showPlaybackTransport: false,
                showTimelineScrubber: false,
                showAudioControls: false,
                showStillZoomControls: true,
                showComicPageControls: false,
                showTopRatingStars: canRate,
                hudAutoHideMs: 1_800,
                stillZoomActions: defaultZoom
            )
        case .comic:
            spec = MediaStageControlsSpec(
                mediaKind: kind,
                isFullscreen: isFullscreen,
                showPlaybackTransport: false,
                showTimelineScrubber: false,
                showAudioControls: false,
                showStillZoomControls: true,
                showComicPageControls: true,
                showTopRatingStars: canRate,
                hudAutoHideMs: isFullscreen ? 1_800 : nil,
                stillZoomActions: defaultZoom,
                comicActions: defaultComic
            )
        case .other:
            spec = MediaStageControlsSpec(
                mediaKind: kind,
                isFullscreen: isFullscreen,
                showPlaybackTransport: false,
                showTimelineScrubber: false,
                showAudioControls: false,
                showStillZoomControls: false,
                showComicPageControls: false,
                showTopRatingStars: canRate,
                hudAutoHideMs: isFullscreen ? 1_800 : nil
            )
        }
        return try UiJson.encode(spec)
    }

    func presentationBuildCommandPaletteJson(contextJson: String, query: String) throws -> String {
        let ctx = try UiJson.decode(CommandPaletteContext.self, from: contextJson)
        var entries: [CommandPaletteEntry] = []
        let hasRead = ctx.capabilities.localLibrary || ctx.capabilities.remoteMedia
        let hasWrite = ctx.capabilities.localLibrary && !ctx.readOnlyCeiling
        let hasMgmt = ctx.capabilities.localManagement || ctx.capabilities.remoteManagement
        let writeReason = ctx.readOnlyCeiling ? "Read-only mode active" : "Library writes are unavailable"

        for v in ctx.views {
            entries.append(CommandPaletteEntry(
                id: "view:\(v.viewId)",
                title: "Open View: \(v.title)",
                subtitle: v.subtitle ?? "Library view",
                category: .views,
                shortcutHint: nil,
                actionKind: .openView(viewId: v.viewId),
                enabled: hasRead,
                disabledReason: hasRead ? nil : "Library is not connected"
            ))
        }
        for t in ctx.tabs {
            entries.append(CommandPaletteEntry(
                id: "tab:\(t.tabId)",
                title: "Switch to Tab: \(t.title)",
                subtitle: t.isActive ? "Current active tab" : (t.isPinned ? "Pinned workspace tab" : "Switch workspace tab"),
                category: .tabs,
                shortcutHint: nil,
                actionKind: .switchTab(tabId: t.tabId),
                enabled: true,
                disabledReason: nil
            ))
        }
        let activeChips = Set(ctx.activeQuickFilterIds)
        for chip in [
            ("unrated", "Unrated"), ("rated_4_plus", "4★ & Up"), ("rated_5", "5★ Only"),
            ("videos_only", "Videos"), ("images_only", "Images"), ("comics_only", "Comics"),
            ("recent_7_days", "Last 7 Days"),
        ] {
            entries.append(CommandPaletteEntry(
                id: "filter:\(chip.0)",
                title: "Filter: \(chip.1)",
                subtitle: activeChips.contains(chip.0) ? "Active quick filter — select to remove" : "Apply temporary quick filter",
                category: .quickFilters,
                shortcutHint: nil,
                actionKind: .toggleQuickFilter(chipId: chip.0),
                enabled: hasRead,
                disabledReason: hasRead ? nil : "Library is not connected"
            ))
        }
        if !ctx.activeQuickFilterIds.isEmpty {
            entries.append(CommandPaletteEntry(
                id: "filter:clear",
                title: "Clear Quick Filters",
                subtitle: "Remove all temporary filter chips",
                category: .quickFilters,
                shortcutHint: nil,
                actionKind: .clearQuickFilters,
                enabled: true,
                disabledReason: nil
            ))
        }
        entries.append(CommandPaletteEntry(
            id: "layout:toggle_inspector",
            title: ctx.inspectorOpen ? "Hide Inspector" : "Show Inspector",
            subtitle: "Toggle metadata and rating inspector panel",
            category: .layout,
            shortcutHint: "⌘I",
            actionKind: .toggleInspector,
            enabled: true,
            disabledReason: nil
        ))
        entries.append(CommandPaletteEntry(
            id: "layout:close_tab",
            title: "Close Active Tab",
            subtitle: "Close the current unpinned tab",
            category: .layout,
            shortcutHint: "⌘W",
            actionKind: .closeTab,
            enabled: ctx.canCloseActiveTab,
            disabledReason: ctx.canCloseActiveTab ? nil : "Pinned tabs cannot be closed"
        ))
        entries.append(CommandPaletteEntry(
            id: "rating:undo",
            title: "Undo Last Rating",
            subtitle: "Restore the previous rating",
            category: .rating,
            shortcutHint: "⌘Z",
            actionKind: .undoLastRating,
            enabled: ctx.hasUndoAvailable && hasWrite,
            disabledReason: !hasWrite ? writeReason : (ctx.hasUndoAvailable ? nil : "No recent rating to undo")
        ))
        let rateEnabled = ctx.hasSelectedRateableWork && hasWrite
        let rateReason: String? = !hasWrite ? writeReason : (ctx.hasSelectedRateableWork ? nil : (ctx.ratingDisabledReason ?? "Select a Work to rate"))
        for stars in UInt8(1)...UInt8(5) {
            entries.append(CommandPaletteEntry(
                id: "rating:stars_\(stars)",
                title: "Rate \(stars) Star\(stars == 1 ? "" : "s")",
                subtitle: "Set \(stars)★ on the selected Work",
                category: .rating,
                shortcutHint: "\(stars)",
                actionKind: .rateSelectedWork(stars: stars),
                enabled: rateEnabled,
                disabledReason: rateReason
            ))
        }
        entries.append(CommandPaletteEntry(
            id: "rating:clear",
            title: "Clear Rating",
            subtitle: "Clear rating on the selected Work",
            category: .rating,
            shortcutHint: "0",
            actionKind: .clearSelectedWorkRating,
            enabled: rateEnabled,
            disabledReason: rateReason
        ))
        let hasMedia = ctx.activeMediaKind != nil
        let supportsPlayback = ctx.activeMediaKind?.supportsAudio == true
        entries.append(CommandPaletteEntry(
            id: "media:play_pause",
            title: ctx.mediaIsPlaying ? "Pause Media" : "Play Media",
            subtitle: "Toggle playback in the active media stage",
            category: .media,
            shortcutHint: "Space",
            actionKind: .mediaPlayPause,
            enabled: supportsPlayback,
            disabledReason: !hasMedia ? "No media is open" : (supportsPlayback ? nil : "Playback controls apply to video and audio")
        ))
        entries.append(CommandPaletteEntry(
            id: "editor:edit_view",
            title: "Edit Current View",
            subtitle: "Customize filters, grouping, sorting, and columns",
            category: .editing,
            shortcutHint: "⌘E",
            actionKind: .openViewEditor,
            enabled: ctx.canEditActiveView && hasWrite,
            disabledReason: !hasWrite ? writeReason : (ctx.canEditActiveView ? nil : "Current view cannot be edited")
        ))
        entries.append(CommandPaletteEntry(
            id: "editor:new_view",
            title: "New View…",
            subtitle: "Create a custom saved library view",
            category: .editing,
            shortcutHint: "⇧⌘N",
            actionKind: .createNewView,
            enabled: hasWrite,
            disabledReason: hasWrite ? nil : writeReason
        ))
        entries.append(CommandPaletteEntry(
            id: "editor:save_filtered_as",
            title: "Save Filtered View As…",
            subtitle: "Save the active quick filters as a new view",
            category: .editing,
            shortcutHint: nil,
            actionKind: .saveFilteredViewAs,
            enabled: !ctx.activeQuickFilterIds.isEmpty && hasWrite,
            disabledReason: !hasWrite ? writeReason : (ctx.activeQuickFilterIds.isEmpty ? "Apply at least one quick filter first" : nil)
        ))
        for (id, title, surface) in [
            ("management:subscriptions", "Open Subscriptions", ManagementSurfaceKind.subscriptions),
            ("management:routes", "Open Routes", ManagementSurfaceKind.routes),
            ("management:jobs", "Open Jobs & Activity", ManagementSurfaceKind.jobs),
        ] {
            entries.append(CommandPaletteEntry(
                id: id,
                title: title,
                subtitle: "Management workspace",
                category: .management,
                shortcutHint: nil,
                actionKind: .openManagementSurface(surface: surface),
                enabled: hasMgmt,
                disabledReason: hasMgmt ? nil : "Management access required"
            ))
        }
        entries.append(CommandPaletteEntry(
            id: "management:connection",
            title: "Connection & Capabilities",
            subtitle: "View node connection state and workspace permissions",
            category: .management,
            shortcutHint: nil,
            actionKind: .openManagementSurface(surface: .connectionStatus),
            enabled: true,
            disabledReason: nil
        ))

        let trimmed = query.trimmingCharacters(in: .whitespacesAndNewlines).lowercased()
        guard !trimmed.isEmpty else {
            return try UiJson.encode(entries)
        }
        let tokens = trimmed.split(whereSeparator: \.isWhitespace).map(String.init)
        let filtered = entries.filter { entry in
            let haystack = "\(entry.title) \(entry.subtitle ?? "") \(entry.category.displayLabel) \(entry.shortcutHint ?? "") \(entry.id)".lowercased()
            return tokens.allSatisfy { haystack.contains($0) }
        }
        return try UiJson.encode(filtered)
    }

    #if TROVE_UI_SMOKE
    func startUiSmokeRecording() async throws {
        throw UiError(code: .unsupported, message: "Smoke recording requires a live TroveUiCoordinatorHandle")
    }

    func finishUiSmokeRecording() async throws -> Data {
        throw UiError(code: .unsupported, message: "Smoke recording requires a live TroveUiCoordinatorHandle")
    }
    #endif

    private func resolveWorkDecision(
        _ decisionJson: String,
        dispositionLookup: () throws -> UiWorkDisposition
    ) throws -> UiWorkDisposition {
        guard let wire = try? UiJson.decode(UiDispatchDecisionWire.self, from: decisionJson) else {
            return .accepted
        }
        switch wire.admission {
        case "applied":
            return .accepted
        case "busy":
            throw UiError(code: .resourceExhausted, message: "Too many unacknowledged host work receipts")
        case "invalid_reply":
            throw UiError(code: .invalidArgument, message: "Host work reply was rejected as invalid")
        case "time_went_back":
            throw UiError(code: .failedPrecondition, message: "Host work clock regressed")
        case "stale", "unknown_task":
            let disp = try dispositionLookup()
            switch disp {
            case .accepted, .duplicate:
                return .accepted
            case .retired:
                return .retired
            case .busy:
                throw UiError(code: .resourceExhausted, message: "Too many unacknowledged host work receipts")
            default:
                throw UiError(code: .failedPrecondition, message: "Host work rejected (\(wire.admission))")
            }
        default:
            return .accepted
        }
    }

    /// Submit a workspace host work reply with two-phase settlement and safe lost-delivery recovery
    /// (never repeats the underlying native side effect).
    func submitWorkspaceWorkTwoPhase(_ identity: HostTask, replyJson: String) async throws -> (disposition: UiWorkDisposition, state: UiWorkState?) {
        let task = identity.native
        do {
            let decisionJson = try await completeWorkspaceWorkTwoPhaseJson(task: task, replyJson: replyJson)
            let disp = try resolveWorkDecision(decisionJson) { try workspaceWorkDisposition(task: task) }
            return (disp, nil)
        } catch let uiErr as UiError where uiErr.code == .resourceExhausted || uiErr.code == .invalidArgument {
            throw uiErr
        } catch {
            switch try workspaceWorkDisposition(task: task) {
            case .accepted:
                return (.accepted, try await reconcileWorkspaceWork())
            case .retired:
                return (.retired, try await reconcileWorkspaceWork())
            case .outstanding:
                let decisionJson = try await completeWorkspaceWorkTwoPhaseJson(task: task, replyJson: replyJson)
                let disp = try resolveWorkDecision(decisionJson) { try workspaceWorkDisposition(task: task) }
                return (disp, nil)
            case .busy:
                throw UiError(code: .resourceExhausted, message: "Too many unacknowledged workspace work receipts")
            default:
                throw error
            }
        }
    }

    /// Submit a media-stage host work reply with two-phase settlement and safe lost-delivery recovery.
    func submitMediaStageWorkTwoPhase(
        paneId: String,
        _ identity: HostTask,
        replyJson: String
    ) async throws -> (disposition: UiWorkDisposition, state: UiWorkState?) {
        let task = identity.native
        do {
            let decisionJson = try await completeMediaStageWorkTwoPhaseJson(paneId: paneId, task: task, replyJson: replyJson)
            let disp = try resolveWorkDecision(decisionJson) { try mediaStageWorkDisposition(paneId: paneId, task: task) }
            return (disp, nil)
        } catch let uiErr as UiError where uiErr.code == .resourceExhausted || uiErr.code == .invalidArgument {
            throw uiErr
        } catch {
            switch try mediaStageWorkDisposition(paneId: paneId, task: task) {
            case .accepted:
                return (.accepted, try await reconcileMediaStageWork(paneId: paneId))
            case .retired:
                return (.retired, try await reconcileMediaStageWork(paneId: paneId))
            case .outstanding:
                let decisionJson = try await completeMediaStageWorkTwoPhaseJson(paneId: paneId, task: task, replyJson: replyJson)
                let disp = try resolveWorkDecision(decisionJson) { try mediaStageWorkDisposition(paneId: paneId, task: task) }
                return (disp, nil)
            case .busy:
                throw UiError(code: .resourceExhausted, message: "Too many unacknowledged media work receipts")
            default:
                throw error
            }
        }
    }

    /// Submit a thumbnail host work reply preserving strict two-phase acknowledgement for
    /// `LeaseReleased` / `CacheEvicted` while recovering safely from lost responses.
    func submitThumbnailWork(
        _ identity: HostTask,
        replyJson: String
    ) async throws -> (disposition: UiWorkDisposition, state: UiWorkState?) {
        let task = identity.native
        do {
            let decisionJson = try await completeThumbnailWorkJson(task: task, replyJson: replyJson)
            let disp = try resolveWorkDecision(decisionJson) { try thumbnailsWorkDisposition(task: task) }
            return (disp, nil)
        } catch let uiErr as UiError where uiErr.code == .resourceExhausted || uiErr.code == .invalidArgument {
            throw uiErr
        } catch {
            switch try thumbnailsWorkDisposition(task: task) {
            case .accepted:
                return (.accepted, try await reconcileThumbnailsWork())
            case .retired:
                return (.retired, try await reconcileThumbnailsWork())
            case .outstanding:
                let decisionJson = try await completeThumbnailWorkJson(task: task, replyJson: replyJson)
                let disp = try resolveWorkDecision(decisionJson) { try thumbnailsWorkDisposition(task: task) }
                return (disp, nil)
            case .busy:
                throw UiError(code: .resourceExhausted, message: "Too many unacknowledged thumbnail work receipts")
            default:
                throw error
            }
        }
    }
}

// MARK: - View Editor & Portable Management Drivers

protocol UiViewEditorDriver: AnyObject, Sendable {
    func snapshot() throws -> UiSnapshotEnvelope
    func states() -> UniFfiStream<UiSnapshotEnvelope>
    func facts() -> UniFfiStream<UiFactEvent>
    func dispatchJson(intentJson: String) async throws -> UiSnapshotEnvelope
    func reconcilePendingSaveAs() async throws -> UiSnapshotEnvelope
    func retryPendingSaveAs() async throws -> UiSnapshotEnvelope
    func pendingSaveAsJson() throws -> String?
    func close() async throws -> UiCloseReport
}

extension UiViewEditorDriver {
    func reconcilePendingSaveAs() async throws -> UiSnapshotEnvelope {
        try await dispatchJson(intentJson: try UiJson.encode(ViewEditorIntent.reconcilePendingSaveAs))
    }

    func retryPendingSaveAs() async throws -> UiSnapshotEnvelope {
        try await dispatchJson(intentJson: try UiJson.encode(ViewEditorIntent.retryPendingSaveAs))
    }

    func pendingSaveAsJson() throws -> String? {
        let env = try snapshot()
        let snap = try UiJson.decode(ViewEditorSnapshot.self, from: env.json)
        guard let pending = snap.pendingSaveAs else { return nil }
        return try UiJson.encode(pending)
    }
}

protocol UiManagementDriver: AnyObject, Sendable {
    func snapshot() throws -> UiSnapshotEnvelope
    func observeStatesStream() throws -> any UiObservedStreamDriver
    func rowUpdates() -> UniFfiStream<UiRowFrame>
    func facts() -> UniFfiStream<UiFactEvent>
    func dispatchJson(intentJson: String) async throws -> UiSnapshotEnvelope
    func dispatchSubscriptionJson(intentJson: String) async throws -> UiSnapshotEnvelope
    func refreshSubscriptionClock() async throws -> UiSnapshotEnvelope
    func dispatchRouteJson(intentJson: String) async throws -> UiSnapshotEnvelope
    func dispatchActivityJson(intentJson: String) async throws -> UiSnapshotEnvelope
    func pauseJob(runCommandId: String) async throws -> UiSnapshotEnvelope
    func resumeJob(runCommandId: String) async throws -> UiSnapshotEnvelope
    func cancelJob(runCommandId: String) async throws -> UiSnapshotEnvelope
    func setManagementCapabilities(canControlJobs: Bool) async throws -> UiSnapshotEnvelope
    func runSubscriptionNow(
        requestId: String,
        subscriptionId: String,
        expectedRevision: UInt64,
        enqueueIfBusy: Bool
    ) async throws -> UiSnapshotEnvelope
    func withdrawPendingRunNow(
        subscriptionId: String,
        requestId: String,
        expectedRevision: UInt64
    ) async throws -> UiSnapshotEnvelope
    func editSubscriptionDraftJson(
        subscriptionId: String,
        draftJson: String
    ) async throws -> UiSnapshotEnvelope
    func discardSubscriptionDraft(subscriptionId: String) async throws -> UiSnapshotEnvelope
    func viewThisBatchContextJson() throws -> String?
    func close() async throws -> UiCloseReport
}

private final class FallbackManagementObservedStream: UiObservedStreamDriver, @unchecked Sendable {
    private let initial: UiSnapshotEnvelope
    private let lock = NSLock()
    private var updateStream: UniFfiStream<UiSnapshotEnvelope>?
    private var factStream: UniFfiStream<UiFactEvent>?

    init(initial: UiSnapshotEnvelope, rowUpdates: UniFfiStream<UiRowFrame>, facts: UniFfiStream<UiFactEvent>) {
        self.initial = initial
        self.updateStream = UniFfiStream(AsyncStream<UiSnapshotEnvelope> { continuation in
            let task = Task {
                do {
                    for try await frame in rowUpdates {
                        continuation.yield(frame.snapshot)
                    }
                } catch {}
                continuation.finish()
            }
            continuation.onTermination = { _ in task.cancel() }
        })
        self.factStream = facts
    }

    func initialEnvelope() -> UiSnapshotEnvelope { initial }
    func instanceId() -> String { initial.instanceId }
    func eventCursor() -> UInt64 { initial.eventCursor }

    func updates() throws -> UniFfiStream<UiSnapshotEnvelope> {
        lock.lock()
        defer { lock.unlock() }
        guard let stream = updateStream else {
            throw UiError(code: .failedPrecondition, message: "observed update stream already consumed")
        }
        updateStream = nil
        return stream
    }

    func facts() throws -> UniFfiStream<UiFactEvent> {
        lock.lock()
        defer { lock.unlock() }
        guard let stream = factStream else {
            throw UiError(code: .failedPrecondition, message: "observed fact stream already consumed")
        }
        factStream = nil
        return stream
    }
}

extension UiManagementDriver {
    func observeStatesStream() throws -> any UiObservedStreamDriver {
        FallbackManagementObservedStream(
            initial: try snapshot(),
            rowUpdates: rowUpdates(),
            facts: facts()
        )
    }

    func pauseJob(runCommandId: String) async throws -> UiSnapshotEnvelope {
        try await dispatchActivityJson(intentJson: try UiJson.encode(ActivityIntent.pauseJob(runCommandId: runCommandId)))
    }

    func resumeJob(runCommandId: String) async throws -> UiSnapshotEnvelope {
        try await dispatchActivityJson(intentJson: try UiJson.encode(ActivityIntent.resumeJob(runCommandId: runCommandId)))
    }

    func cancelJob(runCommandId: String) async throws -> UiSnapshotEnvelope {
        try await dispatchActivityJson(intentJson: try UiJson.encode(ActivityIntent.cancelJob(runCommandId: runCommandId)))
    }

    func setManagementCapabilities(canControlJobs: Bool) async throws -> UiSnapshotEnvelope {
        let json = #"{"kind":"set_management_capabilities","can_control_jobs":\#(canControlJobs ? "true" : "false")}"#
        return try await dispatchActivityJson(intentJson: json)
    }

    func runSubscriptionNow(
        requestId: String,
        subscriptionId: String,
        expectedRevision: UInt64,
        enqueueIfBusy: Bool
    ) async throws -> UiSnapshotEnvelope {
        let intent = SubscriptionOpsIntent.runNow(
            requestId: requestId,
            subscriptionId: subscriptionId,
            expectedRevision: expectedRevision,
            deferExecution: enqueueIfBusy
        )
        return try await dispatchSubscriptionJson(intentJson: try UiJson.encode(intent))
    }

    func withdrawPendingRunNow(
        subscriptionId: String,
        requestId: String,
        expectedRevision: UInt64
    ) async throws -> UiSnapshotEnvelope {
        let intent = SubscriptionOpsIntent.withdrawPendingRunNow(
            subscriptionId: subscriptionId,
            requestId: requestId,
            expectedRevision: expectedRevision
        )
        return try await dispatchSubscriptionJson(intentJson: try UiJson.encode(intent))
    }

    func editSubscriptionDraftJson(
        subscriptionId: String,
        draftJson: String
    ) async throws -> UiSnapshotEnvelope {
        let json = #"{"kind":"edit_subscription_draft","subscription_id":"\#(subscriptionId)","draft":\#(draftJson)}"#
        return try await dispatchSubscriptionJson(intentJson: json)
    }

    func discardSubscriptionDraft(subscriptionId: String) async throws -> UiSnapshotEnvelope {
        let json = #"{"kind":"discard_subscription_draft","subscription_id":"\#(subscriptionId)"}"#
        return try await dispatchSubscriptionJson(intentJson: json)
    }

    func viewThisBatchContextJson() throws -> String? {
        let env = try snapshot()
        let mgmt = try UiJson.decode(ManagementSnapshot.self, from: env.json)
        guard let batch = mgmt.activity.viewThisBatch else { return nil }
        return try UiJson.encode(batch.openContext)
    }
}

// MARK: - Root App Driver (`TroveUiApp`)

protocol UiAppDriver: AnyObject, Sendable {
    func openCoordinatorDriver(
        persistedWorkspaceJson: String?,
        workspaceStorePath: String?
    ) async throws -> any UiCoordinatorDriver
    func openPortableManagementDriver(managementNodeId: String?) throws -> any UiManagementDriver
    func openPortableManagementWithTransportDriver(
        managementNodeId: String?,
        transport: any UiManagementTransportCallback
    ) throws -> any UiManagementDriver
    func loadListColumnPreferencesJson(viewKey: String) async throws -> String?
    func saveListColumnPreferencesJson(viewKey: String, prefsJson: String) async throws
    func resolveViewReferenceJson(viewRef: String) async throws -> String
    func resolveMediaSequenceJson(
        sessionId: String,
        queryGeneration: UInt64,
        sourceJson: String,
        anchorRowId: String?,
        anchorMemberIndex: UInt32?,
        anchorFileId: String?,
        pageLimit: UInt32?
    ) async throws -> String
    func targetStatusJson() throws -> String
    func attachRemoteSyncLibrary(remoteNodeId: String, remoteLibrary: TroveLibrary) async throws -> String
    func detachRemoteSyncLibrary() async throws -> String
    func setManagementAuthorization(
        localManagement: Bool,
        remoteManagement: Bool,
        managementNodeId: String?
    ) async throws -> String
    func setReadOnlyCeiling(readOnly: Bool) async throws -> String
    func setWriteAuthorization(canWriteViews: Bool) async throws -> String
    func resumeJob(runCommandId: String) async throws -> UiSnapshotEnvelope
    func openViewEditorDriver(existingViewId: String?, canPublishMounts: Bool) async throws -> any UiViewEditorDriver
    func attachManagementUnixDriver(managementSock: String, workspaceId: String) throws -> any UiManagementDriver
    func attachManagementPairedDriver(managementToken: String, workspaceId: String) throws -> any UiManagementDriver
    func attachManagementPairedLibraryDriver(
        managementNodeId: String,
        pairedLibrary: TroveLibrary,
        managementToken: String,
        workspaceId: String
    ) async throws -> any UiManagementDriver
    func listViewsJson() async throws -> String
    func searchReadinessJson() async throws -> String
    func resolveDefaultWorkspaceDbPath(baseDir: String) throws -> String?
    func resolveDefaultClientStateDbPath(baseDir: String) throws -> String?
    func unsettledManagementTasksJson() throws -> String
    func acknowledgeRetainedManagementCancellation(task: UiTaskRef) throws -> Bool
    func close() async throws -> UiCloseReport
}

extension UiAppDriver {
    func resolveDefaultWorkspaceDbPath(baseDir: String) throws -> String? { nil }
    func resolveDefaultClientStateDbPath(baseDir: String) throws -> String? { nil }
    func unsettledManagementTasksJson() throws -> String { "[]" }
    func acknowledgeRetainedManagementCancellation(task: UiTaskRef) throws -> Bool { false }
    func resolveViewReferenceJson(viewRef: String) async throws -> String {
        throw UiError(code: .unsupported, message: "resolveViewReferenceJson requires a live TroveUiApp")
    }

    func resolveMediaSequenceJson(
        sessionId: String,
        queryGeneration: UInt64,
        sourceJson: String,
        anchorRowId: String?,
        anchorMemberIndex: UInt32?,
        anchorFileId: String?,
        pageLimit: UInt32?
    ) async throws -> String {
        throw UiError(code: .unsupported, message: "resolveMediaSequenceJson requires a live TroveUiApp")
    }

    func targetStatusJson() throws -> String {
        try UiJson.encode(TargetStatusSnapshot())
    }

    func attachRemoteSyncLibrary(remoteNodeId: String, remoteLibrary: TroveLibrary) async throws -> String {
        throw UiError(code: .unsupported, message: "attachRemoteSyncLibrary requires a live TroveUiApp")
    }

    func detachRemoteSyncLibrary() async throws -> String {
        try targetStatusJson()
    }

    func setManagementAuthorization(
        localManagement: Bool,
        remoteManagement: Bool,
        managementNodeId: String?
    ) async throws -> String {
        try UiJson.encode(TargetStatusSnapshot(
            managementNodeId: (localManagement || remoteManagement) ? (managementNodeId ?? "local") : nil,
            capabilities: Capabilities(
                localLibrary: true,
                localManagement: localManagement,
                remoteMedia: false,
                remoteManagement: remoteManagement,
                searchReady: true
            )
        ))
    }

    func setReadOnlyCeiling(readOnly: Bool) async throws -> String {
        try UiJson.encode(TargetStatusSnapshot(readOnlyCeiling: readOnly))
    }

    func setWriteAuthorization(canWriteViews: Bool) async throws -> String {
        try UiJson.encode(TargetStatusSnapshot(canWriteViews: canWriteViews))
    }

    func resumeJob(runCommandId: String) async throws -> UiSnapshotEnvelope {
        throw UiHostError.managementUnavailable
    }

    func openViewEditorDriver(existingViewId: String?, canPublishMounts: Bool) async throws -> any UiViewEditorDriver {
        throw UiHostError.viewEditorUnavailable
    }

    func openPortableManagementDriver(managementNodeId: String?) throws -> any UiManagementDriver {
        throw UiHostError.managementUnavailable
    }

    func openPortableManagementWithTransportDriver(
        managementNodeId: String?,
        transport: any UiManagementTransportCallback
    ) throws -> any UiManagementDriver {
        throw UiHostError.managementUnavailable
    }

    func loadListColumnPreferencesJson(viewKey: String) async throws -> String? {
        InMemoryColumnPrefsFallback.shared.load(owner: ObjectIdentifier(self), key: viewKey)
    }

    func saveListColumnPreferencesJson(viewKey: String, prefsJson: String) async throws {
        InMemoryColumnPrefsFallback.shared.save(owner: ObjectIdentifier(self), key: viewKey, json: prefsJson)
    }

    func attachManagementUnixDriver(managementSock: String, workspaceId: String) throws -> any UiManagementDriver {
        throw UiHostError.managementUnavailable
    }

    func attachManagementPairedDriver(managementToken: String, workspaceId: String) throws -> any UiManagementDriver {
        throw UiHostError.managementUnavailable
    }

    func attachManagementPairedLibraryDriver(
        managementNodeId: String,
        pairedLibrary: TroveLibrary,
        managementToken: String,
        workspaceId: String
    ) async throws -> any UiManagementDriver {
        throw UiHostError.managementUnavailable
    }
}

/// Process-local in-memory fallback strictly for mock/test `UiAppDriver`s that do not back onto a live
/// Rust `TroveUiApp` storage port (NEVER touches `UserDefaults`).
private final class InMemoryColumnPrefsFallback: @unchecked Sendable {
    static let shared = InMemoryColumnPrefsFallback()
    private let lock = NSLock()
    private var store: [ObjectIdentifier: [String: String]] = [:]

    func load(owner: ObjectIdentifier, key: String) -> String? {
        lock.lock()
        defer { lock.unlock() }
        return store[owner]?[key]
    }

    func save(owner: ObjectIdentifier, key: String, json: String) {
        lock.lock()
        defer { lock.unlock() }
        store[owner, default: [:]][key] = json
    }
}

// MARK: - Portable Management Custom Transport Callback & Envelope-Unwrapping Driver

/// Thin cooperative `UiManagementTransportCallback` for custom / test transport injection
/// into Rust's `TroveUiPortableManagement`.
final class AppleManagementTransportAdapter: UiManagementTransportCallback, @unchecked Sendable {
    private let kind: ManagementTransportKind
    private let handler: @Sendable (String, MediaReadCancellation) async throws -> String

    init(
        kind: ManagementTransportKind = .httpsConnect,
        handler: @escaping @Sendable (String, MediaReadCancellation) async throws -> String
    ) {
        self.kind = kind
        self.handler = handler
    }

    static func custom(
        kind: ManagementTransportKind = .httpsConnect,
        handler: @escaping @Sendable (String, MediaReadCancellation) async throws -> String
    ) -> AppleManagementTransportAdapter {
        AppleManagementTransportAdapter(kind: kind, handler: handler)
    }

    func transportKind() -> String {
        kind.rawValue
    }

    func executeJson(requestJson: String, cancellation: MediaReadCancellation) async throws -> String {
        if cancellation.isCancelled() || Task.isCancelled {
            throw UiFfiError.Unavailable(message: "Management request cancelled")
        }
        return try await withThrowingTaskGroup(of: String.self) { group in
            group.addTask { [handler] in
                try await handler(requestJson, cancellation)
            }
            group.addTask {
                try? await cancellation.cancelled()
                throw UiFfiError.Unavailable(message: "Management request cancelled")
            }
            defer { group.cancelAll() }
            guard let first = try await group.next() else {
                throw UiFfiError.Unavailable(message: "Management request cancelled")
            }
            return first
        }
    }
}

/// Adapts a `TroveUiPortableObservedStream` by mapping each `UiSnapshotEnvelope`'s
/// `PortableManagementSnapshot` JSON payload to `ManagementSnapshot` JSON while preserving
/// Rust's exact `instanceId`, `sequence`, `revision`, `viewRevision`, `pendingRevision`,
/// `eventCursor`, and `generation` counters verbatim.
private final class MappedPortableObservedStream: UiObservedStreamDriver, @unchecked Sendable {
    private let inner: TroveUiPortableObservedStream
    private let initial: UiSnapshotEnvelope

    init(inner: TroveUiPortableObservedStream) throws {
        self.inner = inner
        self.initial = try PortableManagementSessionDriver.mapEnvelope(inner.initialEnvelope())
    }

    func initialEnvelope() -> UiSnapshotEnvelope { initial }
    func instanceId() -> String { inner.instanceId() }
    func eventCursor() -> UInt64 { inner.eventCursor() }

    func updates() throws -> UniFfiStream<UiSnapshotEnvelope> {
        let raw = try inner.updates()
        return UniFfiStream(AsyncStream<UiSnapshotEnvelope> { continuation in
            let task = Task {
                do {
                    for try await envelope in raw {
                        if let mapped = try? PortableManagementSessionDriver.mapEnvelope(envelope) {
                            continuation.yield(mapped)
                        }
                    }
                } catch {}
                continuation.finish()
            }
            continuation.onTermination = { _ in
                task.cancel()
                raw.cancel()
            }
        })
    }

    func facts() throws -> UniFfiStream<UiFactEvent> {
        try inner.facts()
    }
}

/// Thin Apple `UiManagementDriver` adapter directly wrapping Rust's `TroveUiPortableManagement`,
/// consuming canonical ordered `UiSnapshotEnvelope` streams via `portable.observeStates()` and
/// `portable.snapshotEnvelope()` with ZERO synthetic client-side revision numbers.
final class PortableManagementSessionDriver: UiManagementDriver, @unchecked Sendable {
    let portable: TroveUiPortableManagement

    init(portable: TroveUiPortableManagement) {
        self.portable = portable
    }

    var transportKind: String {
        portable.transportKind()
    }

    var managementInstanceId: String {
        portable.managementInstanceId()
    }

    func pendingMetaJson(domain: String) throws -> String {
        try portable.pendingMetaJson(domain: domain)
    }

    func pendingUpdatesJson(domain: String) -> UniFfiStream<String> {
        portable.pendingUpdatesJson(domain: domain)
    }

    func claimReadyJson(domain: String) throws -> String {
        try portable.claimReadyJson(domain: domain)
    }

    func claimReadyTasks(domain: String) throws -> [ClaimedManagementTask] {
        try UiJson.decode([ClaimedManagementTask].self, from: try portable.claimReadyJson(domain: domain))
    }

    func completeWorkJson(task: UiTaskRef, replyJson: String) async throws -> UiSnapshotEnvelope {
        _ = try await portable.completeWorkJson(task: task, replyJson: replyJson)
        return try snapshot()
    }

    func acknowledgeCancelledBatch(tasks: [UiTaskRef]) throws -> UInt32 {
        try portable.acknowledgeCancelledBatch(tasks: tasks)
    }

    func acknowledgeActivityBatch(tasks: [UiTaskRef]) throws -> UInt32 {
        try portable.acknowledgeActivityBatch(tasks: tasks)
    }

    func updateCapabilitiesJson(capabilitiesJson: String) throws {
        try portable.updateCapabilitiesJson(capabilitiesJson: capabilitiesJson)
    }

    func revokeAuthorization() {
        portable.revokeAuthorization()
    }

    func snapshot() throws -> UiSnapshotEnvelope {
        try Self.mapEnvelope(try portable.snapshotEnvelope())
    }

    func observeStatesStream() throws -> any UiObservedStreamDriver {
        try MappedPortableObservedStream(inner: try portable.observeStates())
    }

    func rowUpdates() -> UniFfiStream<UiRowFrame> {
        let raw = portable.statesJson()
        let instanceId = portable.managementInstanceId()
        return UniFfiStream(AsyncStream<UiRowFrame> { continuation in
            let task = Task {
                do {
                    for try await envelopeJson in raw {
                        guard !Task.isCancelled else { break }
                        let wire = try UiJson.decode(UiSnapshotEnvelopeWire.self, from: envelopeJson)
                        let envelope = try Self.mapWireEnvelope(wire)
                        continuation.yield(UiRowFrame(
                            sessionId: envelope.instanceId.isEmpty ? instanceId : envelope.instanceId,
                            base: nil,
                            snapshot: envelope,
                            lists: []
                        ))
                    }
                } catch {}
                continuation.finish()
            }
            continuation.onTermination = { _ in
                task.cancel()
                raw.cancel()
            }
        })
    }

    func facts() -> UniFfiStream<UiFactEvent> {
        guard let observed = try? portable.observeStates(),
              let stream = try? observed.facts()
        else {
            return UniFfiStream(AsyncStream<UiFactEvent> { $0.finish() })
        }
        return stream
    }

    func dispatchJson(intentJson: String) async throws -> UiSnapshotEnvelope {
        guard let data = intentJson.data(using: .utf8),
              let obj = try? JSONSerialization.jsonObject(with: data) as? [String: Any],
              let domain = obj["domain"] as? String,
              let inner = obj["intent"],
              let innerData = try? JSONSerialization.data(withJSONObject: inner),
              let innerJson = String(data: innerData, encoding: .utf8)
        else {
            throw UiError(code: .invalidArgument, message: "Invalid portable management intent wrapper")
        }
        switch domain {
        case "subscription", "subscriptions":
            return try await dispatchSubscriptionJson(intentJson: innerJson)
        case "route", "routes":
            return try await dispatchRouteJson(intentJson: innerJson)
        case "activity":
            return try await dispatchActivityJson(intentJson: innerJson)
        default:
            throw UiError(code: .invalidArgument, message: "Unknown management domain: \(domain)")
        }
    }

    func dispatchSubscriptionJson(intentJson: String) async throws -> UiSnapshotEnvelope {
        _ = try await portable.dispatchSubscriptionsJson(intentJson: intentJson)
        return try snapshot()
    }

    func refreshSubscriptionClock() async throws -> UiSnapshotEnvelope {
        _ = try await portable.refreshSubscriptionClockJson()
        return try snapshot()
    }

    func dispatchRouteJson(intentJson: String) async throws -> UiSnapshotEnvelope {
        _ = try await portable.dispatchRoutesJson(intentJson: intentJson)
        return try snapshot()
    }

    func dispatchActivityJson(intentJson: String) async throws -> UiSnapshotEnvelope {
        _ = try await portable.dispatchActivityJson(intentJson: intentJson)
        return try snapshot()
    }

    func viewThisBatchContextJson() throws -> String? {
        try portable.viewThisBatchContextJson()
    }

    func close() async throws -> UiCloseReport {
        try await portable.close()
    }

    fileprivate static func mapEnvelope(_ envelope: UiSnapshotEnvelope) throws -> UiSnapshotEnvelope {
        let mgmtJson = try convertPortablePayloadToManagementJson(envelope.json)
        return UiSnapshotEnvelope(
            instanceId: envelope.instanceId,
            decisionJson: nil,
            sequence: envelope.sequence,
            revision: envelope.revision,
            viewRevision: envelope.viewRevision,
            pendingRevision: envelope.pendingRevision,
            eventCursor: envelope.eventCursor,
            generation: max(1, envelope.generation),
            json: mgmtJson
        )
    }

    fileprivate static func mapWireEnvelope(_ wire: UiSnapshotEnvelopeWire) throws -> UiSnapshotEnvelope {
        let mgmtJson = try convertPortablePayloadToManagementJson(wire.json)
        return UiSnapshotEnvelope(
            instanceId: wire.instanceId,
            decisionJson: nil,
            sequence: wire.sequence,
            revision: wire.revision,
            viewRevision: wire.viewRevision,
            pendingRevision: wire.pendingRevision,
            eventCursor: wire.eventCursor,
            generation: max(1, wire.generation),
            json: mgmtJson
        )
    }

    private static func convertPortablePayloadToManagementJson(_ portableJson: String) throws -> String {
        let portableSnap = try UiJson.decode(PortableManagementSnapshot.self, from: portableJson)
        let subsJson = try UiJson.encode(portableSnap.subscriptions)
        let routesJson = try UiJson.encode(portableSnap.routes)
        let activityJson = try UiJson.encode(portableSnap.activity)
        let subs = try UiJson.decode(SubscriptionOpsSnapshot.self, from: subsJson)
        let routes = try UiJson.decode(RouteOpsSnapshot.self, from: routesJson)
        let activity = try UiJson.decode(ActivitySnapshot.self, from: activityJson)
        let mgmt = ManagementSnapshot(
            nodeId: portableSnap.nodeId,
            workspaceId: portableSnap.workspaceId,
            subscriptions: subs,
            routes: routes,
            activity: activity,
            closed: portableSnap.closed
        )
        return try UiJson.encode(mgmt)
    }
}

// MARK: - Direct Production Conformances on Real TroveFfiApple Handles

extension TroveUiViewEditor: UiViewEditorDriver {}

extension TroveUiCoordinatorHandle: UiCoordinatorDriver {
    func observeCoordinatorStream() throws -> any UiObservedStreamDriver {
        try observeCoordinator()
    }

    func observeWorkspaceStream() throws -> any UiObservedStreamDriver {
        try observeWorkspace()
    }

    func observeConnectionStream() throws -> any UiObservedStreamDriver {
        try observeConnection()
    }

    func observeActionCenterStream() throws -> any UiObservedStreamDriver {
        try observeActionCenter()
    }

    func observeThumbnailsStream() throws -> any UiObservedStreamDriver {
        try observeThumbnails()
    }

    func observeViewPaneStream(paneId: String) throws -> any UiObservedStreamDriver {
        try observeViewPane(paneId: paneId)
    }

    func observeViewRowsStream(paneId: String) throws -> any UiObservedRowStreamDriver {
        try observeViewRows(paneId: paneId)
    }

    func observeMediaStageStream(paneId: String) throws -> any UiObservedStreamDriver {
        try observeMediaStage(paneId: paneId)
    }

    func observeInspectorStream(paneId: String) throws -> any UiObservedStreamDriver {
        try observeInspector(paneId: paneId)
    }

    func recoverWorkspaceStreamFromGap(expectedInstanceId: String) throws -> any UiObservedStreamDriver {
        try recoverWorkspaceFromGap(expectedInstanceId: expectedInstanceId)
    }

    func recoverConnectionStreamFromGap(expectedInstanceId: String) throws -> any UiObservedStreamDriver {
        try recoverConnectionFromGap(expectedInstanceId: expectedInstanceId)
    }

    func recoverActionCenterStreamFromGap(expectedInstanceId: String) throws -> any UiObservedStreamDriver {
        try recoverActionCenterFromGap(expectedInstanceId: expectedInstanceId)
    }

    func recoverThumbnailsStreamFromGap(expectedInstanceId: String) throws -> any UiObservedStreamDriver {
        try recoverThumbnailsFromGap(expectedInstanceId: expectedInstanceId)
    }

    func recoverViewPaneStreamFromGap(paneId: String, expectedInstanceId: String) throws -> any UiObservedStreamDriver {
        try recoverViewPaneFromGap(paneId: paneId, expectedInstanceId: expectedInstanceId)
    }

    func recoverViewRowsStreamFromGap(paneId: String, expectedInstanceId: String) throws -> any UiObservedRowStreamDriver {
        try recoverViewRowsFromGap(paneId: paneId, expectedInstanceId: expectedInstanceId)
    }

    func recoverMediaStageStreamFromGap(paneId: String, expectedInstanceId: String) throws -> any UiObservedStreamDriver {
        try recoverMediaStageFromGap(paneId: paneId, expectedInstanceId: expectedInstanceId)
    }

    func recoverInspectorStreamFromGap(paneId: String, expectedInstanceId: String) throws -> any UiObservedStreamDriver {
        try recoverInspectorFromGap(paneId: paneId, expectedInstanceId: expectedInstanceId)
    }

    func adjacentImageSource(
        paneId: String,
        expectedInstanceId: String?,
        expectedMediaGeneration: UInt64?
    ) -> (any AdjacentImageSource)? {
        GenerationScopedAdjacentImageSource(
            coordinator: self,
            paneId: paneId,
            expectedInstanceId: expectedInstanceId,
            expectedMediaGeneration: expectedMediaGeneration
        )
    }
}

extension TroveUiApp: UiAppDriver {
    func resolveDefaultWorkspaceDbPath(baseDir: String) throws -> String? {
        try defaultWorkspaceDbPath(baseDir: baseDir)
    }

    func resolveDefaultClientStateDbPath(baseDir: String) throws -> String? {
        try defaultClientStateDbPath(baseDir: baseDir)
    }
    func openCoordinatorDriver(
        persistedWorkspaceJson: String?,
        workspaceStorePath: String?
    ) async throws -> any UiCoordinatorDriver {
        try await openCoordinator(
            persistedWorkspaceJson: persistedWorkspaceJson,
            workspaceStorePath: workspaceStorePath
        )
    }

    func openPortableManagementDriver(managementNodeId: String?) throws -> any UiManagementDriver {
        let handle = try openPortableManagement(managementNodeId: managementNodeId)
        return PortableManagementSessionDriver(portable: handle)
    }

    func openPortableManagementWithTransportDriver(
        managementNodeId: String?,
        transport: any UiManagementTransportCallback
    ) throws -> any UiManagementDriver {
        let handle = try openPortableManagementWithTransport(
            managementNodeId: managementNodeId,
            transport: transport
        )
        return PortableManagementSessionDriver(portable: handle)
    }

    func openViewEditorDriver(existingViewId: String?, canPublishMounts: Bool) async throws -> any UiViewEditorDriver {
        try await openViewEditor(existingViewId: existingViewId, canPublishMounts: canPublishMounts)
    }

    func attachManagementUnixDriver(managementSock: String, workspaceId: String) throws -> any UiManagementDriver {
        let handle = try openPortableManagementUnix(
            managementSock: managementSock,
            workspaceId: workspaceId
        )
        return PortableManagementSessionDriver(portable: handle)
    }

    func attachManagementPairedDriver(managementToken: String, workspaceId: String) throws -> any UiManagementDriver {
        let handle = try openPortableManagementPaired(
            managementToken: managementToken,
            workspaceId: workspaceId
        )
        return PortableManagementSessionDriver(portable: handle)
    }

    func attachManagementPairedLibraryDriver(
        managementNodeId: String,
        pairedLibrary: TroveLibrary,
        managementToken: String,
        workspaceId: String
    ) async throws -> any UiManagementDriver {
        let handle = try await openPortableManagementPairedLibrary(
            managementNodeId: managementNodeId,
            pairedLibrary: pairedLibrary,
            managementToken: managementToken,
            workspaceId: workspaceId
        )
        return PortableManagementSessionDriver(portable: handle)
    }
}

// MARK: - Typed Incremental Row-Frame Cursor

/// Per-stream cursor enforcing strict monotonic `(session/instanceId, generation, revision)`
/// and applying Rust R1 zero-clone incremental `UiRowFrame` batches against the previous baseline.
struct UiRowCursor<Model: UiRowModel> {
    typealias Delivery = (envelope: UiSnapshotEnvelope, model: Model)
    private var session: String?
    private var usesSessionIdAsKey = false
    private var generation: UInt64 = 0
    private var revision: UInt64 = 0
    private var baseline: Model?
    private var retired = Set<String>()

    private enum Invalid: Error { case frame }

    mutating func receive(_ frame: UiRowFrame, reload: () throws -> UiSnapshotEnvelope) throws -> Delivery? {
        let envelope = frame.snapshot
        let frameUsesSessionId = UUID(uuidString: frame.sessionId) != nil
        let streamKey: String
        if frameUsesSessionId {
            streamKey = frame.sessionId
        } else if !usesSessionIdAsKey,
                  !frame.sessionId.isEmpty,
                  UUID(uuidString: envelope.instanceId) != nil
        {
            streamKey = envelope.instanceId
        } else {
            return nil
        }
        guard !retired.contains(streamKey) else { return nil }
        let same = session == streamKey
        if same && outdated(envelope) { return nil }
        do {
            var model = try UiJson.decode(Model.self, from: envelope.json)
            if let base = frame.base {
                guard same, generation == envelope.generation, revision == base,
                      base < UInt64.max, envelope.revision == base + 1, let baseline,
                      model.canApplyRows(from: baseline) else { throw Invalid.frame }
                let lists = try Self.merge(frame.lists, header: model, previous: baseline)
                model.installRowLists(lists)
            } else if !frame.lists.isEmpty {
                throw Invalid.frame
            }
            return commit(envelope, model, streamKey, usesSessionId: session == nil ? frameUsesSessionId : usesSessionIdAsKey)
        } catch {
            // A new authoritative snapshot can already be ahead of the bad
            // frame. Never apply the discarded batch on top of that snapshot.
            let current = try reload()
            let nextUsesSessionId = session == nil ? frameUsesSessionId : usesSessionIdAsKey
            let currentKey: String
            if nextUsesSessionId {
                currentKey = session ?? streamKey
            } else if UUID(uuidString: current.instanceId) != nil {
                currentKey = current.instanceId
            } else {
                currentKey = session ?? streamKey
            }
            if retired.contains(currentKey) { return nil }
            if session == currentKey && outdated(current) { return nil }
            let model = try UiJson.decode(Model.self, from: current.json)
            return commit(current, model, currentKey, usesSessionId: nextUsesSessionId)
        }
    }

    private func outdated(_ next: UiSnapshotEnvelope) -> Bool {
        next.generation < generation || (next.generation == generation && next.revision <= revision)
    }

    private mutating func commit(
        _ envelope: UiSnapshotEnvelope,
        _ model: Model,
        _ id: String,
        usesSessionId: Bool
    ) -> Delivery {
        if let session, session != id { retired.insert(session) }
        session = id
        usesSessionIdAsKey = usesSessionId
        generation = envelope.generation
        revision = envelope.revision
        baseline = model
        return (envelope, model)
    }

    private static func merge(_ batches: [UiRowBatch], header: Model, previous: Model) throws -> [[Model.Row]] {
        let old = previous.rowLists
        var lists = header.rowLists
        guard old.count == lists.count, batches.count == lists.count,
              lists.allSatisfy({ $0.isEmpty }) else { throw Invalid.frame }
        var seen = Set<Int>()
        for batch in batches {
            let index = batch.column.map { Int($0) + 1 } ?? 0
            guard lists.indices.contains(index), seen.insert(index).inserted else { throw Invalid.frame }
            let source = old[index]
            guard source.count == Int(batch.beforeCount) else { throw Invalid.frame }
            let size = Int(batch.afterCount)
            var rows: [Model.Row] = []
            for run in batch.runs {
                let count = Int(run.count)
                guard count > 0, count <= size - rows.count else { throw Invalid.frame }
                switch (run.start, run.json) {
                case let (.some(offset), nil):
                    let start = Int(offset)
                    guard start <= source.count, count <= source.count - start else { throw Invalid.frame }
                    if start == 0 && count == source.count && count == size {
                        rows = source
                    } else {
                        rows.append(contentsOf: source[start..<(start + count)])
                    }
                case let (nil, .some(json)):
                    let inserted = try UiJson.decode([Model.Row].self, from: json)
                    guard inserted.count == count else { throw Invalid.frame }
                    rows.append(contentsOf: inserted)
                default:
                    throw Invalid.frame
                }
            }
            guard rows.count == size else { throw Invalid.frame }
            lists[index] = rows
        }
        return lists
    }
}
