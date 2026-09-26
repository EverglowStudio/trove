import CoreGraphics
import SwiftUI

/// Geometry from the current Form viewport, not row creation or prefetch events.
/// The caller supplies identities in current Rust page order.
enum LibraryThumbnailVisibility {
    static func visibleRows(in viewport: CGRect, orderedIDs: [String], frames: [String: CGRect]) -> [String] {
        guard hasArea(viewport) else { return [] }
        var visible: [String] = []
        for id in orderedIDs {
            guard let frame = frames[id], hasArea(frame), hasArea(viewport.intersection(frame)) else { continue }
            visible.append(id)
            if visible.count == 4 { break }
        }
        return visible
    }

    private static func hasArea(_ rect: CGRect) -> Bool {
        // The Core Graphics infinite sentinel can have finite component values.
        !rect.isInfinite && rect.width > 0 && rect.height > 0
            && rect.minX.isFinite && rect.minY.isFinite && rect.maxX.isFinite && rect.maxY.isFinite
    }
}

struct LibraryThumbnailMeasurement: Equatable, Sendable {
    let revision: UInt64
    let frame: CGRect
}

struct LibraryThumbnailFramesKey: PreferenceKey {
    static let defaultValue: [String: LibraryThumbnailMeasurement] = [:]
    static func reduce(value: inout [String: LibraryThumbnailMeasurement],
                       nextValue: () -> [String: LibraryThumbnailMeasurement]) {
        value.merge(nextValue(), uniquingKeysWith: { _, next in next })
    }
}

enum LibraryThumbnailCoordinates {
    static let viewport = "trove.library-thumbnail-viewport"
}

/// Consume the complete preference at the stable Form, not at each Group child.
@MainActor
struct LibraryThumbnailViewport: ViewModifier {
    let presentation: LibraryPresentation?
    @State private var frames: [String: LibraryThumbnailMeasurement] = [:]

    func body(content: Content) -> some View {
        GeometryReader { viewport in
            content
                .coordinateSpace(name: LibraryThumbnailCoordinates.viewport)
                .onPreferenceChange(LibraryThumbnailFramesKey.self) { [frames = $frames] next in
                    frames.wrappedValue = next
                }
                .onChange(of: frames) { _ in showThumbnails(in: viewport.size) }
                .onChange(of: viewport.size) { _ in showThumbnails(in: viewport.size) }
                .onChange(of: presentation?.state.revision) { _ in showThumbnails(in: viewport.size) }
                .onDisappear { presentation?.thumbnails.withdraw() }
        }
    }

    private func showThumbnails(in size: CGSize) {
        guard let presentation else { return }
        if frames.isEmpty {
            presentation.thumbnails.withdraw()
            return
        }
        let revision = presentation.state.revision
        // Retag geometry for the actual page before admitting a changed window.
        guard frames.values.contains(where: { $0.revision == revision }) else { return }
        let current = frames.filter { $0.value.revision == revision }.mapValues(\.frame)
        presentation.thumbnails.show(pageRevision: revision,
            viewport: CGRect(origin: .zero, size: size), frames: current)
    }
}
