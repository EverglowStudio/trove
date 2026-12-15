import SwiftUI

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
