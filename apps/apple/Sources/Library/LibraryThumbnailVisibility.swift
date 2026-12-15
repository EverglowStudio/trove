import CoreGraphics

/// Geometry from the current Form viewport, not row creation or prefetch events.
/// The caller supplies identities in current Rust page order.
enum LibraryThumbnailVisibility {
    static func visibleRows(in viewport: CGRect, orderedIDs: [String], frames: [String: CGRect], limit: UInt32) -> [String] {
        guard limit > 0, hasArea(viewport) else { return [] }
        var visible: [String] = []
        for id in orderedIDs {
            guard let frame = frames[id], hasArea(frame), hasArea(viewport.intersection(frame)) else { continue }
            visible.append(id)
            if visible.count == Int(limit) { break }
        }
        return visible
    }

    private static func hasArea(_ rect: CGRect) -> Bool {
        // The Core Graphics infinite sentinel can have finite component values.
        !rect.isInfinite && rect.width > 0 && rect.height > 0
            && rect.minX.isFinite && rect.minY.isFinite && rect.maxX.isFinite && rect.maxY.isFinite
    }
}
