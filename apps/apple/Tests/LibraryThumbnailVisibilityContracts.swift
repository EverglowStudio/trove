import CoreGraphics
import XCTest
@testable import Trove

/// Pure viewport geometry; no Rust handles, media, fixtures or Ready states.
final class LibraryThumbnailVisibilityContracts: XCTestCase {
    func testOnlyPositiveVisibleIntersectionsCountAsRows() {
        let viewport = CGRect(x: 0, y: 0, width: 100, height: 100)
        let frames: [String: CGRect] = [
            "prefetched-above": CGRect(x: 0, y: -60, width: 100, height: 40),
            "touching-top": CGRect(x: 0, y: -40, width: 100, height: 40),
            "partly-visible": CGRect(x: 0, y: -10, width: 100, height: 40),
            "inside": CGRect(x: 0, y: 40, width: 100, height: 40),
            "touching-bottom": CGRect(x: 0, y: 100, width: 100, height: 40),
            "outside-right": CGRect(x: 100, y: 0, width: 100, height: 40),
        ]
        let order = ["prefetched-above", "touching-top", "partly-visible", "inside", "touching-bottom", "outside-right"]
        XCTAssertEqual(LibraryThumbnailVisibility.visibleRows(in: viewport, orderedIDs: order, frames: frames, limit: 4),
            ["partly-visible", "inside"])
    }

    func testCurrentPageOrderAndAliasIdentitiesFollowTheVisibleLimit() {
        let viewport = CGRect(x: 0, y: 0, width: 100, height: 400)
        let order = ["entry:alias-b", "entry:alias-a", "item:root", "entry:fourth", "entry:fifth"]
        var frames: [String: CGRect] = ["entry:old-page": CGRect(x: 0, y: 0, width: 100, height: 40)]
        for (index, id) in order.reversed().enumerated() {
            frames[id] = CGRect(x: 0, y: CGFloat(index * 40), width: 100, height: 40)
        }
        XCTAssertEqual(LibraryThumbnailVisibility.visibleRows(in: viewport, orderedIDs: order, frames: frames, limit: 4),
            ["entry:alias-b", "entry:alias-a", "item:root", "entry:fourth"])
        XCTAssertEqual(LibraryThumbnailVisibility.visibleRows(in: viewport, orderedIDs: order, frames: frames, limit: 2),
            ["entry:alias-b", "entry:alias-a"])
        let scrolled = CGRect(x: 0, y: 0, width: 100, height: 80)
        XCTAssertEqual(LibraryThumbnailVisibility.visibleRows(in: scrolled, orderedIDs: order, frames: frames, limit: 2),
            ["entry:fourth", "entry:fifth"])
        XCTAssertTrue(LibraryThumbnailVisibility.visibleRows(in: viewport, orderedIDs: order, frames: frames, limit: 0).isEmpty)
        XCTAssertEqual(LibraryThumbnailVisibility.visibleRows(in: viewport, orderedIDs: ["entry:fifth"], frames: frames, limit: 4),
            ["entry:fifth"])
        XCTAssertTrue(LibraryThumbnailVisibility.visibleRows(in: viewport, orderedIDs: [], frames: frames, limit: 4).isEmpty)
    }

    func testInvalidOrUnmountedGeometryCannotLeaveVisibleRows() {
        let viewport = CGRect(x: 0, y: 0, width: 100, height: 100)
        let frames: [String: CGRect] = [
            "zero": .zero,
            "null": .null,
            "infinite": .infinite,
            "nan": CGRect(x: CGFloat.nan, y: 0, width: 100, height: 40),
            "valid": CGRect(x: 0, y: 0, width: 100, height: 40),
        ]
        let order = ["zero", "null", "infinite", "nan", "unmounted", "valid"]
        XCTAssertEqual(LibraryThumbnailVisibility.visibleRows(in: viewport, orderedIDs: order, frames: frames, limit: 4), ["valid"])
        for invalid in [CGRect.zero, .null, .infinite, CGRect(x: 0, y: CGFloat.nan, width: 100, height: 100)] {
            XCTAssertTrue(LibraryThumbnailVisibility.visibleRows(in: invalid, orderedIDs: order, frames: frames, limit: 4).isEmpty)
        }
        XCTAssertTrue(LibraryThumbnailVisibility.visibleRows(in: CGRect(x: 0, y: 200, width: 100, height: 100),
            orderedIDs: order, frames: frames, limit: 4).isEmpty)
    }
}
