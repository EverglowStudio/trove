import XCTest

final class SmokeLaunchTests: XCTestCase {
    func testRelaunchRequiresExistingDatabaseInOriginalWorkspace() throws {
        let files = FileManager.default
        let root = files.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        try files.createDirectory(at: root, withIntermediateDirectories: false)
        defer { try? files.removeItem(at: root) }

        let run = SmokeLaunch(root: root, workspace: "ui-smoke-test", launch: 2)
        let library = root.appendingPathComponent("library")
        let database = library.appendingPathComponent("library.sqlite")
        XCTAssertFalse(run.canOpenExisting(libraryPath: library.path, workspaceId: run.workspace))
        XCTAssertFalse(files.fileExists(atPath: library.path))

        try files.createDirectory(at: library, withIntermediateDirectories: false)
        XCTAssertFalse(run.canOpenExisting(libraryPath: library.path, workspaceId: run.workspace))
        XCTAssertFalse(files.fileExists(atPath: database.path))

        try Data().write(to: database)
        XCTAssertFalse(run.canOpenExisting(libraryPath: library.path, workspaceId: run.workspace))
        try Data("SQLite format 3\0".utf8).write(to: database)
        XCTAssertTrue(run.canOpenExisting(libraryPath: library.path, workspaceId: run.workspace))
        XCTAssertFalse(run.canOpenExisting(libraryPath: library.path, workspaceId: "other"))
        XCTAssertFalse(run.canOpenExisting(libraryPath: root.path, workspaceId: run.workspace))
    }
}
