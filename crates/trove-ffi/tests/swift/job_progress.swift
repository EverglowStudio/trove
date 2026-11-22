import Foundation

@main
struct JobProgressContract {
    static func main() async throws {
        let args = CommandLine.arguments
        precondition(args.count == 4)
        let library = try await TroveLibrary.openExisting(
            root: args[1], workspaceId: args[2], location: .local
        )
        var stream = library.watchJobProgress(commandId: args[3]).makeAsyncIterator()
        guard let value = try await stream.next() else {
            preconditionFailure("missing persisted transfer")
        }
        precondition(value.commandId == args[3] && value.restored)
        precondition(value.bytesDoneTotal == 409600 && value.bytesTotal == 409600)
        precondition(value.bytesRetried == 0 && value.totalKind == .exact)
        precondition(value.targetsDone == 1 && value.targetsKnown == 1 && value.targetsFinal)
        precondition(value.phase == .done && value.percent == 100)
        let end = try await stream.next()
        precondition(end == nil)
        _ = try await library.close()
        print("SWIFT_FFI restored_bytes=\(value.bytesDoneTotal) terminal_percent=100")
    }
}
