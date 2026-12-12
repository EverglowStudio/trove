import Foundation

/// Compile with the generated Swift source and native-file-bindings library.
@main
struct MediaBufferContract {
    static func main() async throws {
        let directory = URL(fileURLWithPath: CommandLine.arguments[1], isDirectory: true)
        let path = directory.appendingPathComponent(UUID().uuidString)
        let input = Data([0, 1, 2, 255])
        try input.write(to: path, options: .withoutOverwriting)
        defer { try? FileManager.default.removeItem(at: path) }
        let session = try await TroveMediaSession.openFile(path: path.path)
        try await readAndClose(session, input: input)
        let observer = Task { try await session.close() }
        observer.cancel()
        let report = try await observer.value
        let repeated = try await session.close()
        let state = session.snapshot()
        precondition(report == repeated && state.closeResult == report && report.firstError == nil)
        precondition(state.phase == .closed && state.budget.resources == 0 && state.budget.compressedBytes == 0)
        print("SWIFT_FFI copyInto=passed close=retained resources=0")
    }

    private static func readAndClose(_ session: TroveMediaSession, input: Data) async throws {
        let read = try session.readAt(generation: session.snapshot().generation, offset: 0,
            length: UInt32(input.count), priority: .visible)
        let buffer: any TroveMediaBufferProtocol = try await read.wait()
        var bytes = Data(repeating: 42, count: input.count - 1)
        do {
            try buffer.copyInto(destination: &bytes)
            preconditionFailure("accepted a short destination")
        } catch MediaError.InvalidInput {}
        precondition(bytes == Data(repeating: 42, count: input.count - 1))
        bytes.count = input.count
        try buffer.copyInto(destination: &bytes)
        precondition(bytes == input)
        _ = try session.command(command: .close)
        bytes.resetBytes(in: 0..<bytes.count)
        do {
            try buffer.copyInto(destination: &bytes)
            preconditionFailure("copied from a closed source")
        } catch MediaError.Closed {}
        precondition(bytes == Data(count: input.count))
    }
}
