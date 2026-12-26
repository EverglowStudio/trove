import TroveFfiApple

extension MediaCloseResult {
    /// Existing image/archive UI APIs expose a scalar failure. The media owner
    /// still retains this full report; a fulfilled close is not a success signal.
    func requireSuccess() throws {
        if let firstError { throw firstError }
        guard cleanupErrors.isEmpty, omittedCleanupErrors == 0 else { throw MediaError.Integrity }
    }
}
