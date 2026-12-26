import Foundation
import TroveFfiApple

/// Original typed failures, retained before any display-only error projection.
enum SourceCloseIssue: Error {
    case media(MediaError)
    case library(LibraryError)
    case binding(any Error)
    case incomplete

    init(_ error: any Error) {
        if let issue = error as? Self { self = issue }
        else if let media = error as? MediaError { self = .media(media) }
        else if let library = error as? LibraryError { self = .library(library) }
        else { self = .binding(error) }
    }
}

/// One source owner's result. Resource completion and successful cleanup differ.
struct SourceCloseResult: Sendable {
    let media: MediaCloseResult?
    let firstError: SourceCloseIssue?
    let cleanupErrors: [SourceCloseIssue]
    let omittedCleanupErrors: UInt32
    let complete: Bool

    func requireSuccess() throws {
        if let firstError { throw firstError }
        guard complete, cleanupErrors.isEmpty, omittedCleanupErrors == 0 else {
            throw SourceCloseIssue.incomplete
        }
    }

    static func collected(media: MediaCloseResult?,
                          host: SourceCloseErrors, complete: Bool) -> Self {
        var errors = SourceCloseErrors()
        // This ordering is media-first, then host cleanup, not a cross-thread clock.
        if let media { errors.merge(media) }
        errors.merge(host)
        return Self(media: media, firstError: errors.first,
                    cleanupErrors: errors.cleanup, omittedCleanupErrors: errors.omitted,
                    complete: complete)
    }
}

struct SourceCloseErrors {
    private(set) var first: SourceCloseIssue?
    private(set) var cleanup: [SourceCloseIssue] = []
    private(set) var omitted: UInt32 = 0

    mutating func append(_ issue: SourceCloseIssue) {
        if first == nil { first = issue }
        else if cleanup.count < 16 { cleanup.append(issue) }
        else { addOmitted(1) }
    }

    mutating func append(error: any Error) { append(SourceCloseIssue(error)) }

    mutating func merge(_ report: MediaCloseResult) {
        if let first = report.firstError { append(.media(first)) }
        for error in report.cleanupErrors { append(.media(error)) }
        addOmitted(report.omittedCleanupErrors)
    }

    mutating func merge(_ other: Self) {
        if let first = other.first { append(first) }
        for error in other.cleanup { append(error) }
        addOmitted(other.omitted)
    }

    private mutating func addOmitted(_ count: UInt32) {
        let (sum, overflow) = omitted.addingReportingOverflow(count)
        omitted = overflow ? .max : sum
    }
}
