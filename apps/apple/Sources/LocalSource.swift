import Foundation

struct LocalSource {
    let fixture: String
    let url: URL

    static func sample() throws -> Self {
        let arguments = ProcessInfo.processInfo.arguments
        var fixture = "local"
        if let index = arguments.firstIndex(of: "-trove-fixture") {
            guard index + 1 < arguments.count else { throw failure("Missing fixture value") }
            fixture = arguments[index + 1]
        }
        guard !fixture.isEmpty, fixture.utf8.count <= 64,
              fixture.utf8.allSatisfy({ (48...57).contains($0) || (65...90).contains($0)
                  || (97...122).contains($0) || $0 == 45 || $0 == 95 }) else {
            throw failure("Fixture must contain 1–64 ASCII letters, digits, dashes or underscores")
        }
        let support = try FileManager.default.url(for: .applicationSupportDirectory,
            in: .userDomainMask, appropriateFor: nil, create: true)
        let directory = support.appendingPathComponent("Trove/M04", isDirectory: true)
            .appendingPathComponent(fixture, isDirectory: true)
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        let url = directory.appendingPathComponent("source.txt")
        if !FileManager.default.fileExists(atPath: url.path) {
            let line = Data("Trove M04 source — 世界 🌱\n".utf8)
            var data = Data()
            while data.count < 384 * 1024 { data.append(line) }
            try data.prefix(384 * 1024).write(to: url, options: .atomic)
        }
        return Self(fixture: fixture, url: url)
    }

    static func failure(_ message: String) -> NSError {
        NSError(domain: "TroveHost", code: 1, userInfo: [NSLocalizedDescriptionKey: message])
    }
}
