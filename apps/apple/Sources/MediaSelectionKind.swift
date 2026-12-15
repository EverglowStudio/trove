import Foundation
import TroveFfiApple
import UniformTypeIdentifiers

extension MediaFileHint {
    /// UTType is platform evidence. Rust combines it with the name, MIME and source probe.
    init(name: String, mediaType: String?) {
        let types = [mediaType.flatMap { UTType(mimeType: $0) },
                     UTType(filenameExtension: (name as NSString).pathExtension)]
        let kind = types.compactMap { type -> MediaKind? in
            if type?.conforms(to: .image) == true { return .image }
            if type?.conforms(to: .movie) == true { return .video }
            return nil
        }.first
        self.init(name: name, mediaType: mediaType, platformKind: kind)
    }

    init(info: LibraryMediaInfo) {
        self.init(name: info.displayName, mediaType: info.file.mediaType)
    }
}

extension MediaSelectionKind {
    init(url: URL) {
        self = mediaSelectionHint(hint: MediaFileHint(name: url.lastPathComponent, mediaType: nil))
    }

    var rawValue: String {
        switch self {
        case .source: "source"
        case .image: "image"
        case .comic: "comic"
        case .video: "video"
        }
    }
}
