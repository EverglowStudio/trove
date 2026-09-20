import Foundation
import UniformTypeIdentifiers

/// A host routing hint, never a format/playability assertion. ImageSession needs
/// exclusive source-only ownership; a video backend must not attach to it.
enum MediaSelectionKind: String {
    case source, image, video

    init(url: URL) {
        let type = UTType(filenameExtension: url.pathExtension)
        if type?.conforms(to: .image) == true { self = .image }
        else if type?.conforms(to: .movie) == true
            || ["mkv", "webm", "avi", "m4v", "mp4", "mov", "mpeg", "mpg", "ts"].contains(url.pathExtension.lowercased()) {
            self = .video
        } else { self = .source }
    }

    static func videoContentType(url: URL) -> String {
        UTType(filenameExtension: url.pathExtension)?.identifier ?? UTType.movie.identifier
    }
}
