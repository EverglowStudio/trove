import Foundation
import TroveFfiApple
import UniformTypeIdentifiers

/// A host routing hint, never a format/playability assertion. ImageSession needs
/// exclusive source-only ownership; a video backend must not attach to it.
enum MediaSelectionKind: String {
    case source, image, comic, video

    init(url: URL) {
        let type = UTType(filenameExtension: url.pathExtension)
        if Self.comicFormat(url: url) != nil { self = .comic }
        else if type?.conforms(to: .image) == true { self = .image }
        else if type?.conforms(to: .movie) == true
            || ["mkv", "webm", "avi", "m4v", "mp4", "mov", "mpeg", "mpg", "ts"].contains(url.pathExtension.lowercased()) {
            self = .video
        } else { self = .source }
    }

    static func comicFormat(url: URL) -> ComicFormat? {
        switch url.pathExtension.lowercased() {
        case "zip", "cbz": return .zip
        case "rar", "cbr": return .rar
        case "7z", "cb7": return .sevenZip
        default: return nil
        }
    }

    static func videoContentType(url: URL) -> String {
        UTType(filenameExtension: url.pathExtension)?.identifier ?? UTType.movie.identifier
    }
}
