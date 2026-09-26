import Foundation
import TroveFfiApple
import UniformTypeIdentifiers

/// Renderer hints from Rust's selected file, never a byte path or a Ready decision.
struct LibraryMediaRoute {
    let kind: MediaSelectionKind
    let comicFormat: ComicFormat?
    let videoContentType: String

    init(info: LibraryMediaInfo) {
        let mime = info.file.mediaType.lowercased()
        let type = UTType(mimeType: mime)
        // This URL is used only by the existing extension routing helpers. It is
        // never opened, security-scoped or passed to openFile.
        let name = URL(fileURLWithPath: info.displayName)
        videoContentType = mime.hasPrefix("video/")
            ? (type?.identifier ?? MediaSelectionKind.videoContentType(url: name))
            : MediaSelectionKind.videoContentType(url: name)
        if type?.conforms(to: .image) == true || mime.hasPrefix("image/") {
            kind = .image
            comicFormat = nil
        } else if type?.conforms(to: .movie) == true || mime.hasPrefix("video/") {
            kind = .video
            comicFormat = nil
        } else {
            let archive: ComicFormat?
            switch mime {
            case "application/zip", "application/x-cbz", "application/vnd.comicbook+zip": archive = .zip
            case "application/vnd.rar", "application/x-rar", "application/x-rar-compressed",
                 "application/x-cbr", "application/vnd.comicbook-rar": archive = .rar
            case "application/x-7z-compressed": archive = .sevenZip
            default: archive = MediaSelectionKind.comicFormat(url: name)
            }
            comicFormat = archive
            kind = archive == nil ? MediaSelectionKind(url: name) : .comic
        }
    }
}

extension LibraryEntry {
    /// Graph aliases have independent entry identities even when the Item is shared.
    var rowIdentity: String { entryId.map { "entry:\($0)" } ?? "item:\(itemId)" }
}

extension Representation {
    var libraryLabel: String {
        switch self {
        case .original: return "Original"
        case .remux: return "Remux"
        case .proxy: return "Playback proxy"
        case .preview: return "Preview"
        }
    }
}
