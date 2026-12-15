import Foundation
import TroveFfiApple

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
