#if TROVE_LIBERIKA
import AVFAudio

@MainActor
enum MediaAudioRoute {
    /// Request a layout on the active route. Only the measured channel count goes to Rust.
    static func activate() throws -> UInt32 {
        #if targetEnvironment(macCatalyst)
        // The Mac presenter currently opens a stereo CoreAudio stream.
        return 2
        #else
        let session = AVAudioSession.sharedInstance()
        try session.setCategory(.playback, mode: .moviePlayback)
        try session.setActive(true)
        let capacity = session.maximumOutputNumberOfChannels
        if capacity >= 6 {
            let channels = capacity >= 8 ? 8 : 6
            if session.preferredOutputNumberOfChannels != channels {
                try session.setPreferredOutputNumberOfChannels(channels)
            }
        }
        return UInt32(clamping: session.outputNumberOfChannels)
        #endif
    }
}
#endif
