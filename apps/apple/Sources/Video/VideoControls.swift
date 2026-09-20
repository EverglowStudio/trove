import SwiftUI
import TroveFfiApple

struct VideoControls: View {
    @ObservedObject var model: MediaModel
    @State private var seekDraft = "0"

    var body: some View {
        if let backend = model.video {
            Section("Video") {
                VideoSurface(backend: backend).frame(minHeight: 220)
                if let state = model.state {
                    Text("Position \(Double(state.observedPositionUs ?? 0) / 1_000_000, specifier: "%.3f") s")
                        .monospacedDigit().accessibilityIdentifier("trove.video-position")
                    Text("Decoded frame samples \(state.presentedReports)")
                        .accessibilityIdentifier("trove.video-frames")
                    Text("Observed rate \(state.observedRate ?? 0, specifier: "%.2f")×")
                        .accessibilityIdentifier("trove.video-observed-rate")
                    Text("Audio: \(state.observedAudioTrack ?? "none")")
                        .accessibilityIdentifier("trove.video-observed-audio")
                    Text("Subtitles: \(state.observedSubtitleTrack ?? "off")")
                        .accessibilityIdentifier("trove.video-observed-subtitle")
                    if let caps = state.capabilities {
                        Text("\(caps.backend) · \(caps.container) · \(caps.videoCodec ?? "unknown codec")")
                            .font(.footnote).accessibilityIdentifier("trove.video-capabilities")
                    }
                }
                HStack {
                    Button("Play") { model.videoCommand(.play) }.accessibilityIdentifier("trove.video-play")
                    Button("Pause") { model.videoCommand(.pause) }.accessibilityIdentifier("trove.video-pause")
                }.buttonStyle(.bordered).disabled(!model.canControlVideo)
                HStack {
                    TextField("Seek seconds", text: $seekDraft).keyboardType(.decimalPad)
                        .accessibilityIdentifier("trove.video-seek-seconds")
                    Button("Seek") {
                        if let seconds = Double(seekDraft), seconds.isFinite, seconds >= 0,
                           seconds * 1_000_000 < Double(Int64.max) {
                            model.videoCommand(.seek(positionUs: UInt64(seconds * 1_000_000)))
                        }
                    }.accessibilityIdentifier("trove.video-seek").disabled(!model.canControlVideo)
                }
                Picker("Rate", selection: Binding(get: { model.state?.desired.rate ?? 1 },
                    set: { model.videoCommand(.setRate(rate: $0)) })) {
                    ForEach([0.5, 1.0, 1.5, 2.0, 4.0], id: \.self) { rate in Text("\(rate, specifier: "%.1f")×").tag(rate) }
                }.accessibilityIdentifier("trove.video-rate").disabled(!model.canControlVideo)
                trackPicker(.audio, label: "Audio", defaultLabel: "Default")
                trackPicker(.subtitle, label: "Subtitles", defaultLabel: "Off")
                Text("Decoder scratch and GPU bytes: unknown. Frame samples are decoded availability with a ready layer, not measured FPS.")
                    .font(.footnote).foregroundStyle(.secondary)
            }
        }
    }

    private func trackPicker(_ kind: TrackKind, label: String, defaultLabel: String) -> some View {
        Picker(label, selection: Binding<String>(get: {
            (kind == .audio ? model.state?.desired.audioTrack : model.state?.desired.subtitleTrack) ?? ""
        }, set: { model.videoCommand(.selectTrack(kind: kind, id: $0.isEmpty ? nil : $0)) })) {
            Text(defaultLabel).tag("")
            ForEach(model.state?.capabilities?.tracks.filter { $0.kind == kind } ?? [], id: \.id) { track in
                Text(track.label).tag(track.id)
            }
        }.accessibilityIdentifier(kind == .audio ? "trove.video-audio" : "trove.video-subtitle")
            .disabled(!model.canControlVideo)
    }
}
