@preconcurrency import AVFoundation
import Foundation

/// A real, changing H.264 MP4 produced during the central test run. This small
/// lifecycle fixture does not replace the separately pinned media corpus format matrix.
enum VideoFixture {
    @MainActor
    static func write(to url: URL, frames: Range<Int> = 0..<90, codec: AVVideoCodecType = .h264,
                      transform: CGAffineTransform = .identity) async throws {
        let writer = try AVAssetWriter(outputURL: url, fileType: .mp4)
        let input = AVAssetWriterInput(mediaType: .video, outputSettings: [
            AVVideoCodecKey: codec,
            AVVideoWidthKey: 160,
            AVVideoHeightKey: 96,
        ])
        input.transform = transform
        let adaptor = AVAssetWriterInputPixelBufferAdaptor(assetWriterInput: input,
            sourcePixelBufferAttributes: [
                kCVPixelBufferPixelFormatTypeKey as String: kCVPixelFormatType_32BGRA,
                kCVPixelBufferWidthKey as String: 160,
                kCVPixelBufferHeightKey as String: 96,
            ])
        writer.add(input)
        guard writer.startWriting() else { throw writer.error ?? FixtureError.encoding }
        writer.startSession(atSourceTime: .zero)
        for frame in frames {
            while !input.isReadyForMoreMediaData {
                guard writer.status == .writing else { throw writer.error ?? FixtureError.encoding }
                try await Task.sleep(for: .milliseconds(1))
            }
            var result: CVPixelBuffer?
            guard let pool = adaptor.pixelBufferPool,
                  CVPixelBufferPoolCreatePixelBuffer(nil, pool, &result) == kCVReturnSuccess,
                  let buffer = result else { throw FixtureError.encoding }
            CVPixelBufferLockBaseAddress(buffer, [])
            if let base = CVPixelBufferGetBaseAddress(buffer) {
                let stride = CVPixelBufferGetBytesPerRow(buffer)
                for y in 0..<96 {
                    let row = base.advanced(by: y * stride).assumingMemoryBound(to: UInt8.self)
                    for x in 0..<160 {
                        row[x * 4] = UInt8((x + frame * 3) % 256)
                        row[x * 4 + 1] = UInt8((y * 2 + frame) % 256)
                        row[x * 4 + 2] = UInt8((frame * 7) % 256)
                        row[x * 4 + 3] = 255
                    }
                }
            }
            CVPixelBufferUnlockBaseAddress(buffer, [])
            guard adaptor.append(buffer, withPresentationTime: CMTime(value: Int64(frame), timescale: 30)) else {
                throw writer.error ?? FixtureError.encoding
            }
        }
        input.markAsFinished()
        await writer.finishWriting()
        guard writer.status == .completed else { throw writer.error ?? FixtureError.encoding }
    }

    enum FixtureError: Error { case encoding, timeout, missingWindow }
}
