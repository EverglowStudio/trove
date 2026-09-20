import CoreGraphics
import Darwin
import Foundation

/// Called only by the existing host's debug acceptance entry. Pixels and RSS
/// come from the real app process; this does not infer compositor presentation.
@MainActor
enum AppleImageEvidence {
    static func capture(_ pipeline: AppleImagePipeline) throws -> Data {
        let state = pipeline.snapshot()
        let budget = pipeline.budget()
        let pixels: [[UInt8]]
        if let surface = pipeline.imageView.image?.cgImage { pixels = try quadrants(surface) }
        else { pixels = [] }
        let resident: Any = residentBytes().map { NSNumber(value: $0) } as Any? ?? NSNull()
        let report: [String: Any] = [
            "schema": 1, "backend": "ImageIO", "phase": String(describing: state.phase),
            "generation": String(state.generation), "frameIndex": state.frameIndex,
            "metadataWidth": state.metadata.map { Int($0.width) } ?? 0,
            "metadataHeight": state.metadata.map { Int($0.height) } ?? 0,
            "frameCount": state.metadata.map { Int($0.frameCount) } ?? 0,
            "sourceLayout": state.header.map { String(describing: $0.layout) } ?? "Unknown",
            "derivative": state.derivative.map { String(describing: $0.reason) } ?? "None",
            "realDecodes": pipeline.realDecodes, "drawSubmissions": pipeline.drawSubmissions,
            "firstDecodeLatencyMs": pipeline.firstDecodeLatencyMs.map { NSNumber(value: $0) } as Any? ?? NSNull(),
            "firstSubmissionLatencyMs": pipeline.firstSubmissionLatencyMs.map { NSNumber(value: $0) } as Any? ?? NSNull(),
            "staleDrops": pipeline.staleDrops, "maximumReadBytes": pipeline.maximumRead,
            "compressedReservationBytes": String(budget.compressedBytes),
            "decodedReservationBytes": String(budget.decodedBytes),
            "resources": budget.resources, "inFlight": budget.inFlight,
            "residentProcessBytes": resident,
            "decoderScratchBytes": NSNull(), "gpuBytes": NSNull(), "quadrantRgba": pixels,
            "meaning": "Actual CPU surface readback and process RSS; layer assignment is not a screen-paint assertion",
        ]
        return try JSONSerialization.data(withJSONObject: report, options: [.sortedKeys, .prettyPrinted])
    }

    private static func residentBytes() -> UInt64? {
        var info = mach_task_basic_info()
        var count = mach_msg_type_number_t(MemoryLayout<mach_task_basic_info>.size / MemoryLayout<integer_t>.size)
        let capacity = Int(count)
        let result = withUnsafeMutablePointer(to: &info) { pointer in
            pointer.withMemoryRebound(to: integer_t.self, capacity: capacity) {
                task_info(mach_task_self_, task_flavor_t(MACH_TASK_BASIC_INFO), $0, &count)
            }
        }
        return result == KERN_SUCCESS ? UInt64(info.resident_size) : nil
    }

    private static func quadrants(_ image: CGImage) throws -> [[UInt8]] {
        guard image.bitsPerComponent == 8, image.bitsPerPixel == 32,
            let data = image.dataProvider?.data, let bytes = CFDataGetBytePtr(data) else {
            throw NSError(domain: "ImageEvidence", code: 1)
        }
        return [(1, 1), (3, 1), (1, 3), (3, 3)].map { x, y in
            let offset = (image.height * y / 4) * image.bytesPerRow + image.width * x / 4 * 4
            // ImageIODecoder creates byteOrder32Big, premultipliedLast RGBA8.
            // Alpha quadrants are premultiplied; browser getImageData unpremultiplies.
            return [bytes[offset], bytes[offset + 1], bytes[offset + 2], bytes[offset + 3]]
        }
    }
}
