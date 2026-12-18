import Foundation

/// RFC 9562 UUIDv7 with a Unix millisecond timestamp and fresh random bits.
func makeUUIDv7() -> UUID {
    let milliseconds = UInt64(Date().timeIntervalSince1970 * 1_000)
    var generator = SystemRandomNumberGenerator()
    var value: uuid_t = (0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0)
    withUnsafeMutableBytes(of: &value) { bytes in
        for index in 0..<6 {
            bytes[index] = UInt8(truncatingIfNeeded: milliseconds >> ((5 - index) * 8))
        }
        for index in 6..<16 {
            bytes[index] = UInt8.random(in: .min ... .max, using: &generator)
        }
        bytes[6] = (bytes[6] & 0x0F) | 0x70
        bytes[8] = (bytes[8] & 0x3F) | 0x80
    }
    return UUID(uuid: value)
}

enum UUIDv7 {
    /// Returns a canonical 36-character lowercase non-nil RFC 9562 UUIDv7 string.
    static func generate() -> String {
        makeUUIDv7().uuidString.lowercased()
    }
}
