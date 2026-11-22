"""RFC 9562 UUIDv7 generation for standalone tools and test clients."""
import os
import time
import uuid


def uuidv7() -> uuid.UUID:
    milliseconds = time.time_ns() // 1_000_000
    data = bytearray(milliseconds.to_bytes(6, "big") + os.urandom(10))
    data[6] = (data[6] & 0x0F) | 0x70
    data[8] = (data[8] & 0x3F) | 0x80
    return uuid.UUID(bytes=bytes(data))
