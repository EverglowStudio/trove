use crate::*;
use serde::{Serialize, de::DeserializeOwned};
use std::{fmt, io::Write, sync::Arc};

#[derive(Debug, Clone, thiserror::Error)]
pub enum Error {
    #[error("invalid integration value: {0}")]
    Invalid(&'static str),
    #[error("unsupported integration contract: {0}")]
    Unsupported(&'static str),
    #[error("integration limit exceeded: {0}")]
    Limit(&'static str),
    #[error("integration correlation mismatch: {0}")]
    Mismatch(&'static str),
    #[error("integration encoding failed")]
    Encoding(#[source] Arc<serde_json::Error>),
}
pub type Result<T> = std::result::Result<T, Error>;

struct BoundedWriter {
    bytes: Vec<u8>,
    limit: usize,
    overflow: bool,
}
impl Write for BoundedWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if bytes.len() > self.limit.saturating_sub(self.bytes.len()) {
            self.overflow = true;
            return Err(std::io::Error::other("integration encoding limit"));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Canonical for this closed protocol: declaration-order structs, tagged enums,
/// no maps/floats, base64 byte strings, compact UTF-8 JSON. Never hashes Invocation.
/// Generic callers must supply deterministic Serialize implementations.
pub fn encode_bounded<T: Serialize + ?Sized>(value: &T, limit: usize) -> Result<Vec<u8>> {
    let mut writer = BoundedWriter {
        bytes: Vec::new(),
        limit,
        overflow: false,
    };
    let result = serde_json::to_writer(&mut writer, value);
    if writer.overflow {
        return Err(Error::Limit("encoded bytes"));
    }
    result.map_err(|e| Error::Encoding(Arc::new(e)))?;
    Ok(writer.bytes)
}

pub fn digest_bytes(bytes: &[u8]) -> Digest {
    Digest(*blake3::hash(bytes).as_bytes())
}

impl Digest {
    pub fn from_hex(value: &str) -> Result<Self> {
        if value.len() != 64 || !value.bytes().all(|c| c.is_ascii_hexdigit()) {
            return Err(Error::Invalid("32-byte hex digest"));
        }
        let mut bytes = [0; 32];
        for (i, byte) in bytes.iter_mut().enumerate() {
            *byte = u8::from_str_radix(&value[i * 2..i * 2 + 2], 16)
                .map_err(|_| Error::Invalid("32-byte hex digest"))?;
        }
        Ok(Self(bytes))
    }
    pub fn to_hex(self) -> String {
        self.0.iter().map(|byte| format!("{byte:02x}")).collect()
    }
}

pub fn digest<T: Serialize + ?Sized>(value: &T) -> Result<Digest> {
    Ok(digest_bytes(&encode_bounded(value, MAX_PAYLOAD_BYTES)?))
}

pub fn binding_digest(value: &FrozenBinding) -> Result<Digest> {
    digest(&("trove.integration.v1/binding", value))
}
pub fn anonymous_binding_digest(value: &AnonymousBinding) -> Result<Digest> {
    digest(&("trove.integration.v1/anonymous-binding", value))
}
pub fn execution_binding_digest(value: &ExecutionBinding) -> Result<Digest> {
    match value {
        ExecutionBinding::Account(binding) => binding_digest(binding),
        ExecutionBinding::Anonymous(binding) => anonymous_binding_digest(binding),
    }
}
pub fn route_lease_digest<T: Serialize + ?Sized>(route: &T) -> Result<Digest> {
    digest(&("trove.integration.v1/route-lease", route))
}
pub fn material_origin_scope(origin: &MaterialOrigin) -> Result<Digest> {
    digest(&("trove.integration.v1/material-origin", origin))
}

pub fn encode_request(value: &RequestEnvelope) -> Result<Vec<u8>> {
    version(value.version)?;
    encode_bounded(value, MAX_PAYLOAD_BYTES)
}
pub fn decode_request(bytes: &[u8]) -> Result<RequestEnvelope> {
    let value: RequestEnvelope = decode(bytes)?;
    version(value.version)?;
    Ok(value)
}
pub fn encode_response(value: &ResponseEnvelope) -> Result<Vec<u8>> {
    version(value.version)?;
    encode_bounded(value, MAX_PAYLOAD_BYTES)
}
pub fn decode_response(bytes: &[u8]) -> Result<ResponseEnvelope> {
    let value: ResponseEnvelope = decode(bytes)?;
    version(value.version)?;
    Ok(value)
}
fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    if bytes.len() > MAX_PAYLOAD_BYTES {
        return Err(Error::Limit("integration payload"));
    }
    serde_json::from_slice(bytes).map_err(|e| Error::Encoding(Arc::new(e)))
}
pub(crate) fn version(value: u32) -> Result<()> {
    if value == VERSION {
        Ok(())
    } else {
        Err(Error::Unsupported("version"))
    }
}

macro_rules! opaque {
    ($ty:ident, $limit:expr) => {
        impl $ty {
            pub fn new(format: Format, scope: Digest, bytes: Vec<u8>) -> Result<Self> {
                if bytes.len() > $limit {
                    return Err(Error::Limit(stringify!($ty)));
                }
                validate_format(&format)?;
                Ok(Self {
                    format,
                    scope,
                    length: bytes.len() as u32,
                    digest: digest_bytes(&bytes),
                    bytes,
                })
            }
            pub fn validate(&self, scope: Digest) -> Result<()> {
                validate_format(&self.format)?;
                if self.bytes.len() > $limit {
                    return Err(Error::Limit(stringify!($ty)));
                }
                if self.length as usize != self.bytes.len()
                    || self.digest != digest_bytes(&self.bytes)
                {
                    return Err(Error::Mismatch("opaque length/digest"));
                }
                if self.scope != scope {
                    return Err(Error::Mismatch("opaque scope"));
                }
                Ok(())
            }
        }
        impl fmt::Debug for $ty {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.debug_struct(stringify!($ty))
                    .field("format", &self.format)
                    .field("length", &self.length)
                    .finish_non_exhaustive()
            }
        }
    };
}
opaque!(StatePart, MAX_STATE_BYTES);
opaque!(Material, MAX_MATERIAL_BYTES);

pub(crate) mod base64_bytes {
    use base64::{Engine, engine::general_purpose::STANDARD};
    use serde::{Deserialize, Deserializer, Serializer, de::Error};
    pub fn serialize<S: Serializer>(bytes: &[u8], serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&STANDARD.encode(bytes))
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<u8>, D::Error> {
        let value = String::deserialize(deserializer)?;
        if value.len() > crate::MAX_STATE_BYTES.div_ceil(3) * 4 {
            return Err(D::Error::custom("opaque bytes exceed state bound"));
        }
        STANDARD
            .decode(value)
            .map_err(|_| D::Error::custom("invalid canonical base64"))
    }
}
