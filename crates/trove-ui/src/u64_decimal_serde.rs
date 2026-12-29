//! Strict bidirectional lossless canonical decimal string JSON codecs for wire `u64`
//! values (`U64String`, `0..=u64::MAX`) and `ItemReadVersion`.
//!
//! JavaScript `JSON.parse` decodes JSON numbers as IEEE-754 `f64` (53-bit mantissa),
//! truncating integers `> 2^53`, and Swift Foundation `JSONDecoder` can overflow signed
//! 64-bit integer paths near `u64::MAX`. All wire version, generation, revision, task ID,
//! cursor, sequence, `change_head`, and `explicit_seek_epoch` fields MUST therefore encode
//! and decode strictly as canonical decimal ASCII strings matching `^(0|[1-9][0-9]*)$`
//! within `0..=u64::MAX`.

use serde::{Deserialize, Deserializer, Serialize, Serializer, de};
use std::fmt;

/// Parse a canonical unsigned 64-bit decimal ASCII string matching `^(0|[1-9][0-9]*)$`.
///
/// Rejects empty strings, leading zeros (`"01"`, `"00"`), signs (`"+1"`, `"-1"`),
/// whitespace (`" 1 "`), scientific notation (`"1e5"`), decimals (`"1.0"`), and
/// values exceeding `u64::MAX`.
pub fn parse_canonical_u64(raw: &str) -> Option<u64> {
    if raw.is_empty() || !raw.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    if raw.len() > 1 && raw.as_bytes()[0] == b'0' {
        return None;
    }
    raw.parse::<u64>().ok()
}

/// Format a `u64` into its canonical decimal ASCII string representation (`U64String`).
pub fn format_canonical_u64(value: u64) -> String {
    value.to_string()
}

/// Serialize a `u64` strictly as a canonical decimal JSON string (`U64String`).
pub fn serialize<S: Serializer>(value: &u64, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(&value.to_string())
}

/// Deserialize a `u64` strictly from a canonical decimal JSON string (`^(0|[1-9][0-9]*)$`).
///
/// Rejects non-string JSON values (numbers, floats, booleans, null) as well as
/// non-canonical or out-of-range strings.
pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<u64, D::Error> {
    struct CanonicalU64Visitor;

    impl de::Visitor<'_> for CanonicalU64Visitor {
        type Value = u64;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str(
                "a canonical decimal u64 string matching ^(0|[1-9][0-9]*)$ in 0..=u64::MAX",
            )
        }

        fn visit_str<E: de::Error>(self, value: &str) -> Result<Self::Value, E> {
            parse_canonical_u64(value)
                .ok_or_else(|| E::invalid_value(de::Unexpected::Str(value), &self))
        }
    }

    deserializer.deserialize_str(CanonicalU64Visitor)
}

/// Serde adapter for `Option<u64>` wire fields using strict canonical `U64String` encoding.
pub mod option {
    use super::*;

    struct CanonicalU64Wire(u64);

    impl<'de> Deserialize<'de> for CanonicalU64Wire {
        fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            super::deserialize(deserializer).map(Self)
        }
    }

    pub fn serialize<S: Serializer>(value: &Option<u64>, serializer: S) -> Result<S::Ok, S::Error> {
        match value {
            Some(v) => serializer.serialize_some(&v.to_string()),
            None => serializer.serialize_none(),
        }
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<u64>, D::Error> {
        Option::<CanonicalU64Wire>::deserialize(deserializer).map(|opt| opt.map(|w| w.0))
    }
}

/// Lossless JSON serialization for `weft_core::items::ItemReadVersion` encoding
/// `change_head: u64` strictly as a canonical `U64String`.
pub mod item_read_version_serde {
    use super::*;
    use weft_core::items::ItemReadVersion;

    #[derive(Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct WireItemReadVersion {
        epoch: String,
        #[serde(with = "crate::u64_decimal_serde")]
        change_head: u64,
    }

    pub fn serialize<S: Serializer>(
        version: &ItemReadVersion,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        WireItemReadVersion {
            epoch: version.epoch.clone(),
            change_head: version.change_head,
        }
        .serialize(serializer)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<ItemReadVersion, D::Error> {
        let wire = WireItemReadVersion::deserialize(deserializer)?;
        Ok(ItemReadVersion {
            epoch: wire.epoch,
            change_head: wire.change_head,
        })
    }

    pub mod option {
        use super::*;

        pub fn serialize<S: Serializer>(
            version: &Option<ItemReadVersion>,
            serializer: S,
        ) -> Result<S::Ok, S::Error> {
            match version {
                Some(v) => serializer.serialize_some(&WireItemReadVersion {
                    epoch: v.epoch.clone(),
                    change_head: v.change_head,
                }),
                None => serializer.serialize_none(),
            }
        }

        pub fn deserialize<'de, D: Deserializer<'de>>(
            deserializer: D,
        ) -> Result<Option<ItemReadVersion>, D::Error> {
            let wire = Option::<WireItemReadVersion>::deserialize(deserializer)?;
            Ok(wire.map(|v| ItemReadVersion {
                epoch: v.epoch,
                change_head: v.change_head,
            }))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::{Deserialize, Serialize};
    use weft_core::items::ItemReadVersion;

    #[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
    struct Sample {
        #[serde(with = "crate::u64_decimal_serde")]
        required: u64,
        #[serde(
            default,
            with = "crate::u64_decimal_serde::option",
            skip_serializing_if = "Option::is_none"
        )]
        optional: Option<u64>,
        #[serde(
            default,
            with = "crate::u64_decimal_serde::item_read_version_serde::option",
            skip_serializing_if = "Option::is_none"
        )]
        read_version: Option<ItemReadVersion>,
    }

    #[test]
    fn round_trips_boundary_u64_values_losslessly() {
        let values = [
            0u64,
            1,
            (1u64 << 53) - 1,
            1u64 << 53,
            (1u64 << 53) + 1,
            u64::MAX - 1,
            u64::MAX,
        ];
        for value in values {
            let expected = value.to_string();
            let sample = Sample {
                required: value,
                optional: Some(value),
                read_version: Some(ItemReadVersion {
                    epoch: "ep-1".into(),
                    change_head: value,
                }),
            };
            let json = serde_json::to_value(&sample).expect("serialize");
            assert_eq!(
                json["required"],
                serde_json::Value::String(expected.clone())
            );
            assert_eq!(
                json["optional"],
                serde_json::Value::String(expected.clone())
            );
            assert_eq!(
                json["read_version"]["change_head"],
                serde_json::Value::String(expected)
            );
            let rt: Sample = serde_json::from_value(json).expect("deserialize");
            assert_eq!(rt, sample);
        }
    }

    #[test]
    fn rejects_non_canonical_overflow_and_numeric_inputs() {
        let invalid_strings = [
            "",
            "00",
            "01",
            "+1",
            "-1",
            " 1",
            "1 ",
            " 1 ",
            "1e5",
            "1E5",
            "1.0",
            "18446744073709551616",
            "99999999999999999999999999",
            "abc",
        ];
        for bad in invalid_strings {
            assert_eq!(parse_canonical_u64(bad), None, "must reject `{bad}`");
            let payload = serde_json::json!({ "required": bad });
            assert!(
                serde_json::from_value::<Sample>(payload).is_err(),
                "deserializer must reject required=`{bad}`"
            );
            let opt_payload = serde_json::json!({ "required": "0", "optional": bad });
            assert!(
                serde_json::from_value::<Sample>(opt_payload).is_err(),
                "deserializer must reject optional=`{bad}`"
            );
        }

        // Raw JSON numbers and floats must also be rejected on the wire.
        for bad_num in [
            serde_json::json!({ "required": 0 }),
            serde_json::json!({ "required": 42 }),
            serde_json::json!({ "required": 1.5 }),
            serde_json::json!({ "required": "0", "optional": 7 }),
            serde_json::json!({
                "required": "0",
                "read_version": { "epoch": "ep", "change_head": 1 }
            }),
        ] {
            assert!(
                serde_json::from_value::<Sample>(bad_num.clone()).is_err(),
                "deserializer must reject numeric wire value {bad_num}"
            );
        }
    }
}
