//! Wire codec for S7 values.
//!
//! Pure conversions between raw big-endian PLC bytes and typed values. This is
//! a leaf module: it depends only on `types`, so both the `db` layer (tag
//! validation) and the `engine` layer (poller, server reads) can use it
//! without `db` having to reach up into `engine`.

use crate::types::DataType;

/// A float as JSON: a number when it has one, otherwise the name
/// `sample-export` uses: `"NaN"`, `"Infinity"` or `"-Infinity"`. serde would
/// write all three as `null`, which no reader can tell from a missing value.
pub fn f64_json(f: f64) -> serde_json::Value {
    match serde_json::Number::from_f64(f) {
        Some(n) => serde_json::Value::Number(n),
        None if f.is_nan() => "NaN".into(),
        None if f > 0.0 => "Infinity".into(),
        None => "-Infinity".into(),
    }
}

/// Decode raw bytes into a typed value.
///
/// `bit_offset` is used for `DataType::Bool` to extract a single bit.
/// When `None`, any non‑zero byte value is treated as `true`.
pub fn decode_value(
    data: &[u8],
    data_type: DataType,
    bit_offset: Option<u8>,
) -> (Option<i64>, Option<f64>) {
    match data_type {
        DataType::Bool => {
            if data.is_empty() {
                (None, None)
            } else {
                let val = match bit_offset {
                    Some(bit) if bit < 8 => ((data[0] >> bit) & 1) as i64,
                    _ => (data[0] != 0) as i64,
                };
                (Some(val), None)
            }
        }
        DataType::I16 => {
            if data.len() < 2 {
                (None, None)
            } else {
                let val = i16::from_be_bytes([data[0], data[1]]);
                (Some(val as i64), None)
            }
        }
        DataType::U16 => {
            if data.len() < 2 {
                (None, None)
            } else {
                let val = u16::from_be_bytes([data[0], data[1]]);
                (Some(val as i64), None)
            }
        }
        DataType::I32 => {
            if data.len() < 4 {
                (None, None)
            } else {
                let val = i32::from_be_bytes([data[0], data[1], data[2], data[3]]);
                (Some(val as i64), None)
            }
        }
        DataType::U32 => {
            if data.len() < 4 {
                (None, None)
            } else {
                let val = u32::from_be_bytes([data[0], data[1], data[2], data[3]]);
                (Some(val as i64), None)
            }
        }
        DataType::F32 => {
            if data.len() < 4 {
                (None, None)
            } else {
                let val = f32::from_be_bytes([data[0], data[1], data[2], data[3]]);
                (None, Some(val as f64))
            }
        }
    }
}

/// Format a value based on data type.
pub fn format_value(vi: Option<i64>, vf: Option<f64>) -> String {
    match (vi, vf) {
        (Some(i), _) => i.to_string(),
        (_, Some(f)) => format!("{:.4}", f),
        (None, None) => "null".to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_format_value_i16() {
        assert_eq!(format_value(Some(42), None), "42");
    }

    #[test]
    fn test_format_value_f32() {
        let s = format_value(None, Some(std::f64::consts::PI));
        assert!(s.starts_with("3.14"));
    }

    #[test]
    fn test_format_value_null() {
        assert_eq!(format_value(None, None), "null");
    }

    #[test]
    fn test_decode_i16() {
        let (vi, vf) = decode_value(&[0x00, 0x2A], DataType::I16, None);
        assert_eq!(vi, Some(42));
        assert!(vf.is_none());
    }

    #[test]
    fn test_decode_negative_i16() {
        let (vi, vf) = decode_value(&[0xFF, 0xCE], DataType::I16, None);
        assert_eq!(vi, Some(-50));
        assert!(vf.is_none());
    }

    #[test]
    fn non_finite_floats_are_named_in_json() {
        assert_eq!(f64_json(1.5), serde_json::json!(1.5));
        assert_eq!(f64_json(f64::INFINITY), serde_json::json!("Infinity"));
        assert_eq!(f64_json(f64::NEG_INFINITY), serde_json::json!("-Infinity"));
        assert_eq!(f64_json(f64::NAN), serde_json::json!("NaN"));
    }

    #[test]
    fn test_decode_f32() {
        let (vi, vf) = decode_value(&[0x42, 0x48, 0x00, 0x00], DataType::F32, None);
        assert!(vi.is_none());
        assert!(vf.is_some());
        let v = vf.unwrap();
        assert!((v - 50.0).abs() < 0.01);
    }

    #[test]
    fn test_decode_u16() {
        let (vi, vf) = decode_value(&[0xEA, 0x60], DataType::U16, None);
        assert_eq!(vi, Some(60000));
        assert!(vf.is_none());
    }

    #[test]
    fn test_decode_bool_true() {
        let (vi, _vf) = decode_value(&[0x01], DataType::Bool, None);
        assert_eq!(vi, Some(1));
    }

    #[test]
    fn test_decode_bool_false() {
        let (vi, _vf) = decode_value(&[0x00], DataType::Bool, None);
        assert_eq!(vi, Some(0));
    }

    #[test]
    fn test_decode_bool_bit() {
        // Byte 0b01000000, bit 6 -> true, bit 5 -> false
        let (vi, _vf) = decode_value(&[0b01000000], DataType::Bool, Some(6));
        assert_eq!(vi, Some(1));
        let (vi, _vf) = decode_value(&[0b01000000], DataType::Bool, Some(5));
        assert_eq!(vi, Some(0));
    }

    #[test]
    fn a_32_bit_value_keeps_its_sign_and_range() {
        assert_eq!(
            decode_value(&[0xFF, 0xFF, 0xFF, 0xFE], DataType::I32, None).0,
            Some(-2)
        );
        // u32 above i32::MAX must not wrap negative.
        assert_eq!(
            decode_value(&[0xFF, 0xFF, 0xFF, 0xFF], DataType::U32, None).0,
            Some(4_294_967_295)
        );
        assert_eq!(
            decode_value(&[0x80, 0x00, 0x00, 0x00], DataType::U32, None).0,
            Some(2_147_483_648)
        );
        assert_eq!(
            decode_value(&[0x80, 0x00, 0x00, 0x00], DataType::I32, None).0,
            Some(-2_147_483_648)
        );
    }

    #[test]
    fn a_short_answer_decodes_to_no_value_never_a_guess() {
        for (dt, len) in [
            (DataType::Bool, 0),
            (DataType::I16, 1),
            (DataType::U16, 1),
            (DataType::I32, 3),
            (DataType::U32, 3),
            (DataType::F32, 3),
        ] {
            assert_eq!(
                decode_value(&vec![0xFF; len], dt, None),
                (None, None),
                "{dt:?}"
            );
        }
    }

    #[test]
    fn every_bit_of_a_bool_byte_is_read_on_its_own() {
        let byte = [0x39u8]; // 0b0011_1001
        for bit in 0..8u8 {
            let want = ((0x39u8 >> bit) & 1) as i64;
            assert_eq!(
                decode_value(&byte, DataType::Bool, Some(bit)).0,
                Some(want),
                "bit {bit}"
            );
        }
    }

    #[test]
    fn f32_nan_and_infinity_survive_decoding() {
        let (vi, vf) = decode_value(&f32::INFINITY.to_be_bytes(), DataType::F32, None);
        assert_eq!((vi, vf), (None, Some(f64::INFINITY)));
        let (_, vf) = decode_value(&f32::NAN.to_be_bytes(), DataType::F32, None);
        assert!(vf.unwrap().is_nan());
    }
}
