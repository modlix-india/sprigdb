//! Property tests: hostile bytes never panic, and everything written reads
//! back the same.

use bytes::{Bytes, BytesMut};
use proptest::prelude::*;
use sprig_proto_native::frame::{Compression, Frame, FrameCodec, Kind};
use sprig_proto_native::rows::{
    Date, DateTime, Decimal, RowEncoder, Time, Value, WireType, decode_batch,
};

fn wire_type() -> impl Strategy<Value = WireType> {
    (1u8..=23).prop_map(|b| WireType::from_u8(b).expect("1..=23 are wire types"))
}

fn codec(c: u8, max: u32) -> FrameCodec {
    let mut codec = FrameCodec::new(max);
    codec.set_compression(match c % 3 {
        0 => Compression::None,
        1 => Compression::Lz4,
        _ => Compression::Zstd,
    });
    codec
}

fn date() -> impl Strategy<Value = Date> {
    (0u16..=9999, 0u8..=12, 0u8..=31).prop_map(|(year, month, day)| Date { year, month, day })
}

fn value_for(t: WireType) -> BoxedStrategy<Value> {
    let v = match t {
        WireType::Int8 => any::<i8>().prop_map(|x| Value::Int(x.into())).boxed(),
        WireType::Int16 => any::<i16>().prop_map(|x| Value::Int(x.into())).boxed(),
        WireType::Int32 => any::<i32>().prop_map(|x| Value::Int(x.into())).boxed(),
        WireType::Int64 => any::<i64>().prop_map(Value::Int).boxed(),
        WireType::UInt8 => any::<u8>().prop_map(|x| Value::UInt(x.into())).boxed(),
        WireType::UInt16 => any::<u16>().prop_map(|x| Value::UInt(x.into())).boxed(),
        WireType::UInt32 => any::<u32>().prop_map(|x| Value::UInt(x.into())).boxed(),
        WireType::UInt64 => any::<u64>().prop_map(Value::UInt).boxed(),
        // Finite values only: NaN != NaN would fail the comparison, not the
        // codec (bits round-trip either way).
        WireType::Float32 => (-1e30f32..1e30).prop_map(Value::Float32).boxed(),
        WireType::Float64 => (-1e300f64..1e300).prop_map(Value::Float64).boxed(),
        WireType::Decimal => any::<i128>()
            .prop_map(|x| Value::Decimal(Decimal::from_i128(x)))
            .boxed(),
        WireType::Date => date().prop_map(Value::Date).boxed(),
        WireType::Time => (
            any::<bool>(),
            0u32..35,
            0u8..24,
            0u8..60,
            0u8..60,
            0u32..1_000_000,
        )
            .prop_map(|(negative, days, hour, minute, second, micros)| {
                Value::Time(Time {
                    negative,
                    days,
                    hour,
                    minute,
                    second,
                    micros,
                })
            })
            .boxed(),
        WireType::DateTime | WireType::Timestamp => {
            (date(), 0u8..24, 0u8..60, 0u8..60, 0u32..1_000_000)
                .prop_map(|(date, hour, minute, second, micros)| {
                    Value::DateTime(DateTime {
                        date,
                        hour,
                        minute,
                        second,
                        micros,
                    })
                })
                .boxed()
        }
        WireType::Year => any::<u16>().prop_map(Value::Year).boxed(),
        WireType::String | WireType::Json => ".{0,40}".prop_map(Value::Text).boxed(),
        WireType::Bytes | WireType::Bit | WireType::Geometry | WireType::Document => {
            proptest::collection::vec(any::<u8>(), 0..64)
                .prop_map(|b| Value::Bytes(Bytes::from(b)))
                .boxed()
        }
        WireType::Vector => proptest::collection::vec(-1e6f32..1e6, 0..16)
            .prop_map(Value::Vector)
            .boxed(),
    };
    prop_oneof![1 => Just(Value::Null), 4 => v].boxed()
}

fn table() -> impl Strategy<Value = (Vec<WireType>, Vec<Vec<Value>>)> {
    proptest::collection::vec(wire_type(), 0..12).prop_flat_map(|types| {
        let row: Vec<_> = types.iter().map(|t| value_for(*t)).collect();
        let max_rows = if types.is_empty() { 1 } else { 20 };
        (Just(types), proptest::collection::vec(row, 0..=max_rows))
    })
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]

    #[test]
    fn random_bytes_never_panic_the_frame_codec(
        bytes in proptest::collection::vec(any::<u8>(), 0..2048),
        c in any::<u8>(),
    ) {
        let codec = codec(c, 4096);
        let mut buf = BytesMut::from(&bytes[..]);
        // Read frames until the bytes run out or turn out invalid.
        while let Ok(Some(_)) = codec.decode(&mut buf) {}
    }

    #[test]
    fn random_bytes_never_panic_the_row_decoder(
        types in proptest::collection::vec(wire_type(), 0..10),
        bytes in proptest::collection::vec(any::<u8>(), 0..512),
    ) {
        let _ = decode_batch(&types, &bytes);
    }

    #[test]
    fn frames_round_trip(
        kind in prop_oneof![(1u8..=17), (128u8..=255)],
        last in any::<bool>(),
        channel in any::<u16>(),
        request in any::<u32>(),
        body in proptest::collection::vec(0u8..4, 0..5000),
        c in any::<u8>(),
    ) {
        let codec = codec(c, 1 << 20);
        let mut f = Frame::new(Kind::from_u8(kind).unwrap(), channel, request, body);
        f.last = last;
        let mut buf = BytesMut::new();
        codec.encode(&f, &mut buf).unwrap();
        prop_assert_eq!(codec.decode(&mut buf).unwrap(), Some(f));
        prop_assert!(buf.is_empty());
    }

    #[test]
    fn rows_round_trip((types, rows) in table()) {
        let mut enc = RowEncoder::new(types.clone());
        for r in &rows {
            enc.push(r).unwrap();
        }
        let batch = enc.finish();
        prop_assert_eq!(decode_batch(&types, &batch).unwrap(), rows);
    }

    #[test]
    fn decimal_text_round_trips(x in any::<i128>(), scale in 0u8..=30) {
        let d = Decimal::from_i128(x);
        let text = d.to_text(scale);
        prop_assert_eq!(Decimal::parse(&text, scale).unwrap(), d);
    }
}
