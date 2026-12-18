use super::*;

const ALL: [WireType; 23] = [
    WireType::Int8,
    WireType::Int16,
    WireType::Int32,
    WireType::Int64,
    WireType::UInt8,
    WireType::UInt16,
    WireType::UInt32,
    WireType::UInt64,
    WireType::Float32,
    WireType::Float64,
    WireType::Decimal,
    WireType::Date,
    WireType::Time,
    WireType::DateTime,
    WireType::Timestamp,
    WireType::Year,
    WireType::String,
    WireType::Bytes,
    WireType::Json,
    WireType::Bit,
    WireType::Document,
    WireType::Vector,
    WireType::Geometry,
];

fn sample(t: WireType) -> Value {
    let dt = DateTime {
        date: Date {
            year: 2026,
            month: 12,
            day: 4,
        },
        hour: 18,
        minute: 45,
        second: 7,
        micros: 123_456,
    };
    match t {
        WireType::Int8 => Value::Int(-128),
        WireType::Int16 => Value::Int(-32768),
        WireType::Int32 => Value::Int(i64::from(i32::MIN)),
        WireType::Int64 => Value::Int(i64::MIN),
        WireType::UInt8 => Value::UInt(255),
        WireType::UInt16 => Value::UInt(65535),
        WireType::UInt32 => Value::UInt(u64::from(u32::MAX)),
        WireType::UInt64 => Value::UInt(u64::MAX),
        WireType::Float32 => Value::Float32(1.5),
        WireType::Float64 => Value::Float64(-2.25e300),
        WireType::Decimal => Value::Decimal(Decimal::parse("-12345.678", 3).unwrap()),
        WireType::Date => Value::Date(Date::default()),
        WireType::Time => Value::Time(Time {
            negative: true,
            days: 34,
            hour: 22,
            minute: 59,
            second: 59,
            micros: 0,
        }),
        WireType::DateTime | WireType::Timestamp => Value::DateTime(dt),
        WireType::Year => Value::Year(2155),
        WireType::String => Value::Text("héllo, wörld".into()),
        WireType::Json => Value::Text(r#"{"a":[1,2]}"#.into()),
        WireType::Bytes | WireType::Bit | WireType::Geometry | WireType::Document => {
            Value::Bytes(Bytes::from_static(b"\x00\x01\xfe\xff"))
        }
        WireType::Vector => Value::Vector(vec![0.0, -1.0, 3.25]),
    }
}

fn roundtrip(types: &[WireType], rows: &[Vec<Value>]) -> Vec<Vec<Value>> {
    let mut enc = RowEncoder::new(types.to_vec());
    for r in rows {
        enc.push(r).unwrap();
    }
    assert_eq!(enc.rows(), u64::try_from(rows.len()).unwrap());
    let batch = enc.finish();
    assert!(enc.is_empty(), "finish resets the encoder");
    decode_batch(types, &batch).unwrap()
}

#[test]
fn every_type_round_trips() {
    for t in ALL {
        let rows = vec![vec![sample(t)], vec![Value::Null]];
        assert_eq!(roundtrip(&[t], &rows), rows, "{t:?}");
        assert_eq!(WireType::from_u8(t.as_u8()).unwrap(), t);
    }
}

#[test]
fn a_wide_row_with_mixed_nulls_round_trips() {
    // 23 columns: a bitmap of 3 bytes with spare bits in the last.
    let row: Vec<Value> = ALL.iter().map(|t| sample(*t)).collect();
    let nulls: Vec<Value> = ALL
        .iter()
        .enumerate()
        .map(|(i, t)| if i % 3 == 0 { Value::Null } else { sample(*t) })
        .collect();
    let rows = vec![row, nulls, vec![Value::Null; ALL.len()]];
    assert_eq!(roundtrip(&ALL, &rows), rows);
}

#[test]
fn layout_of_a_small_batch() {
    let mut enc = RowEncoder::new(vec![WireType::Int32, WireType::String]);
    enc.push(&[Value::Int(1), Value::Text("ab".into())])
        .unwrap();
    enc.push(&[Value::Null, Value::Text(String::new())])
        .unwrap();
    assert_eq!(
        enc.finish().as_ref(),
        [
            2, // rows
            0b00, 1, 0, 0, 0, 2, b'a', b'b', // row 1
            0b01, 0, // row 2: column 0 NULL, empty string
        ]
    );
}

#[test]
fn out_of_range_integers_are_refused_and_leave_the_batch_unchanged() {
    let mut enc = RowEncoder::new(vec![WireType::Int8, WireType::UInt16]);
    enc.push(&[Value::Int(1), Value::UInt(2)]).unwrap();
    let before = enc.len();
    assert!(enc.push(&[Value::Int(1), Value::UInt(70_000)]).is_err());
    assert!(enc.push(&[Value::Int(128), Value::UInt(1)]).is_err());
    assert!(
        enc.push(&[Value::UInt(1), Value::UInt(1)]).is_err(),
        "wrong variant"
    );
    assert!(enc.push(&[Value::Int(1)]).is_err(), "too few values");
    assert_eq!(enc.len(), before);
    assert_eq!(enc.rows(), 1);
    assert_eq!(
        decode_batch(&[WireType::Int8, WireType::UInt16], &enc.finish())
            .unwrap()
            .len(),
        1
    );
}

#[test]
fn decimals() {
    let cases = [
        ("0", 0, "0"),
        ("0.00", 2, "0.00"),
        ("-0.00", 2, "0.00"),
        ("1.5", 2, "1.50"),
        ("-12345.678", 3, "-12345.678"),
        (".5", 1, "0.5"),
        ("+7", 0, "7"),
        (
            "123456789012345678901234567890.123456789012345678901234567890",
            30,
            "123456789012345678901234567890.123456789012345678901234567890",
        ),
    ];
    for (text, scale, want) in cases {
        let d = Decimal::parse(text, scale).unwrap();
        assert_eq!(d.to_text(scale), want, "{text}");
        let rows = vec![vec![Value::Decimal(d)]];
        assert_eq!(roundtrip(&[WireType::Decimal], &rows), rows, "{text}");
    }
    // 65 digits fit; 66 don't.
    let nines = "9".repeat(65);
    let d = Decimal::parse(&nines, 0).unwrap();
    assert!(d.magnitude.len() <= MAX_DECIMAL_BYTES);
    assert_eq!(d.to_text(0), nines);
    assert!(Decimal::parse(&"9".repeat(66), 0).is_err());
    for bad in ["", "-", ".", "1.2.3", "1e5", "12a", "1.234"] {
        assert!(Decimal::parse(bad, 2).is_err(), "{bad:?}");
    }
    assert_eq!(Decimal::from_i128(-1050).to_text(2), "-10.50");
    assert_eq!(Decimal::parse("-10.50", 2).unwrap().to_i128(), Some(-1050));
    assert_eq!(Decimal::from_i128(0), Decimal::default());
}

#[test]
fn malformed_batches_are_refused() {
    let t = [WireType::Int32, WireType::String];
    let mut enc = RowEncoder::new(t.to_vec());
    enc.push(&[Value::Int(5), Value::Text("abc".into())])
        .unwrap();
    let good = enc.finish();
    // Truncated anywhere.
    for n in 0..good.len() {
        assert!(decode_batch(&t, &good[..n]).is_err(), "cut at {n}");
    }
    // Bytes left over.
    let mut long = good.to_vec();
    long.push(0);
    assert!(decode_batch(&t, &long).is_err());
    // A NULL bit past the last column.
    let mut b = good.to_vec();
    b[1] = 0b100;
    assert!(decode_batch(&t, &b).is_err());
    // Text that isn't UTF-8.
    let bad = [1u8, 0, 2, 0xc3, 0x28];
    assert!(decode_batch(&[WireType::String], &bad).is_err());
    // A row count far beyond the bytes: refused without allocating it.
    let mut huge = Vec::new();
    huge.extend_from_slice(&[0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01]);
    huge.push(0);
    assert!(decode_batch(&t, &huge).is_err());
    // Rows of no columns: one is fine, more are refused.
    assert_eq!(decode_batch(&[], &[1]).unwrap(), vec![Vec::<Value>::new()]);
    assert!(decode_batch(&[], &[2]).is_err());
    // A varint over 64 bits.
    assert!(decode_batch(&t, &[0xff; 11]).is_err());
    // A decimal with a high zero byte, or over 28 bytes.
    assert!(decode_batch(&[WireType::Decimal], &[1, 0, 2, 5, 0]).is_err());
    assert!(decode_batch(&[WireType::Decimal], &[1, 0, 29]).is_err());
    // A vector whose count overflows.
    let mut v = vec![1u8, 0];
    v.extend_from_slice(&[0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01]);
    assert!(decode_batch(&[WireType::Vector], &v).is_err());
}

#[test]
fn varints() {
    for v in [
        0u64,
        1,
        127,
        128,
        300,
        16_383,
        16_384,
        u64::from(u32::MAX),
        u64::MAX,
    ] {
        let mut b = BytesMut::new();
        put_varint(&mut b, v);
        let mut s: &[u8] = &b;
        assert_eq!(get_varint(&mut s).unwrap(), v);
        assert!(s.is_empty());
    }
}

/// Writes `row` value by value, text and bytes through their own calls.
fn write_row(enc: &mut RowEncoder, row: &[Value]) -> Result<(), ProtocolError> {
    let mut w = enc.row();
    for v in row {
        match v {
            Value::Text(s) => w.text(s)?,
            Value::Bytes(b) => w.bytes(b)?,
            Value::Null => w.null()?,
            v => w.value(v)?,
        }
    }
    w.finish()
}

#[test]
fn rows_written_value_by_value_match_push_byte_for_byte() {
    let full: Vec<Value> = ALL.iter().map(|t| sample(*t)).collect();
    let nulls: Vec<Value> = ALL
        .iter()
        .enumerate()
        .map(|(i, t)| if i % 3 == 1 { Value::Null } else { sample(*t) })
        .collect();
    let rows = [full, nulls, vec![Value::Null; ALL.len()]];
    let mut pushed = RowEncoder::new(ALL.to_vec());
    let mut written = RowEncoder::new(ALL.to_vec());
    for r in &rows {
        pushed.push(r).unwrap();
        write_row(&mut written, r).unwrap();
        assert_eq!(written.len(), pushed.len());
    }
    assert_eq!(written.rows(), 3);
    assert_eq!(written.finish(), pushed.finish());
    // Each type alone, and through `value` for text and bytes too.
    for t in ALL {
        let mut a = RowEncoder::new(vec![t]);
        let mut b = RowEncoder::new(vec![t]);
        a.push(&[sample(t)]).unwrap();
        let mut w = b.row();
        w.value(&sample(t)).unwrap();
        w.finish().unwrap();
        assert_eq!(a.finish(), b.finish(), "{t:?}");
    }
}

#[test]
fn a_refused_or_short_row_written_value_by_value_leaves_the_batch_unchanged() {
    let types = vec![WireType::Int8, WireType::String, WireType::Bytes];
    let mut enc = RowEncoder::new(types.clone());
    write_row(
        &mut enc,
        &[Value::Int(1), Value::Text("a".into()), Value::Null],
    )
    .unwrap();
    let before = enc.len();
    // Out of range, the wrong type, text for bytes, bytes for text.
    for bad in [
        vec![Value::Int(128), Value::Null, Value::Null],
        vec![Value::UInt(1), Value::Null, Value::Null],
        vec![Value::Int(1), Value::Null, Value::Text("x".into())],
        vec![
            Value::Int(1),
            Value::Bytes(Bytes::from_static(b"x")),
            Value::Null,
        ],
        vec![Value::Int(1), Value::Null],
        vec![Value::Int(1), Value::Null, Value::Null, Value::Null],
    ] {
        assert!(write_row(&mut enc, &bad).is_err(), "{bad:?}");
        assert_eq!(enc.len(), before, "{bad:?}");
    }
    // A writer dropped part way leaves nothing either.
    {
        let mut w = enc.row();
        w.value(&Value::Int(2)).unwrap();
    }
    assert_eq!((enc.len(), enc.rows()), (before, 1));
    assert_eq!(
        decode_batch(&types, &enc.finish()).unwrap(),
        vec![vec![Value::Int(1), Value::Text("a".into()), Value::Null]]
    );
}
