use super::*;
use crate::messages::{Hello, Request, SqlRequest, request, sql_request};

fn roundtrip(codec: &FrameCodec, frame: &Frame) -> Frame {
    let mut buf = BytesMut::new();
    codec.encode(frame, &mut buf).unwrap();
    let got = codec.decode(&mut buf).unwrap().expect("a whole frame");
    assert!(buf.is_empty(), "nothing left over");
    got
}

#[test]
fn preface() {
    check_preface(&PREFACE).unwrap();
    assert_eq!(check_preface(b"GET / HT"), Err(ProtocolError::BadPreface));
    assert_eq!(
        check_preface(b"SPRIG\0\x02\x00"),
        Err(ProtocolError::UnsupportedFamily(2))
    );
    // The reserved byte is ignored, for later use.
    check_preface(b"SPRIG\0\x01\x07").unwrap();
}

#[test]
fn header_layout_is_little_endian_and_12_bytes() {
    let h = Header {
        length: 0x0102_0304,
        kind: Kind::RowBatch,
        flags: FLAG_LAST,
        channel: 0x0506,
        request: 0x0708_090a,
    };
    let mut b = Vec::new();
    h.encode(&mut b);
    assert_eq!(
        b,
        [
            0x04, 0x03, 0x02, 0x01, 9, 0b10, 0x06, 0x05, 0x0a, 0x09, 0x08, 0x07
        ]
    );
    let arr: [u8; HEADER_LEN] = b.try_into().unwrap();
    assert_eq!(Header::decode(&arr).unwrap(), h);
}

#[test]
fn every_kind_round_trips() {
    for b in 0..=u8::MAX {
        match Kind::from_u8(b) {
            Ok(k) => assert_eq!(k.as_u8(), b),
            Err(e) => {
                assert!(b == 0 || (18..128).contains(&b), "{b}");
                assert_eq!(e, ProtocolError::UnknownKind(b));
            }
        }
    }
    assert_eq!(Kind::from_u8(200).unwrap(), Kind::Optional(200));
}

#[test]
fn unknown_flags_are_refused() {
    let mut b = [0u8; HEADER_LEN];
    b[4] = Kind::Ping.as_u8();
    b[5] = 0b100;
    assert_eq!(Header::decode(&b), Err(ProtocolError::UnknownFlags(0b100)));
}

#[test]
fn message_frames_round_trip() {
    let codec = FrameCodec::default();
    let req = Request {
        body: Some(request::Body::Sql(SqlRequest {
            op: Some(sql_request::Op::Query("SELECT 1".into())),
            ..SqlRequest::default()
        })),
        deadline_ms: 500,
        ..Request::default()
    };
    let f = Frame::message(Kind::Request, 3, 77, &req);
    let got = roundtrip(&codec, &f);
    assert_eq!(got, f);
    assert_eq!(got.decode::<Request>().unwrap(), req);
}

#[test]
fn last_flag_survives() {
    let codec = FrameCodec::default();
    let f = Frame::new(Kind::Done, 1, 2, Bytes::new()).last();
    assert!(roundtrip(&codec, &f).last);
}

#[test]
fn partial_input_waits_for_more() {
    let codec = FrameCodec::default();
    let f = Frame::new(Kind::RowBatch, 1, 9, vec![7u8; 300]);
    let mut whole = BytesMut::new();
    codec.encode(&f, &mut whole).unwrap();
    let mut buf = BytesMut::new();
    for (i, byte) in whole.iter().enumerate() {
        buf.put_u8(*byte);
        let got = codec.decode(&mut buf).unwrap();
        if i + 1 < whole.len() {
            assert!(got.is_none(), "frame early at byte {i}");
        } else {
            assert_eq!(got.unwrap(), f);
        }
    }
}

#[test]
fn two_frames_in_one_read() {
    let codec = FrameCodec::default();
    let a = Frame::new(Kind::Ping, 0, 1, vec![1, 2, 3]);
    let b = Frame::new(Kind::Pong, 0, 2, vec![4]);
    let mut buf = BytesMut::new();
    codec.encode(&a, &mut buf).unwrap();
    codec.encode(&b, &mut buf).unwrap();
    assert_eq!(codec.decode(&mut buf).unwrap().unwrap(), a);
    assert_eq!(codec.decode(&mut buf).unwrap().unwrap(), b);
    assert!(codec.decode(&mut buf).unwrap().is_none());
}

#[test]
fn over_limit_is_refused_before_the_body_arrives() {
    let codec = FrameCodec::new(1000);
    let mut buf = BytesMut::new();
    Header {
        length: 1001,
        kind: Kind::Request,
        flags: 0,
        channel: 1,
        request: 1,
    }
    .encode(&mut buf);
    assert_eq!(
        codec.decode(&mut buf),
        Err(ProtocolError::FrameTooLarge {
            len: 1001,
            max: 1000
        })
    );
    let big = Frame::new(Kind::RowBatch, 1, 1, vec![0u8; 1001]);
    assert!(matches!(
        codec.encode(&big, &mut BytesMut::new()),
        Err(ProtocolError::FrameTooLarge { .. })
    ));
}

fn text_body(n: usize) -> Vec<u8> {
    b"SprigDB native protocol row data, "
        .iter()
        .copied()
        .cycle()
        .take(n)
        .collect()
}

#[test]
fn compression_round_trips_and_shrinks() {
    for c in [Compression::Lz4, Compression::Zstd] {
        let mut codec = FrameCodec::default();
        codec.set_compression(c);
        let f = Frame::new(Kind::RowBatch, 2, 5, text_body(64 * 1024));
        let mut buf = BytesMut::new();
        codec.encode(&f, &mut buf).unwrap();
        assert!(buf.len() < 16 * 1024, "{c:?}: {} bytes", buf.len());
        assert_eq!(buf[5] & FLAG_COMPRESSED, FLAG_COMPRESSED);
        assert_eq!(codec.decode(&mut buf).unwrap().unwrap(), f);
    }
}

#[test]
fn small_or_incompressible_bodies_stay_plain() {
    let mut codec = FrameCodec::default();
    codec.set_compression(Compression::Zstd);
    let small = Frame::new(Kind::RowBatch, 1, 1, text_body(COMPRESS_MIN_BYTES - 1));
    let mut buf = BytesMut::new();
    codec.encode(&small, &mut buf).unwrap();
    assert_eq!(buf[5] & FLAG_COMPRESSED, 0);
    // A pseudo-random body doesn't shrink.
    let mut x: u32 = 0x1234_5678;
    let noise: Vec<u8> = (0..4096)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 17;
            x ^= x << 5;
            x.to_le_bytes()[0]
        })
        .collect();
    let mut buf = BytesMut::new();
    codec
        .encode(&Frame::new(Kind::RowBatch, 1, 1, noise), &mut buf)
        .unwrap();
    assert_eq!(buf[5] & FLAG_COMPRESSED, 0);
}

#[test]
fn compressed_frame_without_codec_is_refused() {
    let mut sender = FrameCodec::default();
    sender.set_compression(Compression::Lz4);
    let mut buf = BytesMut::new();
    sender
        .encode(&Frame::new(Kind::RowBatch, 1, 1, text_body(8192)), &mut buf)
        .unwrap();
    assert_eq!(
        FrameCodec::default().decode(&mut buf),
        Err(ProtocolError::UnexpectedCompression)
    );
}

#[test]
fn decompression_bomb_is_refused_by_its_prefix() {
    let mut codec = FrameCodec::new(4096);
    codec.set_compression(Compression::Zstd);
    let packed = zstd::bulk::compress(&vec![0u8; 1 << 20], 1).unwrap();
    let mut body = Vec::new();
    body.put_u32_le(1 << 20);
    body.extend_from_slice(&packed);
    let mut buf = BytesMut::new();
    Header {
        length: u32::try_from(body.len()).unwrap(),
        kind: Kind::RowBatch,
        flags: FLAG_COMPRESSED,
        channel: 1,
        request: 1,
    }
    .encode(&mut buf);
    buf.put_slice(&body);
    assert!(matches!(
        codec.decode(&mut buf),
        Err(ProtocolError::FrameTooLarge {
            len: 1_048_576,
            max: 4096
        })
    ));
}

#[test]
fn lying_length_prefix_is_refused() {
    for c in [Compression::Lz4, Compression::Zstd] {
        let mut codec = FrameCodec::default();
        codec.set_compression(c);
        let real = text_body(8192);
        let packed = match c {
            Compression::Lz4 => lz4_flex::block::compress(&real),
            _ => zstd::bulk::compress(&real, 1).unwrap(),
        };
        // Says 100 bytes; holds 8192.
        let mut body = Vec::new();
        body.put_u32_le(100);
        body.extend_from_slice(&packed);
        let mut buf = BytesMut::new();
        Header {
            length: u32::try_from(body.len()).unwrap(),
            kind: Kind::RowBatch,
            flags: FLAG_COMPRESSED,
            channel: 1,
            request: 1,
        }
        .encode(&mut buf);
        buf.put_slice(&body);
        assert!(
            matches!(
                codec.decode(&mut buf),
                Err(ProtocolError::BadCompression(_))
            ),
            "{c:?}"
        );
    }
}

#[test]
fn negotiation_takes_the_clients_first_allowed_codec() {
    let all = [Compression::Lz4, Compression::Zstd];
    let s = |v: &[&str]| v.iter().map(|x| (*x).to_owned()).collect::<Vec<_>>();
    assert_eq!(
        Compression::negotiate(&s(&["zstd", "lz4"]), &all),
        Compression::Zstd
    );
    assert_eq!(
        Compression::negotiate(&s(&["brotli", "lz4"]), &all),
        Compression::Lz4
    );
    assert_eq!(
        Compression::negotiate(&s(&["zstd"]), &[Compression::Lz4]),
        Compression::None
    );
    assert_eq!(Compression::negotiate(&[], &all), Compression::None);
}

#[test]
fn bad_message_body_names_its_kind() {
    let f = Frame::new(Kind::Hello, 0, 0, vec![0xff, 0xff, 0xff]);
    match f.decode::<Hello>() {
        Err(ProtocolError::BadMessage { kind, .. }) => assert_eq!(kind, "Hello"),
        other => panic!("{other:?}"),
    }
}
