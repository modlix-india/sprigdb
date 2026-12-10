package io.sprigdb.jdbc;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/** The protobuf wire format, by hand: the driver needs no protobuf library. */
final class Proto {
    private Proto() {}

    /** Writes one message. */
    static final class Writer {
        private final ByteArrayOutputStream out = new ByteArrayOutputStream();

        void varint(long v) {
            while ((v & ~0x7FL) != 0) {
                out.write((int) ((v & 0x7F) | 0x80));
                v >>>= 7;
            }
            out.write((int) v);
        }

        void tag(int field, int wire) {
            varint(((long) field << 3) | wire);
        }

        Writer uint(int field, long v) {
            if (v != 0) {
                tag(field, 0);
                varint(v);
            }
            return this;
        }

        Writer bool(int field, boolean v) {
            return uint(field, v ? 1 : 0);
        }

        Writer bytes(int field, byte[] v) {
            if (v != null && v.length > 0) {
                message(field, v);
            }
            return this;
        }

        Writer str(int field, String v) {
            return v == null ? this : bytes(field, v.getBytes(StandardCharsets.UTF_8));
        }

        /** A nested message (or a oneof's string), written even when empty. */
        Writer message(int field, byte[] v) {
            tag(field, 2);
            varint(v.length);
            out.write(v, 0, v.length);
            return this;
        }

        Writer packed(int field, long[] vs) {
            if (vs == null || vs.length == 0) {
                return this;
            }
            Writer p = new Writer();
            for (long v : vs) {
                p.varint(v);
            }
            return bytes(field, p.toBytes());
        }

        byte[] toBytes() {
            return out.toByteArray();
        }
    }

    /** One decoded field. */
    static final class Field {
        final int num;
        final int wire;
        final long u;
        final byte[] bytes;

        Field(int num, int wire, long u, byte[] bytes) {
            this.num = num;
            this.wire = wire;
            this.u = u;
            this.bytes = bytes;
        }

        String str() {
            return new String(bytes, StandardCharsets.UTF_8);
        }
    }

    static List<Field> fields(byte[] b) {
        List<Field> out = new ArrayList<>();
        int[] pos = {0};
        while (pos[0] < b.length) {
            long key = readVarint(b, pos);
            int num = (int) (key >>> 3);
            int wire = (int) (key & 7);
            switch (wire) {
                case 0 -> out.add(new Field(num, wire, readVarint(b, pos), null));
                case 1 -> {
                    long v = 0;
                    for (int i = 7; i >= 0; i--) {
                        v = (v << 8) | (b[pos[0] + i] & 0xFF);
                    }
                    pos[0] += 8;
                    out.add(new Field(num, wire, v, null));
                }
                case 2 -> {
                    int len = (int) readVarint(b, pos);
                    if (len < 0 || pos[0] + len > b.length) {
                        throw new IllegalArgumentException("a truncated protobuf message");
                    }
                    byte[] v = new byte[len];
                    System.arraycopy(b, pos[0], v, 0, len);
                    pos[0] += len;
                    out.add(new Field(num, wire, 0, v));
                }
                case 5 -> {
                    long v = (b[pos[0]] & 0xFFL) | (b[pos[0] + 1] & 0xFFL) << 8 | (b[pos[0] + 2] & 0xFFL) << 16
                            | (b[pos[0] + 3] & 0xFFL) << 24;
                    pos[0] += 4;
                    out.add(new Field(num, wire, v, null));
                }
                default -> throw new IllegalArgumentException("an unknown protobuf wire type " + wire);
            }
        }
        return out;
    }

    static long readVarint(byte[] b, int[] pos) {
        long v = 0;
        for (int shift = 0; shift < 70; shift += 7) {
            if (pos[0] >= b.length) {
                throw new IllegalArgumentException("a truncated varint");
            }
            int x = b[pos[0]++] & 0xFF;
            v |= (long) (x & 0x7F) << shift;
            if ((x & 0x80) == 0) {
                return v;
            }
        }
        throw new IllegalArgumentException("a varint over 10 bytes");
    }
}
