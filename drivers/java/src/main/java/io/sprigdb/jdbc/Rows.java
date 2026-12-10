package io.sprigdb.jdbc;

import java.io.ByteArrayOutputStream;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;

/** Row format v1: RowBatch bodies and statement parameters. */
final class Rows {
    private Rows() {}

    // The wire types (ColumnType).
    static final int INT8 = 1, INT16 = 2, INT32 = 3, INT64 = 4, UINT8 = 5, UINT16 = 6, UINT32 = 7, UINT64 = 8,
            FLOAT32 = 9, FLOAT64 = 10, DECIMAL = 11, DATE = 12, TIME = 13, DATETIME = 14, TIMESTAMP = 15, YEAR = 16,
            STRING = 17, BYTES = 18, JSON = 19, BIT = 20, DOCUMENT = 21, VECTOR = 22, GEOMETRY = 23;

    static final String[] NAMES = {"", "Int8", "Int16", "Int32", "Int64", "UInt8", "UInt16", "UInt32", "UInt64",
        "Float32", "Float64", "Decimal", "Date", "Time", "DateTime", "Timestamp", "Year", "String", "Bytes", "Json",
        "Bit", "Document", "Vector", "Geometry"};

    /** A TIME: a signed span up to 838:59:59, kept exact. */
    record TimeValue(boolean negative, long days, int hour, int minute, int second, int micros) {
        long totalSeconds() {
            return days * 86400 + hour * 3600L + minute * 60L + second;
        }

        String text(int scale) {
            return (negative ? "-" : "") + String.format("%02d:%02d:%02d", days * 24 + hour, minute, second)
                    + fraction(micros, scale);
        }
    }

    static String fraction(int micros, int scale) {
        if (scale <= 0) {
            return "";
        }
        return "." + String.format("%06d", micros).substring(0, Math.min(scale, 6));
    }

    private static final class Reader {
        final ByteBuffer b;

        Reader(byte[] body) {
            b = ByteBuffer.wrap(body).order(ByteOrder.LITTLE_ENDIAN);
        }

        long varint() {
            long v = 0;
            for (int shift = 0; shift < 70; shift += 7) {
                int x = b.get() & 0xFF;
                v |= (long) (x & 0x7F) << shift;
                if ((x & 0x80) == 0) {
                    return v;
                }
            }
            throw new IllegalArgumentException("a varint over 10 bytes");
        }

        byte[] take(int n) {
            byte[] v = new byte[n];
            b.get(v);
            return v;
        }

        LocalDate date() {
            int y = b.getShort() & 0xFFFF;
            int m = b.get() & 0xFF;
            int d = b.get() & 0xFF;
            return m == 0 || d == 0 ? null : LocalDate.of(y, m, d);
        }

        /**
         * One non-NULL value: Long, BigInteger (a UINT64 past Long), Float, Double, BigDecimal, LocalDate,
         * TimeValue, LocalDateTime, Integer (YEAR), String, byte[] or float[].
         */
        Object value(Column c) {
            switch (c.type) {
                case INT8: return (long) b.get();
                case INT16: return (long) b.getShort();
                case INT32: return (long) b.getInt();
                case INT64: return b.getLong();
                case UINT8: return (long) (b.get() & 0xFF);
                case UINT16: return (long) (b.getShort() & 0xFFFF);
                case UINT32: return b.getInt() & 0xFFFFFFFFL;
                case UINT64: {
                    long v = b.getLong();
                    return v >= 0 ? (Object) v : new BigInteger(Long.toUnsignedString(v));
                }
                case FLOAT32: return b.getFloat();
                case FLOAT64: return b.getDouble();
                case DECIMAL: {
                    int h = b.get() & 0xFF;
                    byte[] le = take(h & 0x7F);
                    byte[] be = new byte[le.length + 1];
                    for (int i = 0; i < le.length; i++) {
                        be[be.length - 1 - i] = le[i];
                    }
                    BigInteger mag = new BigInteger(be);
                    return new BigDecimal((h & 0x80) != 0 ? mag.negate() : mag, c.scale);
                }
                case DATE: return date();
                case TIME: {
                    boolean neg = b.get() != 0;
                    long days = b.getInt() & 0xFFFFFFFFL;
                    int h = b.get(), m = b.get(), s = b.get();
                    return new TimeValue(neg, days, h, m, s, b.getInt());
                }
                case DATETIME:
                case TIMESTAMP: {
                    LocalDate d = date();
                    int h = b.get(), m = b.get(), s = b.get();
                    int us = b.getInt();
                    return d == null ? null : LocalDateTime.of(d.getYear(), d.getMonthValue(), d.getDayOfMonth(), h, m, s, us * 1000);
                }
                case YEAR: return b.getShort() & 0xFFFF;
                case STRING:
                case JSON: return new String(take((int) varint()), StandardCharsets.UTF_8);
                case BYTES:
                case BIT:
                case DOCUMENT:
                case GEOMETRY: return take((int) varint());
                case VECTOR: {
                    int n = (int) varint();
                    float[] v = new float[n];
                    for (int i = 0; i < n; i++) {
                        v[i] = b.getFloat();
                    }
                    return v;
                }
                default: throw new IllegalArgumentException("unknown column type " + c.type);
            }
        }
    }

    static List<Object[]> decode(List<Column> cols, byte[] body) {
        Reader r = new Reader(body);
        long n = r.varint();
        List<Object[]> rows = new ArrayList<>((int) Math.min(n, 4096));
        int nb = (cols.size() + 7) / 8;
        for (long i = 0; i < n; i++) {
            byte[] bitmap = r.take(nb);
            Object[] row = new Object[cols.size()];
            for (int c = 0; c < row.length; c++) {
                if ((bitmap[c / 8] & (1 << (c % 8))) == 0) {
                    row[c] = r.value(cols.get(c));
                }
            }
            rows.add(row);
        }
        return rows;
    }

    /** The parameter types and their one row: see {@link #typeOf}. */
    static final class Params {
        final long[] types;
        final byte[] body;

        Params(long[] types, byte[] body) {
            this.types = types;
            this.body = body;
        }
    }

    private static void varint(ByteArrayOutputStream o, long v) {
        while ((v & ~0x7FL) != 0) {
            o.write((int) ((v & 0x7F) | 0x80));
            v >>>= 7;
        }
        o.write((int) v);
    }

    private static void le(ByteArrayOutputStream o, long v, int n) {
        for (int i = 0; i < n; i++) {
            o.write((int) (v >>> (8 * i)));
        }
    }

    /**
     * Encodes parameters: Long/Integer/Short/Byte/Boolean as INT64, BigInteger as UINT64 (text when negative or past 64 bits), Double
     * and Float as FLOAT64, byte[] as BYTES, null and String as STRING, anything else as its text.
     */
    static Params encode(Object[] vals) {
        long[] types = new long[vals.length];
        byte[] bitmap = new byte[(vals.length + 7) / 8];
        ByteArrayOutputStream data = new ByteArrayOutputStream();
        for (int i = 0; i < vals.length; i++) {
            Object v = vals[i];
            if (v == null) {
                types[i] = STRING;
                bitmap[i / 8] |= (byte) (1 << (i % 8));
            } else if (v instanceof Long || v instanceof Integer || v instanceof Short || v instanceof Byte) {
                types[i] = INT64;
                le(data, ((Number) v).longValue(), 8);
            } else if (v instanceof Boolean x) {
                types[i] = INT64;
                le(data, x ? 1 : 0, 8);
            } else if (v instanceof BigInteger x && x.signum() >= 0 && x.bitLength() <= 64) {
                types[i] = UINT64;
                le(data, x.longValue(), 8);
            } else if (v instanceof Double || v instanceof Float) {
                types[i] = FLOAT64;
                le(data, Double.doubleToRawLongBits(((Number) v).doubleValue()), 8);
            } else if (v instanceof byte[] x) {
                types[i] = BYTES;
                varint(data, x.length);
                data.write(x, 0, x.length);
            } else {
                String s = v instanceof BigDecimal d ? d.toPlainString() : v.toString();
                byte[] t = s.getBytes(StandardCharsets.UTF_8);
                types[i] = STRING;
                varint(data, t.length);
                data.write(t, 0, t.length);
            }
        }
        ByteArrayOutputStream o = new ByteArrayOutputStream();
        varint(o, 1);
        o.write(bitmap, 0, bitmap.length);
        byte[] d = data.toByteArray();
        o.write(d, 0, d.length);
        return new Params(types, o.toByteArray());
    }

    /** A value as the conformance suite writes it (its README, "Values"). */
    static Object canonical(Object v, Column c) {
        if (v == null) {
            return null;
        }
        if (v instanceof Float f) {
            return String.format("f32:%08x", Float.floatToRawIntBits(f));
        }
        if (v instanceof Double d) {
            return String.format("f64:%016x", Double.doubleToRawLongBits(d));
        }
        if (c.type == YEAR) {
            return String.format("%04d", (Integer) v);
        }
        if (v instanceof BigDecimal d) {
            return d.setScale(c.scale).toPlainString();
        }
        if (v instanceof LocalDate d) {
            return String.format("%04d-%02d-%02d", d.getYear(), d.getMonthValue(), d.getDayOfMonth());
        }
        if (v instanceof LocalDateTime t) {
            return String.format("%04d-%02d-%02d %02d:%02d:%02d", t.getYear(), t.getMonthValue(), t.getDayOfMonth(),
                    t.getHour(), t.getMinute(), t.getSecond()) + fraction(t.getNano() / 1000, c.scale);
        }
        if (v instanceof TimeValue t) {
            return t.text(c.scale);
        }
        if (v instanceof byte[] b) {
            return "0x" + HexFormat.of().formatHex(b);
        }
        if (v instanceof float[] f) {
            List<Object> out = new ArrayList<>();
            for (float x : f) {
                out.add(String.format("f32:%08x", Float.floatToRawIntBits(x)));
            }
            return out;
        }
        return v.toString();
    }
}
