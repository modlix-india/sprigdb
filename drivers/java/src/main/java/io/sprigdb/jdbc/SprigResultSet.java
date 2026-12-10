package io.sprigdb.jdbc;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.sql.Date;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.SQLWarning;
import java.sql.Statement;
import java.sql.Time;
import java.sql.Timestamp;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;

/** A JDBC result set over a result held in memory (the driver reads every batch). */
final class SprigResultSet extends BaseResultSet {
    private final SprigStatement stmt;
    final NativeSession.Result r;
    private int pos = -1;
    private boolean wasNull;
    private boolean closed;

    SprigResultSet(SprigStatement stmt, NativeSession.Result r) {
        this.stmt = stmt;
        this.r = r;
    }

    private Object raw(int i) throws SQLException {
        if (closed) {
            throw new SQLException("the result set is closed", "HY010");
        }
        if (pos < 0 || pos >= r.rows.size()) {
            throw new SQLException("no current row", "24000");
        }
        if (i < 1 || i > r.columns.size()) {
            throw new SQLException("column " + i + " of " + r.columns.size(), "07009");
        }
        Object v = r.rows.get(pos)[i - 1];
        wasNull = v == null;
        return v;
    }

    @Override
    public boolean next() {
        if (pos < r.rows.size()) {
            pos++;
        }
        return pos < r.rows.size();
    }

    @Override
    public void close() {
        closed = true;
    }

    @Override
    public boolean isClosed() {
        return closed;
    }

    @Override
    public boolean wasNull() {
        return wasNull;
    }

    @Override
    public int findColumn(String label) throws SQLException {
        for (int i = 0; i < r.columns.size(); i++) {
            if (r.columns.get(i).name.equalsIgnoreCase(label)) {
                return i + 1;
            }
        }
        throw new SQLException("no column " + label, "42S22");
    }

    @Override
    public Object getObject(int i) throws SQLException {
        Object v = raw(i);
        if (v instanceof LocalDate d) {
            return Date.valueOf(d);
        }
        if (v instanceof LocalDateTime t) {
            return Timestamp.valueOf(t);
        }
        if (v instanceof Rows.TimeValue t) {
            return t.text(r.columns.get(i - 1).scale);
        }
        if (v instanceof Long l) {
            int ty = r.columns.get(i - 1).type;
            if (ty == Rows.INT8 || ty == Rows.INT16 || ty == Rows.INT32 || ty == Rows.UINT8 || ty == Rows.UINT16) {
                return l.intValue();
            }
        }
        return v;
    }

    @Override
    public String getString(int i) throws SQLException {
        Object v = raw(i);
        if (v == null) {
            return null;
        }
        if (v instanceof byte[] b) {
            return new String(b, StandardCharsets.UTF_8);
        }
        if (v instanceof BigDecimal d) {
            return d.toPlainString();
        }
        Object c = Rows.canonical(v, r.columns.get(i - 1));
        if (v instanceof Float || v instanceof Double) {
            return v.toString();
        }
        return c instanceof String s ? s : v.toString();
    }

    private Number number(int i) throws SQLException {
        Object v = raw(i);
        if (v == null) {
            return 0;
        }
        if (v instanceof Number n) {
            return n;
        }
        if (v instanceof String s) {
            try {
                return new BigDecimal(s.trim());
            } catch (NumberFormatException e) {
                throw new SQLException("not a number: " + s, "22018");
            }
        }
        if (v instanceof Boolean b) {
            return b ? 1 : 0;
        }
        throw new SQLException("not a number: " + v.getClass().getSimpleName(), "22018");
    }

    @Override
    public boolean getBoolean(int i) throws SQLException {
        Object v = raw(i);
        if (v instanceof String s) {
            return s.equals("1") || s.equalsIgnoreCase("true");
        }
        return number(i).doubleValue() != 0;
    }

    @Override
    public byte getByte(int i) throws SQLException {
        return number(i).byteValue();
    }

    @Override
    public short getShort(int i) throws SQLException {
        return number(i).shortValue();
    }

    @Override
    public int getInt(int i) throws SQLException {
        return number(i).intValue();
    }

    @Override
    public long getLong(int i) throws SQLException {
        return number(i).longValue();
    }

    @Override
    public float getFloat(int i) throws SQLException {
        return number(i).floatValue();
    }

    @Override
    public double getDouble(int i) throws SQLException {
        return number(i).doubleValue();
    }

    @Override
    public BigDecimal getBigDecimal(int i) throws SQLException {
        Object v = raw(i);
        if (v == null) {
            return null;
        }
        if (v instanceof BigDecimal d) {
            return d;
        }
        if (v instanceof BigInteger b) {
            return new BigDecimal(b);
        }
        return new BigDecimal(number(i).toString());
    }

    @Override
    public BigDecimal getBigDecimal(int i, int scale) throws SQLException {
        BigDecimal d = getBigDecimal(i);
        return d == null ? null : d.setScale(scale, java.math.RoundingMode.HALF_UP);
    }

    @Override
    public byte[] getBytes(int i) throws SQLException {
        Object v = raw(i);
        if (v == null || v instanceof byte[]) {
            return (byte[]) v;
        }
        return getString(i).getBytes(StandardCharsets.UTF_8);
    }

    @Override
    public Date getDate(int i) throws SQLException {
        Object v = raw(i);
        if (v instanceof LocalDate d) {
            return Date.valueOf(d);
        }
        if (v instanceof LocalDateTime t) {
            return Date.valueOf(t.toLocalDate());
        }
        return v == null ? null : Date.valueOf(v.toString().substring(0, 10));
    }

    @Override
    public Time getTime(int i) throws SQLException {
        Object v = raw(i);
        if (v instanceof Rows.TimeValue t) {
            return Time.valueOf(LocalTime.of((int) ((t.days() * 24 + t.hour()) % 24), t.minute(), t.second()));
        }
        if (v instanceof LocalDateTime t) {
            return Time.valueOf(t.toLocalTime());
        }
        return v == null ? null : Time.valueOf(v.toString());
    }

    @Override
    public Timestamp getTimestamp(int i) throws SQLException {
        Object v = raw(i);
        if (v instanceof LocalDateTime t) {
            return Timestamp.valueOf(t);
        }
        if (v instanceof LocalDate d) {
            return Timestamp.valueOf(d.atStartOfDay());
        }
        return v == null ? null : Timestamp.valueOf(v.toString());
    }

    @Override
    public Date getDate(int i, java.util.Calendar c) throws SQLException {
        return getDate(i);
    }

    @Override
    public Time getTime(int i, java.util.Calendar c) throws SQLException {
        return getTime(i);
    }

    @Override
    public Timestamp getTimestamp(int i, java.util.Calendar c) throws SQLException {
        return getTimestamp(i);
    }

    @Override
    public <T> T getObject(int i, Class<T> type) throws SQLException {
        Object v = raw(i);
        if (v == null) {
            return null;
        }
        if (type == LocalDate.class && v instanceof LocalDate) {
            return type.cast(v);
        }
        if (type == LocalDateTime.class && v instanceof LocalDateTime) {
            return type.cast(v);
        }
        if (type == String.class) {
            return type.cast(getString(i));
        }
        if (type == Long.class) {
            return type.cast(getLong(i));
        }
        if (type == Integer.class) {
            return type.cast(getInt(i));
        }
        if (type == BigDecimal.class) {
            return type.cast(getBigDecimal(i));
        }
        if (type == byte[].class) {
            return type.cast(getBytes(i));
        }
        Object o = getObject(i);
        if (type.isInstance(o)) {
            return type.cast(o);
        }
        throw new SQLException("can't read column " + i + " as " + type.getName(), "22018");
    }

    @Override
    public Object getObject(String l) throws SQLException {
        return getObject(findColumn(l));
    }

    @Override
    public <T> T getObject(String l, Class<T> type) throws SQLException {
        return getObject(findColumn(l), type);
    }

    @Override
    public String getString(String l) throws SQLException {
        return getString(findColumn(l));
    }

    @Override
    public String getNString(int i) throws SQLException {
        return getString(i);
    }

    @Override
    public String getNString(String l) throws SQLException {
        return getString(findColumn(l));
    }

    @Override
    public boolean getBoolean(String l) throws SQLException {
        return getBoolean(findColumn(l));
    }

    @Override
    public byte getByte(String l) throws SQLException {
        return getByte(findColumn(l));
    }

    @Override
    public short getShort(String l) throws SQLException {
        return getShort(findColumn(l));
    }

    @Override
    public int getInt(String l) throws SQLException {
        return getInt(findColumn(l));
    }

    @Override
    public long getLong(String l) throws SQLException {
        return getLong(findColumn(l));
    }

    @Override
    public float getFloat(String l) throws SQLException {
        return getFloat(findColumn(l));
    }

    @Override
    public double getDouble(String l) throws SQLException {
        return getDouble(findColumn(l));
    }

    @Override
    public BigDecimal getBigDecimal(String l) throws SQLException {
        return getBigDecimal(findColumn(l));
    }

    @Override
    public byte[] getBytes(String l) throws SQLException {
        return getBytes(findColumn(l));
    }

    @Override
    public Date getDate(String l) throws SQLException {
        return getDate(findColumn(l));
    }

    @Override
    public Time getTime(String l) throws SQLException {
        return getTime(findColumn(l));
    }

    @Override
    public Timestamp getTimestamp(String l) throws SQLException {
        return getTimestamp(findColumn(l));
    }

    @Override
    public ResultSetMetaData getMetaData() {
        return new SprigResultSetMetaData(r);
    }

    @Override
    public Statement getStatement() {
        return stmt;
    }

    @Override
    public SQLWarning getWarnings() {
        return null;
    }

    @Override
    public void clearWarnings() { }

    @Override
    public int getType() {
        return TYPE_FORWARD_ONLY;
    }

    @Override
    public int getConcurrency() {
        return CONCUR_READ_ONLY;
    }

    @Override
    public int getHoldability() {
        return HOLD_CURSORS_OVER_COMMIT;
    }

    @Override
    public int getFetchDirection() {
        return FETCH_FORWARD;
    }

    @Override
    public void setFetchDirection(int d) { }

    @Override
    public int getFetchSize() {
        return 0;
    }

    @Override
    public void setFetchSize(int n) { }

    @Override
    public int getRow() {
        return pos >= 0 && pos < r.rows.size() ? pos + 1 : 0;
    }

    @Override
    public boolean isBeforeFirst() {
        return pos < 0 && !r.rows.isEmpty();
    }

    @Override
    public boolean isAfterLast() {
        return pos >= r.rows.size() && !r.rows.isEmpty();
    }

    @Override
    public boolean isFirst() {
        return pos == 0 && !r.rows.isEmpty();
    }

    @Override
    public boolean isLast() {
        return pos == r.rows.size() - 1 && !r.rows.isEmpty();
    }

    @Override
    public <T> T unwrap(Class<T> c) throws SQLException {
        if (c.isInstance(this)) {
            return c.cast(this);
        }
        throw new SQLException("not a wrapper of " + c.getName());
    }

    @Override
    public boolean isWrapperFor(Class<?> c) {
        return c.isInstance(this);
    }
}
