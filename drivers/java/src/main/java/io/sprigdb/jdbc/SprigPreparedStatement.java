package io.sprigdb.jdbc;

import java.math.BigDecimal;
import java.sql.Date;
import java.sql.ParameterMetaData;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Time;
import java.sql.Timestamp;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/** A JDBC prepared statement: prepared on the server once, run with its parameters. */
final class SprigPreparedStatement extends SprigStatement {
    private final String sql;
    private NativeSession.Prepared prepared;
    private Object[] params;
    private final List<Object[]> batch = new ArrayList<>();

    SprigPreparedStatement(SprigConnection conn, String sql, boolean keys) throws SQLException {
        super(conn);
        this.sql = sql;
        try {
            prepared = conn.session.prepare(sql);
        } catch (ServerError e) {
            throw e.forJdbc();
        }
        params = new Object[prepared.params.size()];
    }

    private void set(int i, Object v) throws SQLException {
        if (i < 1 || i > params.length) {
            throw new SQLException("parameter " + i + " of " + params.length, "07009");
        }
        params[i - 1] = v;
    }

    private NativeSession.Result runPrepared() throws SQLException {
        check();
        conn.begin();
        conn.session.setMaxRows(maxRows);
        try {
            last = conn.session.execute(prepared, params.clone(), queryTimeout * 1000);
        } catch (ServerError e) {
            throw e.forJdbc();
        }
        current = last.columns.isEmpty() ? null : new SprigResultSet(this, last);
        return last;
    }

    @Override
    public ResultSet executeQuery() throws SQLException {
        runPrepared();
        if (current == null) {
            throw new SQLException("the statement returned no rows", "02000");
        }
        return current;
    }

    @Override
    public int executeUpdate() throws SQLException {
        return (int) runPrepared().affectedRows;
    }

    @Override
    public long executeLargeUpdate() throws SQLException {
        return runPrepared().affectedRows;
    }

    @Override
    public boolean execute() throws SQLException {
        runPrepared();
        return current != null;
    }

    @Override
    public void addBatch() {
        batch.add(params.clone());
    }

    @Override
    public void clearBatch() {
        batch.clear();
    }

    @Override
    public int[] executeBatch() throws SQLException {
        int[] counts = new int[batch.size()];
        for (int i = 0; i < counts.length; i++) {
            params = batch.get(i);
            counts[i] = (int) runPrepared().affectedRows;
        }
        batch.clear();
        return counts;
    }

    @Override
    public void clearParameters() {
        Arrays.fill(params, null);
    }

    @Override
    public void close() {
        if (!closed && !conn.session.isClosed()) {
            try {
                conn.session.closeStatement(prepared);
            } catch (SQLException ignored) {
                // the session goes on
            }
        }
        closed = true;
    }

    @Override
    public ResultSetMetaData getMetaData() {
        NativeSession.Result r = new NativeSession.Result();
        r.columns.addAll(prepared.columns);
        return new SprigResultSetMetaData(r);
    }

    @Override
    public ParameterMetaData getParameterMetaData() throws SQLException {
        throw new java.sql.SQLFeatureNotSupportedException("getParameterMetaData");
    }

    @Override
    public void setNull(int i, int type) throws SQLException {
        set(i, null);
    }

    @Override
    public void setNull(int i, int type, String name) throws SQLException {
        set(i, null);
    }

    @Override
    public void setBoolean(int i, boolean v) throws SQLException {
        set(i, v);
    }

    @Override
    public void setByte(int i, byte v) throws SQLException {
        set(i, (long) v);
    }

    @Override
    public void setShort(int i, short v) throws SQLException {
        set(i, (long) v);
    }

    @Override
    public void setInt(int i, int v) throws SQLException {
        set(i, (long) v);
    }

    @Override
    public void setLong(int i, long v) throws SQLException {
        set(i, v);
    }

    @Override
    public void setFloat(int i, float v) throws SQLException {
        set(i, (double) v);
    }

    @Override
    public void setDouble(int i, double v) throws SQLException {
        set(i, v);
    }

    @Override
    public void setBigDecimal(int i, BigDecimal v) throws SQLException {
        set(i, v);
    }

    @Override
    public void setString(int i, String v) throws SQLException {
        set(i, v);
    }

    @Override
    public void setNString(int i, String v) throws SQLException {
        set(i, v);
    }

    @Override
    public void setBytes(int i, byte[] v) throws SQLException {
        set(i, v);
    }

    @Override
    public void setDate(int i, Date v) throws SQLException {
        set(i, v == null ? null : v.toLocalDate().toString());
    }

    @Override
    public void setDate(int i, Date v, java.util.Calendar c) throws SQLException {
        setDate(i, v);
    }

    @Override
    public void setTime(int i, Time v) throws SQLException {
        set(i, v == null ? null : v.toLocalTime().toString());
    }

    @Override
    public void setTime(int i, Time v, java.util.Calendar c) throws SQLException {
        setTime(i, v);
    }

    @Override
    public void setTimestamp(int i, Timestamp v) throws SQLException {
        set(i, v == null ? null : v.toLocalDateTime().toString().replace('T', ' '));
    }

    @Override
    public void setTimestamp(int i, Timestamp v, java.util.Calendar c) throws SQLException {
        setTimestamp(i, v);
    }

    @Override
    public void setObject(int i, Object v) throws SQLException {
        if (v instanceof java.time.LocalDateTime t) {
            set(i, t.toString().replace('T', ' '));
        } else if (v instanceof java.time.temporal.TemporalAccessor || v instanceof java.util.UUID) {
            set(i, v.toString());
        } else if (v instanceof Integer || v instanceof Short || v instanceof Byte) {
            set(i, ((Number) v).longValue());
        } else if (v instanceof Float f) {
            set(i, f.doubleValue());
        } else if (v instanceof Date d) {
            setDate(i, d);
        } else if (v instanceof Timestamp t) {
            setTimestamp(i, t);
        } else if (v instanceof Time t) {
            setTime(i, t);
        } else {
            set(i, v);
        }
    }

    @Override
    public void setObject(int i, Object v, int type) throws SQLException {
        if (v == null || type == Types.NULL) {
            set(i, null);
        } else {
            setObject(i, v);
        }
    }

    @Override
    public void setObject(int i, Object v, int type, int scale) throws SQLException {
        setObject(i, v, type);
    }
}
