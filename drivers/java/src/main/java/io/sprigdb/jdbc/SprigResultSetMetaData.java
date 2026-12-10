package io.sprigdb.jdbc;

import java.sql.SQLException;
import java.sql.Types;

/** A result's columns, for JDBC. */
final class SprigResultSetMetaData extends BaseResultSetMetaData {
    private final NativeSession.Result r;

    SprigResultSetMetaData(NativeSession.Result r) {
        this.r = r;
    }

    private Column c(int i) throws SQLException {
        if (i < 1 || i > r.columns.size()) {
            throw new SQLException("column " + i + " of " + r.columns.size(), "07009");
        }
        return r.columns.get(i - 1);
    }

    @Override
    public int getColumnCount() {
        return r.columns.size();
    }

    @Override
    public String getColumnLabel(int i) throws SQLException {
        return c(i).name;
    }

    @Override
    public String getColumnName(int i) throws SQLException {
        Column c = c(i);
        return c.originalName.isEmpty() ? c.name : c.originalName;
    }

    @Override
    public String getTableName(int i) throws SQLException {
        return c(i).table;
    }

    @Override
    public String getCatalogName(int i) throws SQLException {
        return c(i).database;
    }

    @Override
    public String getSchemaName(int i) {
        return "";
    }

    @Override
    public int getColumnType(int i) throws SQLException {
        return switch (c(i).type) {
            case Rows.INT8 -> Types.TINYINT;
            case Rows.INT16, Rows.UINT8 -> Types.SMALLINT;
            case Rows.INT32, Rows.UINT16 -> Types.INTEGER;
            case Rows.INT64, Rows.UINT32 -> Types.BIGINT;
            case Rows.UINT64 -> Types.DECIMAL;
            case Rows.FLOAT32 -> Types.REAL;
            case Rows.FLOAT64 -> Types.DOUBLE;
            case Rows.DECIMAL -> Types.DECIMAL;
            case Rows.DATE -> Types.DATE;
            case Rows.TIME -> Types.TIME;
            case Rows.DATETIME, Rows.TIMESTAMP -> Types.TIMESTAMP;
            case Rows.YEAR -> Types.SMALLINT;
            case Rows.STRING, Rows.JSON -> Types.VARCHAR;
            case Rows.BIT -> Types.BIT;
            default -> Types.VARBINARY;
        };
    }

    @Override
    public String getColumnTypeName(int i) throws SQLException {
        return c(i).sqlType.toUpperCase(java.util.Locale.ROOT);
    }

    @Override
    public String getColumnClassName(int i) throws SQLException {
        return switch (c(i).type) {
            case Rows.INT8, Rows.INT16, Rows.INT32, Rows.UINT8, Rows.UINT16, Rows.YEAR -> "java.lang.Integer";
            case Rows.INT64, Rows.UINT32 -> "java.lang.Long";
            case Rows.UINT64, Rows.DECIMAL -> "java.math.BigDecimal";
            case Rows.FLOAT32 -> "java.lang.Float";
            case Rows.FLOAT64 -> "java.lang.Double";
            case Rows.DATE -> "java.sql.Date";
            case Rows.DATETIME, Rows.TIMESTAMP -> "java.sql.Timestamp";
            case Rows.STRING, Rows.JSON, Rows.TIME -> "java.lang.String";
            default -> "[B";
        };
    }

    @Override
    public int getScale(int i) throws SQLException {
        return c(i).scale;
    }

    @Override
    public int getPrecision(int i) throws SQLException {
        return c(i).type == Rows.DECIMAL ? 65 : 0;
    }

    @Override
    public int isNullable(int i) throws SQLException {
        return c(i).nullable ? columnNullable : columnNoNulls;
    }

    @Override
    public boolean isAutoIncrement(int i) throws SQLException {
        return c(i).autoIncrement;
    }

    @Override
    public boolean isCaseSensitive(int i) {
        return false;
    }

    @Override
    public boolean isSearchable(int i) {
        return true;
    }

    @Override
    public boolean isCurrency(int i) {
        return false;
    }

    @Override
    public boolean isSigned(int i) throws SQLException {
        int t = c(i).type;
        return t < Rows.UINT8 || t > Rows.UINT64;
    }

    @Override
    public int getColumnDisplaySize(int i) {
        return 0;
    }

    @Override
    public boolean isReadOnly(int i) {
        return false;
    }

    @Override
    public boolean isWritable(int i) {
        return true;
    }

    @Override
    public boolean isDefinitelyWritable(int i) {
        return false;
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
