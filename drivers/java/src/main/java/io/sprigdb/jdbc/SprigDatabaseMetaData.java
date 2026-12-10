package io.sprigdb.jdbc;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;

/** What tools ask first about the database; the rest throws SQLFeatureNotSupportedException. */
final class SprigDatabaseMetaData extends BaseDatabaseMetaData {
    private final SprigConnection conn;

    SprigDatabaseMetaData(SprigConnection conn) {
        this.conn = conn;
    }

    @Override
    public String getDatabaseProductName() {
        return "SprigDB";
    }

    @Override
    public String getDatabaseProductVersion() throws SQLException {
        Object v = conn.session.query("SELECT VERSION()", null, 0).rows.get(0)[0];
        return v == null ? "" : v.toString();
    }

    @Override
    public int getDatabaseMajorVersion() {
        return 0;
    }

    @Override
    public int getDatabaseMinorVersion() {
        return 0;
    }

    @Override
    public String getDriverName() {
        return "sprig-driver-java";
    }

    @Override
    public String getDriverVersion() {
        return NativeConnection.VERSION;
    }

    @Override
    public int getDriverMajorVersion() {
        return 0;
    }

    @Override
    public int getDriverMinorVersion() {
        return 1;
    }

    @Override
    public int getJDBCMajorVersion() {
        return 4;
    }

    @Override
    public int getJDBCMinorVersion() {
        return 2;
    }

    @Override
    public String getURL() {
        return conn.url;
    }

    @Override
    public String getUserName() throws SQLException {
        Object v = conn.session.query("SELECT CURRENT_USER()", null, 0).rows.get(0)[0];
        return v == null ? null : v.toString();
    }

    @Override
    public Connection getConnection() {
        return conn;
    }

    @Override
    public String getIdentifierQuoteString() {
        return "`";
    }

    @Override
    public String getCatalogSeparator() {
        return ".";
    }

    @Override
    public String getCatalogTerm() {
        return "database";
    }

    @Override
    public String getSchemaTerm() {
        return "schema";
    }

    @Override
    public boolean supportsTransactions() {
        return true;
    }

    @Override
    public int getDefaultTransactionIsolation() {
        return Connection.TRANSACTION_REPEATABLE_READ;
    }

    @Override
    public boolean supportsTransactionIsolationLevel(int level) {
        return level != Connection.TRANSACTION_NONE;
    }

    @Override
    public boolean supportsBatchUpdates() {
        return true;
    }

    @Override
    public boolean supportsGetGeneratedKeys() {
        return true;
    }

    @Override
    public boolean supportsResultSetType(int type) {
        return type == ResultSet.TYPE_FORWARD_ONLY;
    }

    @Override
    public boolean supportsResultSetConcurrency(int type, int concurrency) {
        return type == ResultSet.TYPE_FORWARD_ONLY && concurrency == ResultSet.CONCUR_READ_ONLY;
    }

    @Override
    public boolean supportsMultipleResultSets() {
        return false;
    }

    @Override
    public boolean supportsSavepoints() {
        return false;
    }

    @Override
    public boolean isReadOnly() {
        return conn.isReadOnly();
    }

    @Override
    public boolean storesLowerCaseIdentifiers() {
        return false;
    }

    @Override
    public boolean storesMixedCaseIdentifiers() {
        return true;
    }

    @Override
    public boolean supportsMixedCaseIdentifiers() {
        return false;
    }

    @Override
    public ResultSet getCatalogs() throws SQLException {
        return conn.createStatement().executeQuery(
                "SELECT SCHEMA_NAME AS TABLE_CAT FROM information_schema.SCHEMATA ORDER BY SCHEMA_NAME");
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
