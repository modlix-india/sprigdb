package io.sprigdb.jdbc;

import java.sql.SQLException;

/** What a JDBC connection runs on: one native connection's session, or a cluster session (the smart driver). */
interface Sess {
    NativeSession.Result query(String sql, Object[] args, int deadlineMs) throws SQLException;

    NativeSession.Prepared prepare(String sql) throws SQLException;

    NativeSession.Result execute(NativeSession.Prepared st, Object[] args, int deadlineMs) throws SQLException;

    void closeStatement(NativeSession.Prepared st) throws SQLException;

    void setMaxRows(long n);

    boolean inTransaction();

    /** The session's transaction was lost with its node: only ROLLBACK or a new transaction may follow. */
    boolean transactionLost();

    boolean isClosed();

    void cancel() throws SQLException;

    void close() throws SQLException;
}
