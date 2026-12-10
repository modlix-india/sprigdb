package io.sprigdb.jdbc;

import java.sql.SQLException;
import java.sql.SQLTransientException;

/** An error the server sent, as a SQLException with SprigDB's extra hints. */
public class ServerError extends SQLException {
    private static final long serialVersionUID = 1L;
    /** The error's name, e.g. ER_SPRIG_SESSION_MOVED; empty for MySQL's numbers. */
    public final String name;
    /** Whether the same request may succeed again. */
    public final boolean retryable;
    /** How long to wait before a retry; 0: at once. */
    public final int retryAfterMs;
    /** For 39110 and 39502, the native address of the node leading the tenant's data, when known. */
    public final String leader;

    ServerError(String message, String sqlState, int code, String name, boolean retryable, int retryAfterMs, String leader) {
        super(message, sqlState, code);
        this.name = name;
        this.retryable = retryable;
        this.retryAfterMs = retryAfterMs;
        this.leader = leader;
    }

    static ServerError decode(byte[] body) {
        String name = "", state = "", msg = "", leader = "";
        int code = 0, after = 0;
        boolean retry = false;
        for (Proto.Field f : Proto.fields(body)) {
            switch (f.num) {
                case 1 -> code = (int) f.u;
                case 2 -> name = f.str();
                case 3 -> state = f.str();
                case 4 -> msg = f.str();
                case 5 -> retry = f.u != 0;
                case 6 -> after = (int) f.u;
                case 7 -> leader = f.str();
                default -> { }
            }
        }
        return new ServerError(msg, state, code, name, retry, after, leader);
    }

    /** JDBC's transient class for retryable errors, so pools and frameworks retry them. */
    SQLException forJdbc() {
        if (retryable) {
            SQLTransientException t = new SQLTransientException(getMessage(), getSQLState(), getErrorCode(), this);
            return t;
        }
        return this;
    }
}
