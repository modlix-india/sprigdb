package io.sprigdb.jdbc;

import java.sql.SQLException;
import java.sql.SQLNonTransientConnectionException;
import java.sql.SQLRecoverableException;
import java.sql.SQLTransientConnectionException;
import java.util.Locale;

/**
 * A session of a {@link Cluster}: one channel on a socket to the node that serves it, reopened there after a failure
 * (SE2499).
 *
 * <ul>
 *   <li>A session whose socket or channel ended is reopened at its next call on the leader the refreshed layout names,
 *       with its database, row cap and read-your-writes token; prepared statements are prepared again on first use;
 *       variables set with SET and temporary tables are not carried over (as a MySQL reconnect).
 *   <li>A request the server answered retryable is run again (up to {@code retries}) outside a transaction; a request
 *       that certainly wasn't sent (its socket had closed) runs on the reopened session.
 *   <li>A request whose socket broke while it waited may or may not have run: {@link SQLTransientConnectionException}
 *       (08S01) to the caller, who decides.
 *   <li>A session lost inside a transaction refuses every statement with {@link SQLRecoverableException} (08S01, 39502)
 *       until ROLLBACK, BEGIN, START TRANSACTION or SET autocommit, so nothing meant for the lost transaction runs on
 *       its own.
 * </ul>
 */
public final class ClusterSession implements Sess, AutoCloseable {
    /** A prepared statement of a cluster session: prepared again on the new node after a failover. */
    static final class Statement extends NativeSession.Prepared {
        final String sql;
        long gen;
        NativeSession.Prepared on;

        Statement(String sql, long gen, NativeSession.Prepared on) {
            super(-1, on.columns, on.params);
            this.sql = sql;
            this.gen = gen;
            this.on = on;
        }
    }

    private record Current(NativeSession s, String addr, long gen) { }

    private final Cluster cluster;
    private final String database;
    private final Cluster.ReadFrom read;
    private Current cur;
    private long gen;
    private long maxRows;
    private byte[] token = new byte[0];
    private volatile boolean txnLost;
    private volatile boolean closed;

    ClusterSession(Cluster cluster, String database, Cluster.ReadFrom read) {
        this.cluster = cluster;
        this.database = database;
        this.read = read;
    }

    synchronized void open() throws SQLException {
        current();
    }

    /** The node the session runs on now (null between a failure and the next call). */
    public synchronized String node() {
        return cur == null ? null : cur.addr();
    }

    public Cluster cluster() {
        return cluster;
    }

    /** The session's newest read-your-writes token, kept across a reopen. */
    public synchronized byte[] rywToken() {
        if (cur != null) {
            byte[] t = cur.s().rywToken();
            if (t.length > 0) {
                return t;
            }
        }
        return token.clone();
    }

    /** Later reads see at least the writes token names, on whichever node serves the session. */
    public synchronized void readAfter(byte[] t) {
        if (t == null || t.length == 0) {
            return;
        }
        token = t.clone();
        if (cur != null) {
            cur.s().readAfter(t);
        }
    }

    @Override
    public synchronized void setMaxRows(long n) {
        maxRows = n;
        if (cur != null) {
            cur.s().maxRows = n;
        }
    }

    @Override
    public synchronized boolean inTransaction() {
        checkLost();
        return cur != null && cur.s().inTransaction();
    }

    @Override
    public synchronized boolean transactionLost() {
        checkLost();
        return txnLost;
    }

    @Override
    public boolean isClosed() {
        return closed;
    }

    /** Whether e means the session can't be used any more: its socket or channel ended, or the server moved it. */
    static boolean lost(SQLException e) {
        if (e instanceof Cluster.ClusterClosed) {
            return false; // closed on purpose: no reopen (review18 #6)
        }
        if (e instanceof SQLNonTransientConnectionException) {
            return true;
        }
        ServerError s = Cluster.serverError(e);
        return s != null && (s.getErrorCode() == 39110 || s.getErrorCode() == 39502);
    }

    private Current live() {
        return cur != null && !cur.s().isClosed() ? cur : null;
    }

    private Current current() throws SQLException {
        Current c = live();
        if (c != null) {
            return c;
        }
        if (closed) {
            throw new SQLNonTransientConnectionException("the connection is closed", "08003");
        }
        Cluster.Opened o = read == null ? cluster.openLeader(database) : cluster.openReader(database, read);
        o.session().maxRows = maxRows;
        if (token.length > 0) {
            o.session().readAfter(token);
        }
        cur = new Current(o.session(), o.addr(), ++gen);
        return cur;
    }

    /** Forgets the current session: the next call opens another. */
    private void dropCurrent(Current c) {
        if (cur != c) {
            return;
        }
        byte[] t = c.s().rywToken();
        if (t.length > 0) {
            token = t;
        }
        cur = null;
        try {
            if (!c.s().connection().isClosed()) {
                c.s().close(); // frees the channel number on a socket that lives on
            }
        } catch (SQLException ignored) {
            // it ended anyway
        }
    }

    /** A session whose socket or channel ended since its last call is dropped; one inside a transaction lost it. */
    private void checkLost() {
        if (cur != null && cur.s().isClosed()) {
            boolean inTxn = cur.s().inTransaction();
            dropCurrent(cur);
            if (inTxn) {
                txnLost = true;
            }
        }
    }

    /**
     * Whether sql begins or ends a transaction, or turns autocommit on: what may follow a lost transaction. {@code
     * ROLLBACK [WORK] TO [SAVEPOINT] x} neither ends nor restarts one, so it doesn't lift the guard (review18 #4).
     */
    static boolean restartsTransaction(String sql) {
        String h = sql.stripLeading().toLowerCase(Locale.ROOT);
        if (h.startsWith("rollback")) {
            String rest = h.substring("rollback".length());
            if (!rest.isEmpty() && isWordChar(rest.charAt(0))) {
                return false; // another word (rollbacks)
            }
            rest = rest.stripLeading();
            if (rest.startsWith("work") && (rest.length() == 4 || !isWordChar(rest.charAt(4)))) {
                rest = rest.substring(4).stripLeading();
            }
            return !(rest.startsWith("to") && (rest.length() == 2 || !isWordChar(rest.charAt(2))));
        }
        for (String p : new String[] {"begin", "start transaction", "set autocommit"}) {
            if (h.startsWith(p)) {
                return true;
            }
        }
        return false;
    }

    private static boolean isWordChar(char c) {
        return Character.isLetterOrDigit(c) || c == '_' || c == '$';
    }

    static SQLRecoverableException transactionLostError() {
        ServerError s = new ServerError("the session's transaction was lost with its node: ROLLBACK, then start it again",
                "08S01", 39502, "ER_SPRIG_SESSION_MOVED", true, 0, "");
        return new SQLRecoverableException(s.getMessage(), "08S01", 39502, s);
    }

    @FunctionalInterface
    private interface Op<T> {
        T run(Current c) throws SQLException;
    }

    private <T> T run(String sql, Op<T> op) throws SQLException {
        if (closed) {
            throw new SQLNonTransientConnectionException("the connection is closed", "08003");
        }
        checkLost();
        if (txnLost) {
            if (sql != null && restartsTransaction(sql)) {
                txnLost = false;
            } else {
                throw transactionLostError();
            }
        }
        int retries = 0;
        while (true) {
            Current c = current();
            boolean inTxn = c.s().inTransaction();
            try {
                T out = op.run(c);
                byte[] t = c.s().rywToken();
                if (t.length > 0) {
                    token = t;
                }
                return out;
            } catch (SQLException e) {
                boolean notSent = e instanceof NativeConnection.NotSent;
                boolean isLost = lost(e) || c.s().isClosed();
                String l = Cluster.namedLeader(e);
                if (l != null && read == null) {
                    cluster.hint(l);
                }
                // Only this request's own Error frame is a ServerError (a channel or socket that ended is a
                // NativeConnection.ChannelEnded or a closed-connection error), so it is the server's answer even when
                // the channel ended right after it (review18 smartgj 4).
                ServerError se = e instanceof ServerError s ? s : null;
                boolean answered = se != null;
                if (isLost) {
                    dropCurrent(c);
                    if (inTxn) {
                        txnLost = true;
                        if (notSent || (se != null && answered)) {
                            SQLRecoverableException r = transactionLostError();
                            r.setNextException(e);
                            throw r;
                        }
                        throw unknownOutcome(e);
                    }
                    if (notSent && retries < cluster.opts.retries()) {
                        retries++;
                        continue; // certainly not sent: it runs on the reopened session (SE2500)
                    }
                }
                // Run again only when the server answered that the request didn't take effect and may run again.
                if (!inTxn && answered && se.retryable && retries < cluster.opts.retries()) {
                    retries++;
                    if (se.retryAfterMs > 0) {
                        Cluster.sleep(se.retryAfterMs);
                    }
                    continue;
                }
                if (isLost && !answered) {
                    throw unknownOutcome(e);
                }
                throw e;
            }
        }
    }

    private static SQLTransientConnectionException unknownOutcome(SQLException e) {
        return new SQLTransientConnectionException(
                "the connection to the node was lost while the statement ran; it may or may not have taken effect",
                "08S01", e.getErrorCode(), e);
    }

    @Override
    public synchronized NativeSession.Result query(String sql, Object[] args, int deadlineMs) throws SQLException {
        return run(sql, c -> c.s().query(sql, args, deadlineMs));
    }

    @Override
    public synchronized NativeSession.Prepared prepare(String sql) throws SQLException {
        long[] g = new long[1];
        NativeSession.Prepared p = run(null, c -> {
            g[0] = c.gen();
            return c.s().prepare(sql);
        });
        return new Statement(sql, g[0], p);
    }

    private NativeSession.Prepared on(Current c, NativeSession.Prepared st) throws SQLException {
        if (!(st instanceof Statement s)) {
            throw new SQLException("a statement of another connection", "HY000");
        }
        if (s.gen != c.gen()) {
            s.on = c.s().prepare(s.sql);
            s.gen = c.gen();
        }
        return s.on;
    }

    @Override
    public synchronized NativeSession.Result execute(NativeSession.Prepared st, Object[] args, int deadlineMs)
            throws SQLException {
        return run(null, c -> c.s().execute(on(c, st), args, deadlineMs));
    }

    @Override
    public synchronized void closeStatement(NativeSession.Prepared st) throws SQLException {
        Current c = live();
        if (c != null && st instanceof Statement s && s.gen == c.gen()) {
            c.s().closeStatement(s.on);
        }
    }

    @Override
    public void cancel() throws SQLException {
        Current c = cur;
        if (c != null) {
            c.s().cancel();
        }
    }

    /** Ends the session (an open transaction rolls back); its socket stays with the cluster. */
    @Override
    public synchronized void close() throws SQLException {
        if (closed) {
            return;
        }
        closed = true;
        Current c = cur;
        cur = null;
        if (c != null && !c.s().connection().isClosed()) {
            c.s().close();
        }
    }

    /**
     * Drops the lost-transaction guard: the caller gave the transaction up (a pool taking the connection back or lending
     * it). A loss not noticed yet (the socket closed since the last statement) is dropped too.
     */
    synchronized void resetLostTransaction() {
        checkLost();
        txnLost = false;
    }
}
