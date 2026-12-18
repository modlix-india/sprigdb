package io.sprigdb.jdbc;

import java.io.IOException;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;

/** One session (a channel): its own database, variables, transaction and prepared statements. */
public final class NativeSession implements AutoCloseable, Sess {
    /** A statement's result. */
    public static final class Result {
        public final List<Column> columns = new ArrayList<>();
        public final List<Object[]> rows = new ArrayList<>();
        public long affectedRows;
        public long lastInsertId;
        public int warnings;
        public boolean inTransaction;
        public boolean truncated;
        public boolean cancelled;
        public long commitTs;
        public byte[] rywToken = new byte[0];
    }

    /** A prepared statement. */
    public static class Prepared {
        public final int id;
        public final List<Column> columns;
        public final List<Column> params;

        Prepared(int id, List<Column> columns, List<Column> params) {
            this.id = id;
            this.columns = columns;
            this.params = params;
        }
    }

    private final NativeConnection conn;
    final int channel;
    public long maxRows;
    public long maxBytes;
    private byte[] token = new byte[0];
    private byte[] next;
    private volatile boolean inTxn;
    private volatile boolean closed;
    private volatile int running;

    NativeSession(NativeConnection conn, int channel) {
        this.conn = conn;
        this.channel = channel;
    }

    public synchronized byte[] rywToken() {
        return token.clone();
    }

    /** The next request makes this session's reads see at least the writes token names. */
    public synchronized void readAfter(byte[] t) {
        next = t.clone();
    }

    public boolean inTransaction() {
        return inTxn;
    }

    @Override
    public boolean isClosed() {
        return closed || conn.isClosed() || conn.channelEnded(channel);
    }

    @Override
    public void setMaxRows(long n) {
        maxRows = n;
    }

    @Override
    public boolean transactionLost() {
        return false;
    }

    NativeConnection connection() {
        return conn;
    }

    /** Cancels the running request (it answers cancelled, or 1317). */
    public void cancel() throws SQLException {
        int id = running;
        if (id != 0) {
            try {
                conn.write(new NativeConnection.Frame(NativeConnection.CANCEL, 0, channel, id, new byte[0]));
            } catch (IOException e) {
                throw conn.gone(channel);
            }
        }
    }

    private static final class Outcome {
        final List<Result> sets = new ArrayList<>();
        List<Column> params = new ArrayList<>();
        int statementId;
    }

    private Outcome run(Proto.Writer sql, int deadlineMs) throws SQLException {
        Proto.Writer r = new Proto.Writer().message(3, sql.toBytes());
        synchronized (this) {
            if (next != null && next.length > 0) {
                r.message(10, new Proto.Writer().bytes(3, next).toBytes());
            }
            next = null;
        }
        r.uint(11, maxRows).uint(12, maxBytes).uint(13, deadlineMs);
        NativeConnection.Pending p = conn.send(channel, NativeConnection.REQUEST, r.toBytes());
        running = p.id();
        // Credit goes out once half the window is read, as in the Rust driver: a small result costs no extra frame
        // and a large one never waits for the window (SE2504).
        int creditAt = Math.max(conn.window / 2, 1);
        long unread = 0;
        try {
            Outcome o = new Outcome();
            Result cur = new Result();
            while (true) {
                NativeConnection.Frame f = conn.take(p, channel);
                switch (f.kind()) {
                    case NativeConnection.RESULT_HEADER -> {
                        cur.columns.clear();
                        o.params = new ArrayList<>();
                        for (Proto.Field x : Proto.fields(f.body())) {
                            if (x.num == 1) {
                                cur.columns.add(new Column(x.bytes));
                            } else if (x.num == 2) {
                                o.params.add(new Column(x.bytes));
                            }
                        }
                    }
                    case NativeConnection.ROW_BATCH -> {
                        cur.rows.addAll(Rows.decode(cur.columns, f.body()));
                        unread += f.body().length;
                        if (unread >= creditAt) {
                            long bytes = Math.min(unread, 0xFFFFFFFFL);
                            unread = 0;
                            try {
                                conn.write(NativeConnection.CREDIT, 0, channel, p.id(),
                                        new Proto.Writer().uint(1, bytes).toBytes());
                            } catch (IOException e) {
                                throw conn.gone(channel);
                            }
                        }
                    }
                    case NativeConnection.DONE -> {
                        for (Proto.Field x : Proto.fields(f.body())) {
                            switch (x.num) {
                                case 1 -> cur.affectedRows = x.u;
                                case 2 -> cur.lastInsertId = x.u;
                                case 3 -> cur.warnings = (int) x.u;
                                case 4 -> o.statementId = (int) x.u;
                                case 5 -> cur.rywToken = x.bytes;
                                case 6 -> cur.commitTs = x.u;
                                case 7 -> cur.cancelled = x.u != 0;
                                case 8 -> cur.inTransaction = x.u != 0;
                                case 10 -> cur.truncated = x.u != 0;
                                default -> { }
                            }
                        }
                        synchronized (this) {
                            if (cur.rywToken.length > 0) {
                                token = cur.rywToken;
                            }
                        }
                        inTxn = cur.inTransaction;
                        o.sets.add(cur);
                        if (f.last()) {
                            return o;
                        }
                        cur = new Result();
                    }
                    case NativeConnection.ERROR -> throw ServerError.decode(f.body());
                    default -> throw new SQLException("a request answered frame kind " + f.kind(), "08S01");
                }
            }
        } finally {
            running = 0;
        }
    }

    private static Result last(Outcome o) {
        return o.sets.isEmpty() ? new Result() : o.sets.get(o.sets.size() - 1);
    }

    /** Runs sql, with args bound to its ? markers when given: its last result. */
    public Result query(String sql, Object[] args, int deadlineMs) throws SQLException {
        Proto.Writer q = new Proto.Writer().message(1, sql.getBytes(java.nio.charset.StandardCharsets.UTF_8));
        if (args != null && args.length > 0) {
            Rows.Params p = Rows.encode(args);
            q.packed(5, p.types).bytes(6, p.body);
        }
        return last(run(q, deadlineMs));
    }

    public Prepared prepare(String sql) throws SQLException {
        Outcome o = run(new Proto.Writer().message(2, sql.getBytes(java.nio.charset.StandardCharsets.UTF_8)), 0);
        return new Prepared(o.statementId, last(o).columns, o.params);
    }

    public Result execute(Prepared st, Object[] args, int deadlineMs) throws SQLException {
        int n = args == null ? 0 : args.length;
        if (n != st.params.size()) {
            throw new SQLException("the statement takes " + st.params.size() + " parameters, not " + n, "07001");
        }
        Proto.Writer q = new Proto.Writer();
        q.tag(3, 0);
        q.varint(st.id);
        if (n > 0) {
            Rows.Params p = Rows.encode(args);
            long[] scales = new long[n];
            for (int i = 0; i < n; i++) {
                scales[i] = st.params.get(i).scale;
            }
            q.packed(5, p.types).bytes(6, p.body).packed(7, scales);
        }
        return last(run(q, deadlineMs));
    }

    public void closeStatement(Prepared st) throws SQLException {
        Proto.Writer q = new Proto.Writer();
        q.tag(4, 0);
        q.varint(st.id);
        run(q, 0);
    }

    /** Ends the session: an open transaction rolls back. */
    @Override
    public void close() throws SQLException {
        if (closed) {
            return;
        }
        closed = true;
        try {
            if (!conn.isClosed()) {
                NativeConnection.Pending p = conn.send(0, NativeConnection.REQUEST,
                        new Proto.Writer().message(2, new Proto.Writer().uint(1, channel).toBytes()).toBytes());
                conn.take(p, 0);
            }
        } finally {
            conn.freeChannel(channel);
        }
    }
}
