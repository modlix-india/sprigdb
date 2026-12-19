package io.sprigdb.jdbc;

import java.io.BufferedInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.SQLRecoverableException;
import java.sql.SQLTransientConnectionException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;

/**
 * The smart driver (SE2495-SE2499) against scripted native servers: URL seeds and options, the layout, redirects, the
 * relay fallback, the socket rule, failover, the retry rules, the lost-transaction guard and the JDBC exception
 * classes. Run as a main class; exits 1 on a failure.
 */
public final class ClusterTest {
    private ClusterTest() {}

    static void check(boolean ok, String what) {
        if (!ok) {
            throw new AssertionError(what);
        }
    }

    /** One scripted node: a BEARER login, layout answers, and SQL answered with Done (or an error) by text. */
    static final class Node implements AutoCloseable {
        final ServerSocket ss;
        final String addr;
        volatile String redirectTo;
        volatile Layout layout;
        final Map<String, ServerError> errs = new HashMap<>();
        volatile String hangOn;
        final List<Socket> conns = new ArrayList<>();
        int logins, redirected, nextStmt;
        final List<Map<String, String>> hellos = new ArrayList<>();
        final List<String> sqls = new ArrayList<>();
        final Map<Integer, Boolean> prepared = new HashMap<>();
        /** Frozen (as SIGSTOP): sockets stay open, nothing is answered, a new connection is accepted and never served. */
        volatile boolean frozen;
        /** Answers to OpenChannel wait this long. */
        volatile int openDelayMs;
        /** OpenChannel is answered with this error. */
        volatile ServerError refuseOpens;
        /** OpenChannel requests seen; CloseChannel requests seen (their channels). */
        int opens;
        final List<Integer> closes = new ArrayList<>();
        /** A refused login's socket: watched for the client's close (1 s), counted closed or leaked. */
        volatile boolean watchLeak;
        int clientClosed, leaked;
        /** SQL answered, the first time, with a retryable error and the channel's end in one write. */
        final Set<String> endAfterError = new HashSet<>();
        /** review19: reader sockets (sprig_read_from) answer nothing; logins answered late; HELD answered on release. */
        volatile boolean freezeReaders;
        volatile int loginDelayMs;
        volatile boolean release;
        /** review19 L10: after a channel opens, nothing more is read from that socket (a peer that stopped reading). */
        volatile boolean stopAfterOpen;

        Node() throws IOException {
            this(new ServerSocket(0, 128, InetAddress.getLoopbackAddress()));
        }

        Node(ServerSocket listener) {
            ss = listener;
            addr = "127.0.0.1:" + ss.getLocalPort();
            Thread t = new Thread(() -> {
                while (true) {
                    try {
                        Socket s = ss.accept();
                        synchronized (this) {
                            conns.add(s);
                        }
                        Thread c = new Thread(() -> serve(s));
                        c.setDaemon(true);
                        c.start();
                    } catch (IOException e) {
                        return;
                    }
                }
            });
            t.setDaemon(true);
            t.start();
        }

        /** Stops the node: its listener and every connection (as kill -9). */
        @Override
        public void close() throws IOException {
            ss.close();
            synchronized (this) {
                for (Socket s : conns) {
                    s.close();
                }
                conns.clear();
            }
        }

        synchronized int count(String sql) {
            int n = 0;
            for (String s : sqls) {
                if (s.equals(sql)) {
                    n++;
                }
            }
            return n;
        }

        static void write(OutputStream out, int kind, int flags, int channel, int request, byte[] body) throws IOException {
            ByteBuffer h = ByteBuffer.allocate(12 + body.length).order(ByteOrder.LITTLE_ENDIAN);
            h.putInt(body.length).put((byte) kind).put((byte) flags).putShort((short) channel).putInt(request).put(body);
            synchronized (out) {
                out.write(h.array());
                out.flush();
            }
        }

        static NativeConnection.Frame read(DataInputStream in) throws IOException {
            byte[] h = new byte[12];
            in.readFully(h);
            ByteBuffer b = ByteBuffer.wrap(h).order(ByteOrder.LITTLE_ENDIAN);
            int len = b.getInt();
            int kind = b.get() & 0xFF, flags = b.get() & 0xFF, channel = b.getShort() & 0xFFFF, request = b.getInt();
            byte[] body = new byte[len];
            in.readFully(body);
            return new NativeConnection.Frame(kind, flags, channel, request, body);
        }

        static byte[] error(int code, boolean retryable, String leader) {
            return new Proto.Writer().uint(1, code).str(3, "HY000").str(4, "error " + code).bool(5, retryable)
                    .str(7, leader).toBytes();
        }

        static byte[] layoutBody(Layout l) {
            Proto.Writer w = new Proto.Writer().str(1, l.node());
            for (Layout.UnitLayout u : l.units()) {
                Proto.Writer x = new Proto.Writer().uint(1, u.unit()).str(2, u.leader());
                u.voters().forEach(v -> x.str(3, v));
                u.learners().forEach(v -> x.str(4, v));
                w.message(2, x.toBytes());
            }
            return w.toBytes();
        }

        /** Holds a frozen node's socket (answering nothing) until the node closes. */
        void hold() {
            while (!ss.isClosed()) {
                try {
                    Thread.sleep(20);
                } catch (InterruptedException e) {
                    return;
                }
            }
        }

        static byte[] frame(int kind, int flags, int channel, int request, byte[] body) {
            ByteBuffer h = ByteBuffer.allocate(12 + body.length).order(ByteOrder.LITTLE_ENDIAN);
            h.putInt(body.length).put((byte) kind).put((byte) flags).putShort((short) channel).putInt(request).put(body);
            return h.array();
        }

        static int channelOf(byte[] body) {
            for (Proto.Field y : Proto.fields(body)) {
                if (y.num == 1) {
                    return (int) y.u;
                }
            }
            return 0;
        }

        void serve(Socket s) {
            if (frozen) {
                hold();
                try {
                    s.close();
                } catch (IOException ignored) {
                    // closing
                }
                return;
            }
            try (s) {
                DataInputStream in = new DataInputStream(new BufferedInputStream(s.getInputStream()));
                OutputStream out = s.getOutputStream();
                in.readFully(new byte[8]);
                NativeConnection.Frame f = read(in);
                Map<String, String> attrs = new HashMap<>();
                for (Proto.Field x : Proto.fields(f.body())) {
                    if (x.num == 6) {
                        String k = "", v = "";
                        for (Proto.Field y : Proto.fields(x.bytes)) {
                            if (y.num == 1) {
                                k = y.str();
                            } else if (y.num == 2) {
                                v = y.str();
                            }
                        }
                        attrs.put(k, v);
                    }
                }
                synchronized (this) {
                    hellos.add(attrs);
                }
                write(out, NativeConnection.WELCOME, 0, 0, f.request(), new Proto.Writer().uint(1, 1).uint(5, 7).uint(7, 64).toBytes());
                f = read(in);
                String to = redirectTo;
                if (to != null && "1".equals(attrs.get("sprig_redirect"))) {
                    synchronized (this) {
                        redirected++;
                    }
                    write(out, NativeConnection.ERROR, NativeConnection.FLAG_LAST, 0, f.request(), error(39502, true, to));
                    if (watchLeak) {
                        s.setSoTimeout(1000);
                        boolean eof;
                        try {
                            eof = in.read() < 0;
                        } catch (java.net.SocketTimeoutException e) {
                            eof = false;
                        }
                        synchronized (this) {
                            if (eof) {
                                clientClosed++;
                            } else {
                                leaked++;
                            }
                        }
                    }
                    return;
                }
                synchronized (this) {
                    logins++;
                }
                if (loginDelayMs > 0) {
                    try {
                        Thread.sleep(loginDelayMs);
                    } catch (InterruptedException e) {
                        return;
                    }
                }
                write(out, NativeConnection.AUTH_OK, 0, 0, f.request(), new Proto.Writer().str(2, "acme").str(3, "app").toBytes());
                Map<Integer, Boolean> inTxn = new HashMap<>();
                Set<Integer> open = new HashSet<>();
                while (true) {
                    f = read(in);
                    if (frozen || (freezeReaders && attrs.containsKey("sprig_read_from"))) {
                        hold();
                        return;
                    }
                    if (f.kind() == NativeConnection.PING) {
                        write(out, NativeConnection.PONG, 0, f.channel(), f.request(), f.body());
                    } else if (f.kind() == NativeConnection.GOAWAY) {
                        return;
                    } else if (f.kind() == NativeConnection.REQUEST) {
                        for (Proto.Field x : Proto.fields(f.body())) {
                            if (x.num == 1) {
                                int ch = channelOf(x.bytes);
                                synchronized (this) {
                                    opens++;
                                }
                                int d = openDelayMs;
                                if (d > 0) {
                                    try {
                                        Thread.sleep(d);
                                    } catch (InterruptedException e) {
                                        return;
                                    }
                                }
                                ServerError r = refuseOpens;
                                if (r != null) {
                                    write(out, NativeConnection.ERROR, NativeConnection.FLAG_LAST, 0, f.request(),
                                            error(r.getErrorCode(), r.retryable, r.leader));
                                } else if (!open.add(ch)) {
                                    // As the gateway (native/conn.rs): a channel open already is refused.
                                    write(out, NativeConnection.ERROR, NativeConnection.FLAG_LAST, 0, f.request(),
                                            new Proto.Writer().uint(1, 39150).str(3, "HY000")
                                                    .str(4, "channel " + ch + " is open already").toBytes());
                                } else {
                                    done(out, 0, f.request(), 0, false);
                                    if (stopAfterOpen) {
                                        hold();
                                        return;
                                    }
                                }
                            } else if (x.num == 2) {
                                int ch = channelOf(x.bytes);
                                synchronized (this) {
                                    closes.add(ch);
                                }
                                if (open.remove(ch)) {
                                    done(out, 0, f.request(), 0, false);
                                } else {
                                    write(out, NativeConnection.ERROR, NativeConnection.FLAG_LAST, 0, f.request(),
                                            new Proto.Writer().uint(1, 39150).str(3, "HY000")
                                                    .str(4, "channel " + ch + " isn't open").toBytes());
                                }
                            } else if (x.num == 4) {
                                Layout l = layout;
                                if (l == null) {
                                    write(out, NativeConnection.ERROR, NativeConnection.FLAG_LAST, 0, f.request(), error(1047, false, ""));
                                } else {
                                    write(out, NativeConnection.LAYOUT, NativeConnection.FLAG_LAST, 0, f.request(), layoutBody(l));
                                }
                            } else if (x.num == 3 && sql(s, out, f, x.bytes, inTxn, open)) {
                                return;
                            }
                        }
                    }
                }
            } catch (IOException e) {
                // the client or the test closed it
            }
        }

        static void done(OutputStream out, int ch, int id, int stmt, boolean inTxn) throws IOException {
            write(out, NativeConnection.DONE, NativeConnection.FLAG_LAST, ch, id,
                    new Proto.Writer().uint(1, 1).uint(4, stmt).bool(8, inTxn).toBytes());
        }

        /** Answers one SqlRequest; true when the socket was closed. */
        boolean sql(Socket s, OutputStream out, NativeConnection.Frame f, byte[] body, Map<Integer, Boolean> inTxn,
                Set<Integer> open) throws IOException {
            for (Proto.Field x : Proto.fields(body)) {
                int ch = f.channel();
                switch (x.num) {
                    case 1 -> {
                        String q = x.str();
                        ServerError e;
                        boolean hang, endAfter;
                        synchronized (this) {
                            sqls.add(q);
                            e = errs.get(q);
                            hang = q.equals(hangOn);
                            endAfter = endAfterError.remove(q);
                        }
                        if (q.equals("HELD")) {
                            int id = f.request();
                            boolean tx = inTxn.getOrDefault(ch, false);
                            Thread t = new Thread(() -> {
                                try {
                                    while (!release) {
                                        Thread.sleep(5);
                                    }
                                    done(out, ch, id, 0, tx);
                                } catch (Exception ignored) {
                                    // the connection went
                                }
                            });
                            t.setDaemon(true);
                            t.start();
                            return false;
                        }
                        if (q.equals("SELECT SLEEP4")) {
                            // A long statement: answered later, while this connection's frames (pings) are still read.
                            int id = f.request();
                            boolean tx = inTxn.getOrDefault(ch, false);
                            Thread t = new Thread(() -> {
                                try {
                                    Thread.sleep(4000);
                                    done(out, ch, id, 0, tx);
                                } catch (Exception ignored) {
                                    // the connection went
                                }
                            });
                            t.setDaemon(true);
                            t.start();
                            return false;
                        }
                        if (endAfter) {
                            // The request's own retryable answer, then the channel's end (Error on (ch, 0)), in one
                            // write: the client reads both before the waiting thread runs.
                            byte[] a = frame(NativeConnection.ERROR, NativeConnection.FLAG_LAST, ch, f.request(),
                                    error(1213, true, ""));
                            byte[] b = frame(NativeConnection.ERROR, NativeConnection.FLAG_LAST, ch, 0, error(39502, true, ""));
                            byte[] both = new byte[a.length + b.length];
                            System.arraycopy(a, 0, both, 0, a.length);
                            System.arraycopy(b, 0, both, a.length, b.length);
                            synchronized (out) {
                                out.write(both);
                                out.flush();
                            }
                            open.remove(ch);
                            return false;
                        }
                        if (hang) {
                            s.close();
                            return true;
                        }
                        if (e != null) {
                            write(out, NativeConnection.ERROR, NativeConnection.FLAG_LAST, ch, f.request(),
                                    error(e.getErrorCode(), e.retryable, e.leader));
                            return false;
                        }
                        String u = q.toUpperCase(Locale.ROOT);
                        if (u.startsWith("BEGIN") || u.startsWith("START TRANSACTION")) {
                            inTxn.put(ch, true);
                        } else if (u.startsWith("COMMIT") || u.startsWith("ROLLBACK")) {
                            inTxn.put(ch, false);
                        }
                        done(out, ch, f.request(), 0, inTxn.getOrDefault(ch, false));
                    }
                    case 2 -> {
                        int id;
                        synchronized (this) {
                            sqls.add("PREPARE " + x.str());
                            id = ++nextStmt;
                            prepared.put(id, true);
                        }
                        done(out, ch, f.request(), id, inTxn.getOrDefault(ch, false));
                    }
                    case 3 -> {
                        boolean known;
                        synchronized (this) {
                            sqls.add("EXECUTE");
                            known = prepared.containsKey((int) x.u);
                        }
                        if (!known) {
                            write(out, NativeConnection.ERROR, NativeConnection.FLAG_LAST, ch, f.request(), error(1243, false, ""));
                        } else {
                            done(out, ch, f.request(), 0, inTxn.getOrDefault(ch, false));
                        }
                    }
                    default -> done(out, ch, f.request(), 0, inTxn.getOrDefault(ch, false));
                }
            }
            return false;
        }
    }

    static NativeConnection.Options base() {
        return new NativeConnection.Options("127.0.0.1", 1, "acme", null, "t", false, null, 2000);
    }

    static Cluster.Options opts() {
        Cluster.Options d = Cluster.Options.defaults();
        return new Cluster.Options(d.maxSocketsPerNode(), d.sessionsPerSocket(), d.socketRequestsPerS(), 3000, d.retries());
    }

    static Layout placed(String leader, List<String> voters, List<String> learners) {
        return new Layout(leader, List.of(new Layout.UnitLayout(9, leader, voters, learners)));
    }

    static void urlSeedsAndOptions() throws SQLException {
        SprigDriver.Url u = SprigDriver.Url.parse(
                "jdbc:sprig://h1:1,h2,[::1]:3/shop?tls=off&readFrom=nearest&maxLagMs=250&maxSocketsPerNode=2&failoverTimeout=5000",
                null);
        check(u.hosts().equals("h1:1,h2,[::1]:3") && "shop".equals(u.database()), "hosts " + u);
        List<String> seeds = new ArrayList<>();
        for (String a : u.hosts().split(",")) {
            seeds.add(NativeConnection.HostPort.parse(a).toString());
        }
        check(seeds.equals(List.of("h1:1", "h2:54726", "[::1]:3")), "seeds " + seeds);
        check(u.smart() && u.readFrom().equals(new Cluster.ReadFrom("nearest", 250)), "readFrom " + u.readFrom());
        check(u.readFrom().attributes().equals(Map.of("sprig_read_from", "nearest", "sprig_max_lag_ms", "250")), "attrs");
        Cluster.Options o = u.options();
        check(o.maxSocketsPerNode() == 2 && o.sessionsPerSocket() == 16 && o.failoverTimeoutMs() == 5000, "options " + o);
        check(!SprigDriver.Url.parse("jdbc:sprig://h1/db?smart=off", null).smart(), "smart=off");
        try {
            SprigDriver.Url.parse("jdbc:sprig://h1/db?readFrom=x", null).readFrom();
            check(false, "a bad readFrom passed");
        } catch (SQLException expected) {
            // refused
        }
    }

    static void layoutRequest() throws Exception {
        try (Node n = new Node()) {
            n.layout = placed("a:1", List.of("a:1", "b:2"), List.of("c:3"));
            NativeConnection c = new NativeConnection(base().at(n.addr, Map.of()));
            Layout l = c.layout();
            check(l.node().equals("a:1") && l.units().size() == 1 && l.units().get(0).unit() == 9
                    && l.units().get(0).voters().equals(List.of("a:1", "b:2"))
                    && l.units().get(0).learners().equals(List.of("c:3")), "layout " + l);
            n.layout = null;
            check(c.layout() == null, "an older server: no layout");
            check(c.openSessions() == 0, "sessions");
            c.close();
        }
    }

    static void redirectFollowed() throws Exception {
        try (Node n1 = new Node(); Node n2 = new Node()) {
            n1.redirectTo = n2.addr;
            n2.layout = placed(n2.addr, List.of(n1.addr, n2.addr), List.of());
            try (Cluster cl = new Cluster(n1.addr + "," + n2.addr, base(), opts())) {
                check(cl.layout().leader().equals(n2.addr) && !cl.layout().relayed(), "layout " + cl.layout());
                ClusterSession s = cl.session("db");
                s.query("SELECT 1", null, 0);
                check(n2.addr.equals(s.node()) && n2.count("SELECT 1") == 1, "on " + s.node());
                check(n1.logins == 0 && n1.redirected == 1 && "1".equals(n1.hellos.get(0).get("sprig_redirect")),
                        "n1 " + n1.logins + " " + n1.hellos);
            }
        }
    }

    static void relayFallback() throws Exception {
        try (Node n1 = new Node()) {
            Node dead = new Node();
            String gone = dead.addr;
            dead.close();
            n1.redirectTo = gone;
            n1.layout = new Layout(gone, List.of(new Layout.UnitLayout(9, gone, List.of(gone), List.of())));
            try (Cluster cl = new Cluster(n1.addr, base(), opts())) {
                check(cl.layout().relayed() && cl.layout().leader().equals(n1.addr), "layout " + cl.layout());
                ClusterSession s = cl.session(null);
                check(n1.addr.equals(s.node()), "on " + s.node());
                check(n1.hellos.stream().anyMatch(h -> !h.containsKey("sprig_redirect")), "no relayed login");
            }
        }
    }

    static List<Integer> sessionsAt(Cluster cl, String addr) {
        List<Integer> out = new ArrayList<>();
        for (Cluster.SocketStatus s : cl.sockets()) {
            if (s.addr().equals(addr) && s.readFrom().isEmpty()) {
                out.add(s.sessions());
            }
        }
        return out;
    }

    static void burst(Cluster cl, int n) throws Exception {
        CountDownLatch go = new CountDownLatch(1);
        List<Thread> ts = new ArrayList<>();
        AtomicReference<Exception> err = new AtomicReference<>();
        for (int i = 0; i < n; i++) {
            Thread t = new Thread(() -> {
                try {
                    go.await();
                    cl.session(null);
                } catch (Exception e) {
                    err.set(e);
                }
            });
            t.start();
            ts.add(t);
        }
        go.countDown();
        for (Thread t : ts) {
            t.join();
        }
        if (err.get() != null) {
            throw err.get();
        }
    }

    static void socketsSpread() throws Exception {
        try (Node n = new Node()) {
            try (Cluster cl = new Cluster(n.addr, base(), opts())) {
                burst(cl, 40);
                List<Integer> got = sessionsAt(cl, n.addr);
                check(got.size() == 3 && got.stream().mapToInt(Integer::intValue).sum() == 40
                        && got.stream().allMatch(k -> k <= 16), "16 per socket: " + got);
            }
            Cluster.Options o = opts();
            try (Cluster cl = new Cluster(n.addr, base(),
                    new Cluster.Options(2, o.sessionsPerSocket(), o.socketRequestsPerS(), o.failoverTimeoutMs(), o.retries()))) {
                burst(cl, 40);
                List<Integer> got = sessionsAt(cl, n.addr);
                check(got.size() == 2 && got.get(0) + got.get(1) == 40 && got.get(0) <= 21 && got.get(1) <= 21, "cap 2: " + got);
            }
        }
    }

    /** n1 leads and n2 redirects there; promote() kills n1 and makes n2 the leader. */
    static final class Two implements AutoCloseable {
        final Node n1 = new Node(), n2 = new Node();
        final List<String> voters = List.of(n1.addr, n2.addr);

        Two() throws IOException {
            n1.layout = placed(n1.addr, voters, List.of());
            n2.layout = placed(n1.addr, voters, List.of());
            n2.redirectTo = n1.addr;
        }

        void promote() throws Exception {
            n1.close();
            n2.redirectTo = null;
            n2.layout = placed(n2.addr, voters, List.of());
            Thread.sleep(50);
        }

        @Override
        public void close() throws IOException {
            n1.close();
            n2.close();
        }
    }

    static void reopenAndPrepareAgain() throws Exception {
        try (Two t = new Two(); Cluster cl = new Cluster(t.n2.addr + "," + t.n1.addr, base(), opts())) {
            ClusterSession s = cl.session("db");
            check(t.n1.addr.equals(s.node()), "on " + s.node());
            NativeSession.Prepared st = s.prepare("UPDATE t SET v = 1");
            s.execute(st, new Object[0], 0);
            s.readAfter(new byte[] {1, 2});
            t.promote();
            long start = System.nanoTime();
            s.execute(st, new Object[0], 0);
            check(t.n2.addr.equals(s.node()) && cl.layout().leader().equals(t.n2.addr), "on " + s.node());
            check(t.n2.count("PREPARE UPDATE t SET v = 1") == 1 && t.n2.count("EXECUTE") == 1, "n2 " + t.n2.sqls);
            System.out.println("  reopened after " + (System.nanoTime() - start) / 1_000_000 + " ms");
        }
    }

    static void retryRules() throws Exception {
        try (Node n = new Node(); Cluster cl = new Cluster(n.addr, base(), opts())) {
            n.errs.put("SELECT busy", new ServerError("busy", "HY000", 39788, "", true, 0, ""));
            n.errs.put("SELECT bad", new ServerError("bad", "42000", 1064, "", false, 0, ""));
            ClusterSession s = cl.session(null);
            try {
                s.query("SELECT busy", null, 0);
                check(false, "busy passed");
            } catch (ServerError e) {
                check(e.getErrorCode() == 39788 && n.count("SELECT busy") == 4, "retryable outside: ran " + n.count("SELECT busy"));
            }
            try {
                s.query("SELECT bad", null, 0);
                check(false, "bad passed");
            } catch (ServerError e) {
                check(n.count("SELECT bad") == 1, "not retryable");
            }
            s.query("BEGIN", null, 0);
            try {
                s.query("SELECT busy", null, 0);
                check(false, "busy passed in a transaction");
            } catch (ServerError e) {
                check(n.count("SELECT busy") == 5, "inside a transaction: ran " + n.count("SELECT busy"));
            }
            s.query("ROLLBACK", null, 0);
            n.hangOn = "UPDATE hang";
            try {
                s.query("UPDATE hang", null, 0);
                check(false, "hang passed");
            } catch (SQLTransientConnectionException e) {
                check(n.count("UPDATE hang") == 1, "broken socket: ran " + n.count("UPDATE hang"));
            }
            s.query("SELECT 1", null, 0);
        }
    }

    static void lostTransaction() throws Exception {
        try (Two t = new Two(); Cluster cl = new Cluster(t.n1.addr + "," + t.n2.addr, base(), opts())) {
            ClusterSession s = cl.session(null);
            s.query("BEGIN", null, 0);
            s.query("UPDATE a", null, 0);
            t.promote();
            try {
                s.query("UPDATE b", null, 0);
                check(false, "UPDATE b ran after the loss");
            } catch (SQLRecoverableException e) {
                check(e.getErrorCode() == 39502 && t.n2.count("UPDATE b") == 0, "guard " + e);
            }
            s.query("ROLLBACK", null, 0);
            s.query("UPDATE c", null, 0);
            check(t.n2.count("UPDATE c") == 1, "after ROLLBACK");
        }
    }

    static void readersOnACopy() throws Exception {
        try (Node n1 = new Node(); Node n2 = new Node(); Node n3 = new Node()) {
            Layout l = placed(n1.addr, List.of(n1.addr, n2.addr), List.of(n3.addr));
            n1.layout = l;
            n2.layout = l;
            n3.layout = l;
            try (Cluster cl = new Cluster(n1.addr, base(), opts())) {
                Map<String, Integer> on = new HashMap<>();
                for (int i = 0; i < 4; i++) {
                    on.merge(cl.reader(null, new Cluster.ReadFrom("follower", 0)).node(), 1, Integer::sum);
                }
                check(!on.containsKey(n1.addr) && on.values().stream().mapToInt(Integer::intValue).sum() == 4, "readers " + on);
                check("follower".equals(n3.hellos.get(0).get("sprig_read_from")), "n3 " + n3.hellos);
            }
        }
    }

    /** JDBC: connections are channels of one cluster; a lost transaction can't commit silently or restart by itself. */
    static void jdbcConnections() throws Exception {
        try (Two t = new Two()) {
            String url = "jdbc:sprig://" + t.n2.addr + "," + t.n1.addr + "/db?tls=off&token=t&user=acme&failoverTimeout=3000";
            List<Connection> cs = new ArrayList<>();
            for (int i = 0; i < 20; i++) {
                cs.add(DriverManager.getConnection(url));
            }
            for (Connection c : cs) {
                try (Statement st = c.createStatement()) {
                    st.executeUpdate("UPDATE x");
                }
            }
            Cluster cl = cs.get(0).unwrap(ClusterSession.class).cluster();
            List<Integer> got = sessionsAt(cl, t.n1.addr);
            check(got.size() == 2 && got.stream().mapToInt(Integer::intValue).sum() == 20 && t.n2.logins == 0, "sockets " + got);
            Connection c = cs.get(0);
            c.setAutoCommit(false);
            try (Statement st = c.createStatement()) {
                st.executeUpdate("UPDATE in_tx");
                t.promote();
                try {
                    st.executeUpdate("UPDATE more");
                    check(false, "a statement of the lost transaction ran");
                } catch (SQLRecoverableException e) {
                    check(t.n2.count("UPDATE more") == 0 && t.n2.count("BEGIN") == 0, "guard");
                }
                try {
                    c.commit();
                    check(false, "a lost transaction committed");
                } catch (SQLRecoverableException e) {
                    check(t.n2.count("COMMIT") == 0, "no COMMIT sent");
                }
                c.rollback();
                st.executeUpdate("UPDATE again");
                c.commit();
                check(t.n2.count("UPDATE again") == 1 && t.n2.count("COMMIT") == 1, "after ROLLBACK " + t.n2.sqls);
            }
            for (Connection x : cs) {
                x.close();
            }
            SprigDriver.closeClusters();
        }
    }

    // ---- review18 part B (driverfix) ----

    /** #1: an open stopped by an interrupt closes its channel behind it, so the number can be opened again. */
    static void cancelledOpenClosesItsChannel() throws Exception {
        try (Node n = new Node()) {
            NativeConnection c = new NativeConnection(base().at(n.addr, Map.of()));
            n.openDelayMs = 400;
            AtomicReference<Object> got = new AtomicReference<>("nothing");
            Thread t = new Thread(() -> {
                try {
                    got.set(c.session(null));
                } catch (SQLException e) {
                    got.set(e);
                }
            });
            t.start();
            Thread.sleep(100);
            t.interrupt();
            t.join(3000);
            check(got.get() instanceof SQLException, "the open wasn't interrupted: " + got.get());
            n.openDelayMs = 0;
            for (int i = 0; i < 3; i++) {
                try {
                    c.session(null);
                } catch (SQLException e) {
                    check(false, "an open after the interrupted one was refused: " + e.getMessage());
                }
            }
            synchronized (n) {
                check(n.closes.contains(1), "no CloseChannel for the interrupted open's channel: " + n.closes);
            }
            c.close();
        }
    }

    /** #3: a leader that freezes (no RST, no FIN) is left within the liveness timeout; sessions serve on the new one. */
    static void frozenLeaderIsLeft() throws Exception {
        try (Two t = new Two(); Cluster cl = new Cluster(t.n1.addr + "," + t.n2.addr, base(), opts())) {
            List<ClusterSession> ss = new ArrayList<>();
            for (int i = 0; i < 8; i++) {
                ClusterSession s = cl.session(null);
                s.query("SELECT 1", null, 0);
                check(t.n1.addr.equals(s.node()), "on " + s.node());
                ss.add(s);
            }
            t.n1.frozen = true;
            long t0 = System.nanoTime();
            Thread elect = new Thread(() -> {
                try {
                    Thread.sleep(300);
                } catch (InterruptedException e) {
                    return;
                }
                t.n2.redirectTo = null;
                t.n2.layout = placed(t.n2.addr, t.voters, List.of());
            });
            elect.start();
            long[] back = new long[8];
            List<Thread> ws = new ArrayList<>();
            for (int i = 0; i < 8; i++) {
                int k = i;
                ClusterSession s = ss.get(i);
                Thread w = new Thread(() -> {
                    while (System.nanoTime() - t0 < 8_000_000_000L) {
                        try {
                            s.query("SELECT 1", null, 0);
                            if (t.n2.addr.equals(s.node())) {
                                back[k] = System.nanoTime() - t0;
                                return;
                            }
                        } catch (SQLException e) {
                            // the application tries again
                        }
                    }
                });
                w.setDaemon(true);
                w.start();
                ws.add(w);
            }
            for (Thread w : ws) {
                w.join(Math.max(1, 9000 - (System.nanoTime() - t0) / 1_000_000));
            }
            List<Long> ms = new ArrayList<>();
            long max = 0;
            for (long b : back) {
                ms.add(b / 1_000_000);
                max = b == 0 ? Long.MAX_VALUE : Math.max(max, b);
            }
            System.out.println("  back on the new leader after (ms) " + ms);
            check(max <= 3_500_000_000L, "sessions not back on the new leader within 3.5 s of the freeze (ms, 0 = never): " + ms);
        }
    }

    /**
     * #3: when one socket to a frozen node closes silent, the node's other sockets close too: sessions on a socket idle
     * at the freeze don't wait for their own liveness timeout (live D2 frozen, Go round 2: 4.3 s).
     */
    static void silentNodesIdleSocketsClose() throws Exception {
        Cluster.Options d = Cluster.Options.defaults();
        Cluster.Options o = new Cluster.Options(d.maxSocketsPerNode(), 4, d.socketRequestsPerS(), 3000, d.retries());
        try (Two t = new Two(); Cluster cl = new Cluster(t.n1.addr + "," + t.n2.addr, base(), o)) {
            List<ClusterSession> ss = new ArrayList<>();
            for (int i = 0; i < 8; i++) {
                ClusterSession s = cl.session(null);
                s.query("SELECT 1", null, 0);
                check(t.n1.addr.equals(s.node()), "on " + s.node());
                ss.add(s);
            }
            check(cl.sockets().size() == 2, "want 2 sockets of 4: " + cl.sockets());
            t.n2.redirectTo = null;
            t.n2.layout = placed(t.n2.addr, t.voters, List.of());
            t.n1.frozen = true;
            long t0 = System.nanoTime();
            java.util.concurrent.atomic.AtomicLong seen = new java.util.concurrent.atomic.AtomicLong();
            long[] back = new long[8];
            List<Thread> ws = new ArrayList<>();
            for (int i = 0; i < 8; i++) {
                int k = i;
                ClusterSession s = ss.get(i);
                Thread w = new Thread(() -> {
                    // Sessions 4-7 (the second socket) stay idle until the node is found silent.
                    while (k >= 4 && seen.get() == 0 && System.nanoTime() - t0 < 8_000_000_000L) {
                        Thread.onSpinWait();
                    }
                    while (System.nanoTime() - t0 < 8_000_000_000L) {
                        try {
                            s.query("SELECT 1", null, 0);
                            if (t.n2.addr.equals(s.node())) {
                                back[k] = System.nanoTime() - t0;
                                return;
                            }
                        } catch (SQLException e) {
                            seen.compareAndSet(0, System.nanoTime() - t0);
                        }
                    }
                });
                w.setDaemon(true);
                w.start();
                ws.add(w);
            }
            for (Thread w : ws) {
                w.join(Math.max(1, 9000 - (System.nanoTime() - t0) / 1_000_000));
            }
            List<Long> ms = new ArrayList<>();
            long max = 0;
            for (long b : back) {
                ms.add(b / 1_000_000);
                max = b == 0 ? Long.MAX_VALUE : Math.max(max, b);
            }
            System.out.println("  silent after " + seen.get() / 1_000_000 + " ms; back after (ms) " + ms);
            check(seen.get() > 0 && max <= seen.get() + 1_000_000_000L,
                    "sessions not back within 1 s of the node found silent (" + seen.get() / 1_000_000 + " ms): " + ms);
        }
    }

    /** #3: a statement running 4 s on a node that answers pings isn't cut by the liveness check. */
    static void longStatementIsNotCut() throws Exception {
        try (Node n = new Node()) {
            n.layout = placed(n.addr, List.of(n.addr), List.of());
            try (Cluster cl = new Cluster(n.addr, base(), opts())) {
                ClusterSession s = cl.session(null);
                long t0 = System.nanoTime();
                s.query("SELECT SLEEP4", null, 0);
                long ms = (System.nanoTime() - t0) / 1_000_000;
                check(ms >= 3900 && n.logins == 1 && cl.sockets().size() == 1, "long statement: " + ms + " ms, "
                        + n.logins + " logins, sockets " + cl.sockets());
            }
        }
    }

    /** #4: ROLLBACK TO SAVEPOINT after a loss is refused and leaves the guard up. */
    static void savepointRollbackKeepsTheGuard() throws Exception {
        try (Two t = new Two(); Cluster cl = new Cluster(t.n1.addr + "," + t.n2.addr, base(), opts())) {
            ClusterSession s = cl.session(null);
            s.query("BEGIN", null, 0);
            s.query("SAVEPOINT a", null, 0);
            s.query("UPDATE a", null, 0);
            t.promote();
            try {
                s.query("ROLLBACK TO SAVEPOINT a", null, 0);
                check(false, "ROLLBACK TO SAVEPOINT ran after the loss (it lifted the guard)");
            } catch (SQLRecoverableException e) {
                check(e.getErrorCode() == 39502 && t.n2.count("ROLLBACK TO SAVEPOINT a") == 0, "guard " + e);
            }
            try {
                s.query("UPDATE b", null, 0);
                check(false, "UPDATE b ran alone after the lost transaction");
            } catch (SQLRecoverableException e) {
                check(t.n2.count("UPDATE b") == 0, "guard " + e);
            }
            check(ClusterSession.restartsTransaction("ROLLBACK") && ClusterSession.restartsTransaction("rollback work")
                    && ClusterSession.restartsTransaction("ROLLBACK AND NO CHAIN")
                    && !ClusterSession.restartsTransaction("ROLLBACK WORK TO a")
                    && !ClusterSession.restartsTransaction("rollback to savepoint x")
                    && !ClusterSession.restartsTransaction("rollback\tTO x"), "the matcher");
            s.query("ROLLBACK", null, 0);
            s.query("UPDATE c", null, 0);
            check(t.n2.count("UPDATE c") == 1, "after ROLLBACK");
        }
    }

    /** #5: a leader refusing opens (no new leader named) costs a few logins with a backoff, and no socket past the cap. */
    static void refusedOpensBackOffUnderTheCap() throws Exception {
        try (Node n = new Node()) {
            n.layout = placed(n.addr, List.of(n.addr), List.of());
            try (Cluster cl = new Cluster(n.addr, base(), new Cluster.Options(4, 16, 100_000, 1000, 3))) {
                int logins0 = n.logins;
                n.refuseOpens = new ServerError("draining", "HY000", 39000, "", true, 0, "");
                long t0 = System.nanoTime();
                try {
                    cl.session(null);
                    check(false, "a refused open passed");
                } catch (SQLException expected) {
                    // refused until failoverTimeout
                }
                long ms = (System.nanoTime() - t0) / 1_000_000;
                int logins = n.logins - logins0, socks = cl.sockets().size();
                System.out.println("  refused (no leader): " + logins + " logins, " + socks + " sockets in " + ms + " ms");
                check(logins <= 15 && socks <= 4, "a refused open: " + logins + " logins and " + socks + " sockets in " + ms + " ms");
                // A refusal naming the current leader: no tight loop either.
                n.refuseOpens = new ServerError("moved", "HY000", 39502, "", true, 0, n.addr);
                int opens0 = n.opens;
                t0 = System.nanoTime();
                try {
                    cl.session(null);
                    check(false, "a refused open passed");
                } catch (SQLException expected) {
                    // refused until failoverTimeout
                }
                ms = (System.nanoTime() - t0) / 1_000_000;
                int opens = n.opens - opens0;
                System.out.println("  refused (the leader itself named): " + opens + " opens in " + ms + " ms");
                check(opens <= 30, "a refusal naming the current leader: " + opens + " opens in " + ms + " ms");
            }
        }
    }

    /** #6: after close() a session in use fails; nothing logs in again or opens a socket. */
    static void closeStopsReopening() throws Exception {
        try (Node n = new Node()) {
            n.layout = placed(n.addr, List.of(n.addr), List.of());
            Cluster cl = new Cluster(n.addr, base(), opts());
            ClusterSession s = cl.session(null);
            s.query("SELECT 1", null, 0);
            int logins = n.logins;
            cl.close();
            Thread.sleep(50);
            try {
                s.query("SELECT 2", null, 0);
                check(false, "a session ran after its cluster closed (on a new socket)");
            } catch (SQLException e) {
                check(!(e instanceof SQLTransientConnectionException), "closed, not a failover: " + e);
            }
            check(n.count("SELECT 2") == 0 && n.logins == logins && cl.sockets().isEmpty(),
                    "after close: " + (n.logins - logins) + " logins, sockets " + cl.sockets());
        }
    }

    /** smartgj 3: a pool's beginRequest/endRequest (JDBC 4.3) drop a lost-transaction guard left by the last borrower. */
    static void poolHooksDropTheGuard() throws Exception {
        try (Two t = new Two()) {
            String url = "jdbc:sprig://" + t.n1.addr + "," + t.n2.addr + "/db?tls=off&token=t&user=acme&failoverTimeout=3000";
            Connection c = DriverManager.getConnection(url);
            try (Statement st = c.createStatement()) {
                st.execute("BEGIN");
                st.executeUpdate("UPDATE a");
                t.promote();
                // The borrower gives up; the pool takes the connection back and lends it again.
                c.endRequest();
                c.beginRequest();
                try {
                    st.executeUpdate("UPDATE fresh");
                } catch (SQLException e) {
                    check(false, "a new borrower's statement was refused for the last borrower's lost transaction: " + e);
                }
                check(t.n2.count("UPDATE fresh") == 1, "UPDATE fresh on n2");
            }
            c.close();
            SprigDriver.closeClusters();
        }
    }

    /** smartgj 4: a retryable answer followed at once by the channel's end is an answer (retried), not "unknown". */
    static void anAnswerBeforeTheChannelEndIsAnAnswer() throws Exception {
        try (Node n = new Node()) {
            n.layout = placed(n.addr, List.of(n.addr), List.of());
            n.endAfterError.add("SELECT flaky");
            try (Cluster cl = new Cluster(n.addr, base(), opts())) {
                ClusterSession s = cl.session(null);
                try {
                    s.query("SELECT flaky", null, 0);
                } catch (SQLException e) {
                    check(false, "the server's retryable answer was reported as an unknown outcome: " + e);
                }
                check(n.count("SELECT flaky") == 2, "retried once: ran " + n.count("SELECT flaky"));
            }
        }
    }

    /** smartgj 6: a refused (redirected) login closes its socket at once. */
    static void aRefusedLoginClosesItsSocket() throws Exception {
        try (Node n = new Node()) {
            n.redirectTo = "127.0.0.1:1";
            n.watchLeak = true;
            try {
                new NativeConnection(base().at(n.addr, Map.of("sprig_redirect", "1")));
                check(false, "the redirect wasn't an error");
            } catch (ServerError e) {
                check(e.getErrorCode() == 39502, "redirect " + e);
            }
            long t0 = System.nanoTime();
            while (System.nanoTime() - t0 < 2_000_000_000L) {
                synchronized (n) {
                    if (n.clientClosed + n.leaked > 0) {
                        break;
                    }
                }
                Thread.sleep(20);
            }
            synchronized (n) {
                check(n.clientClosed == 1 && n.leaked == 0, "the refused login's socket was left open (closed "
                        + n.clientClosed + ", left open " + n.leaked + ")");
            }
        }
    }

    /** smarttp 1: a slow first connect for one URL doesn't hold up the first connect of another. */
    static void aSlowClusterDoesntBlockOthers() throws Exception {
        try (Node frozen = new Node(); Node good = new Node()) {
            frozen.frozen = true;
            good.layout = placed(good.addr, List.of(good.addr), List.of());
            String slow = "jdbc:sprig://" + frozen.addr + "/db?tls=off&token=t&user=acme&connectTimeout=1500&failoverTimeout=1500";
            String fast = "jdbc:sprig://" + good.addr + "/db?tls=off&token=t&user=acme";
            Thread a = new Thread(() -> {
                try {
                    DriverManager.getConnection(slow).close();
                } catch (SQLException expected) {
                    // the frozen node never answers
                }
            });
            a.setDaemon(true);
            a.start();
            Thread.sleep(200);
            long t0 = System.nanoTime();
            Connection c = DriverManager.getConnection(fast);
            long ms = (System.nanoTime() - t0) / 1_000_000;
            c.close();
            check(ms < 1000, "a connection of another URL waited " + ms + " ms for a slow first connect");
            a.join(15000);
            SprigDriver.closeClusters();
        }
    }

    /** smartdrv 6: seeds that all redirect to a node that never answers cost one connect timeout, not one per seed. */
    static void redirectsToASilentNodeCostOneTimeout() throws Exception {
        try (Node frozen = new Node(); Node n1 = new Node(); Node n2 = new Node(); Node n3 = new Node()) {
            frozen.frozen = true;
            Layout l = new Layout(frozen.addr, List.of(new Layout.UnitLayout(9, frozen.addr, List.of(frozen.addr), List.of())));
            for (Node n : List.of(n1, n2, n3)) {
                n.redirectTo = frozen.addr;
                n.layout = l;
            }
            long t0 = System.nanoTime();
            try (Cluster cl = new Cluster(n1.addr + "," + n2.addr + "," + n3.addr, base(), opts())) {
                long ms = (System.nanoTime() - t0) / 1_000_000;
                System.out.println("  relayed after " + ms + " ms");
                check(cl.layout().relayed() && ms < 3500, "connected after " + ms + " ms (connect timeout 2000 per try)");
            }
        }
    }

    /** smartdrv 5: a dial to a node that never answers doesn't hold up a new socket to another node. */
    static void aSlowDialHoldsUpOnlyItsNode() throws Exception {
        try (Node frozen = new Node(); Node n = new Node()) {
            frozen.frozen = true;
            n.layout = placed(n.addr, List.of(n.addr), List.of(frozen.addr));
            try (Cluster cl = new Cluster(n.addr, base(), new Cluster.Options(4, 1, 100_000, 3000, 3))) {
                cl.session(null);
                Thread a = new Thread(() -> {
                    try {
                        cl.reader(null, new Cluster.ReadFrom("follower", 0));
                    } catch (SQLException ignored) {
                        // the copy never answers
                    }
                });
                a.setDaemon(true);
                a.start();
                Thread.sleep(200);
                long t0 = System.nanoTime();
                cl.session(null); // one session per socket: a new socket to the leader
                long ms = (System.nanoTime() - t0) / 1_000_000;
                check(ms < 1000, "a new socket to the leader waited " + ms + " ms behind a dial to another node");
                a.join(10000);
            }
        }
    }


    // ---- review19 (driverfix2) ----

    /** A node leading a tenant alone. */
    static Node lone() throws IOException {
        Node n = new Node();
        n.layout = placed(n.addr, List.of(n.addr), List.of());
        return n;
    }

    /** A leader session in a transaction (BEGIN; UPDATE a). */
    static ClusterSession inTransaction(Cluster cl) throws SQLException {
        ClusterSession s = cl.session(null);
        s.query("BEGIN", null, 0);
        s.query("UPDATE a", null, 0);
        return s;
    }

    /** A reader session on the lone node (no copy: the leader) whose socket the liveness check closes silent. */
    static void silentReader(Node n, Cluster cl) throws SQLException {
        ClusterSession r = cl.reader(null, new Cluster.ReadFrom("follower", 0));
        r.query("SELECT 1", null, 0);
        n.freezeReaders = true;
        long t0 = System.nanoTime();
        try {
            r.query("SELECT 2", null, 0);
            check(false, "a frozen reader socket answered");
        } catch (SQLException e) {
            System.out.println("  reader socket closed after " + (System.nanoTime() - t0) / 1_000_000 + " ms: " + e);
        }
        n.freezeReaders = false;
    }

    /** A reader open on the node; the leader transaction is left alone. */
    static void afterSilence(Cluster cl, ClusterSession s, String what) throws SQLException {
        long t0 = System.nanoTime();
        ClusterSession r = cl.reader(null, new Cluster.ReadFrom("follower", 0));
        r.query("SELECT 1", null, 0);
        long ms = (System.nanoTime() - t0) / 1_000_000;
        try {
            s.query("UPDATE b", null, 0);
            s.query("COMMIT", null, 0);
        } catch (SQLException e) {
            throw new AssertionError("the leader's transaction after a reader open on its node " + what + ": " + e, e);
        }
        check(ms < 1000, "the reader opened in " + ms + " ms");
    }

    /** M3: a reader socket that went silent long ago doesn't make its node silent at the next reader open. */
    static void aSilenceLongPastDoesntMakeItsNodeSilentNow() throws Exception {
        try (Node n = lone(); Cluster cl = new Cluster(n.addr, base(), opts())) {
            ClusterSession s = inTransaction(cl);
            silentReader(n, cl);
            Thread.sleep(5500); // past the 5 s a silent node is skipped
            afterSilence(cl, s, "5.5 s after an old silence");
        }
    }

    /** M3: a silence from before a login to the node (a refresh's) isn't stamped after it. */
    static void aSilenceBeforeALoginDoesntMakeItsNodeSilentAfterIt() throws Exception {
        try (Node n = lone(); Cluster cl = new Cluster(n.addr, base(), opts())) {
            ClusterSession s = inTransaction(cl);
            silentReader(n, cl);
            Thread.sleep(100);
            cl.refreshLayout();
            Thread.sleep(200);
            afterSilence(cl, s, "after a login there");
        }
    }

    /** L7: a login that times out on a busy node leaves its working socket (an open transaction) in use. */
    static void aSlowLoginDoesntAbandonTheNodesWorkingSockets() throws Exception {
        Cluster.Options d = Cluster.Options.defaults();
        Cluster.Options o = new Cluster.Options(d.maxSocketsPerNode(), d.sessionsPerSocket(), d.socketRequestsPerS(), 1000,
                d.retries());
        try (Node n = lone(); Cluster cl = new Cluster(n.addr, base(), o)) {
            ClusterSession s = inTransaction(cl);
            n.loginDelayMs = 3000; // base()'s connect timeout: 2 s
            try {
                cl.reader(null, new Cluster.ReadFrom("follower", 0));
                check(false, "a reader login past the connect timeout");
            } catch (SQLException expected) {
                // timed out
            }
            long t0 = System.nanoTime();
            ClusterSession s2;
            try {
                s2 = cl.session(null);
                s2.query("SELECT 1", null, 0);
            } catch (SQLException e) {
                throw new AssertionError("a new session on the busy node's open socket: " + e, e);
            }
            long ms = (System.nanoTime() - t0) / 1_000_000;
            try {
                s.query("UPDATE b", null, 0);
                s.query("COMMIT", null, 0);
            } catch (SQLException e) {
                throw new AssertionError("the open transaction after a login timed out on its node: " + e, e);
            }
            check(ms < 500, "the session opened in " + ms + " ms");
        }
    }

    /** Blocks the shared liveness thread for ms (a client stall), then runs then; when it ended (System.nanoTime). */
    static long[] stallWatch(long ms, Runnable then) {
        long[] ended = new long[1];
        NativeConnection.WATCH.execute(() -> {
            try {
                Thread.sleep(ms);
            } catch (InterruptedException e) {
                return;
            }
            then.run();
            ended[0] = System.nanoTime();
        });
        return ended;
    }

    /**
     * L6: a liveness check 2.5 s late (a GC pause; the timeout is 2 s) doesn't close a socket whose answer arrives
     * 50 ms after the stall; a frozen server is still closed, one tick later.
     */
    static void aClientStallIsntTakenForASilentServer() throws Exception {
        try (Node n = lone(); Cluster cl = new Cluster(n.addr, base(), opts())) {
            ClusterSession s = cl.session(null);
            s.query("SELECT 1", null, 0);
            int logins = n.logins;
            AtomicReference<Object> got = new AtomicReference<>();
            Thread q = new Thread(() -> {
                try {
                    s.query("HELD", null, 0);
                    got.set("ok");
                } catch (SQLException e) {
                    got.set(e);
                }
            });
            q.setDaemon(true);
            q.start();
            Thread.sleep(100);
            stallWatch(2500, () -> {
                Thread r = new Thread(() -> {
                    try {
                        Thread.sleep(50);
                    } catch (InterruptedException e) {
                        return;
                    }
                    n.release = true;
                });
                r.setDaemon(true);
                r.start();
            });
            q.join(6000);
            check("ok".equals(got.get()), "a request answered 50 ms after a 2.5 s client stall: " + got.get());
            check(n.logins == logins, "the socket was closed: " + (n.logins - logins) + " logins again");
            // A frozen server, the same stall: closed within two ticks (0.25 s each) and 0.2 s of the stall's end.
            n.frozen = true;
            got.set(null);
            long[] failedAt = new long[1];
            Thread f = new Thread(() -> {
                try {
                    s.query("SELECT 2", null, 0);
                    got.set("ok");
                } catch (SQLException e) {
                    failedAt[0] = System.nanoTime();
                    got.set(e);
                }
            });
            f.setDaemon(true);
            f.start();
            Thread.sleep(100);
            long[] ended = stallWatch(2500, () -> { });
            f.join(6000);
            check(got.get() instanceof SQLException && ended[0] != 0, "a frozen server not closed: " + got.get());
            long ms = (failedAt[0] - ended[0]) / 1_000_000;
            System.out.println("  frozen server closed " + ms + " ms after the stall");
            check(ms < 700, "a frozen server closed " + ms + " ms after the stall");
        }
    }

    /**
     * SE2655 (review21 L7): a client late on every liveness check (the shared watch thread busy 0.9 s before each
     * check; a check is late past 0.25 s + 0.5 s) still closes a frozen server's socket: a late check passes over a
     * close once per silence, and the next check closes. Before, every check was late and none closed. A live server
     * under the same lateness is kept.
     */
    static void aClientLateOnEveryCheckStillClosesAFrozenServer() throws Exception {
        java.util.concurrent.ScheduledFuture<?> busy = NativeConnection.WATCH.scheduleWithFixedDelay(() -> {
            try {
                Thread.sleep(900);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }, 0, 1, java.util.concurrent.TimeUnit.MILLISECONDS);
        try (Node n = lone(); Cluster cl = new Cluster(n.addr, base(), opts())) {
            ClusterSession s = cl.session(null);
            s.query("SELECT 1", null, 0);
            int logins = n.logins;
            // A live server, a statement answered 4 s later: kept.
            AtomicReference<Object> got = new AtomicReference<>();
            Thread q = new Thread(() -> {
                try {
                    s.query("HELD", null, 0);
                    got.set("ok");
                } catch (SQLException e) {
                    got.set(e);
                }
            });
            q.setDaemon(true);
            q.start();
            Thread.sleep(4000);
            n.release = true;
            q.join(6000);
            check("ok".equals(got.get()), "a live server's statement under a client late on every check: " + got.get());
            check(n.logins == logins, "the live server's socket was closed: " + (n.logins - logins) + " logins again");
            // A frozen server: closed within the 2 s timeout and two late checks.
            n.frozen = true;
            got.set(null);
            long t0 = System.nanoTime();
            long[] failedAt = new long[1];
            Thread f = new Thread(() -> {
                try {
                    s.query("SELECT 2", null, 0);
                    got.set("ok");
                } catch (SQLException e) {
                    failedAt[0] = System.nanoTime();
                    got.set(e);
                }
            });
            f.setDaemon(true);
            f.start();
            f.join(10_000);
            check(got.get() instanceof SQLException, "a frozen server not closed 10 s on: " + got.get());
            long ms = (failedAt[0] - t0) / 1_000_000;
            System.out.println("  frozen server closed " + ms + " ms after the request, the client late on every check");
            check(ms < 6000, "a frozen server closed " + ms + " ms on under a client late on every check");
        } finally {
            busy.cancel(false);
        }
    }

    /** L9: in a relayed layout, opens refused 39502 naming a leader that can't be taken back off. */
    static void relayedRefusalsBackOff() throws Exception {
        try (Node n1 = new Node()) {
            Node dead = new Node();
            String gone = dead.addr;
            dead.close();
            n1.redirectTo = gone;
            n1.layout = new Layout(gone, List.of(new Layout.UnitLayout(9, gone, List.of(gone), List.of())));
            try (Cluster cl = new Cluster(n1.addr, base(), new Cluster.Options(4, 16, 100_000, 1000, 3))) {
                check(cl.layout().relayed(), "not relayed: " + cl.layout());
                n1.refuseOpens = new ServerError("moved", "HY000", 39502, "", true, 0, gone);
                int opens0 = n1.opens;
                long t0 = System.nanoTime();
                try {
                    cl.session(null);
                    check(false, "a refused open passed");
                } catch (SQLException expected) {
                    // refused until failoverTimeout
                }
                long ms = (System.nanoTime() - t0) / 1_000_000;
                int opens = n1.opens - opens0;
                System.out.println("  relayed, refused naming " + gone + ": " + opens + " opens in " + ms + " ms");
                check(opens <= 15, "relayed refusals: " + opens + " opens in " + ms + " ms");
            }
        }
    }

    /** A TLS listener on 127.0.0.1 with a self-signed certificate made by keytool; the JVM trusts it. */
    static ServerSocket tlsListener() throws Exception {
        java.nio.file.Path dir = java.nio.file.Files.createTempDirectory("sprig-tls");
        java.nio.file.Path ks = dir.resolve("ks.p12");
        String keytool = System.getProperty("java.home") + "/bin/keytool";
        Process p = new ProcessBuilder(keytool, "-genkeypair", "-alias", "n", "-keyalg", "EC", "-groupname", "secp256r1",
                "-dname", "CN=localhost", "-ext", "SAN=ip:127.0.0.1,dns:localhost", "-validity", "2", "-storetype",
                "PKCS12", "-keystore", ks.toString(), "-storepass", "changeit", "-keypass", "changeit")
                .redirectErrorStream(true).start();
        String out = new String(p.getInputStream().readAllBytes(), java.nio.charset.StandardCharsets.UTF_8);
        check(p.waitFor() == 0, "keytool: " + out);
        System.setProperty("javax.net.ssl.trustStore", ks.toString());
        System.setProperty("javax.net.ssl.trustStoreType", "PKCS12");
        System.setProperty("javax.net.ssl.trustStorePassword", "changeit");
        java.security.KeyStore k = java.security.KeyStore.getInstance("PKCS12");
        try (java.io.InputStream in = java.nio.file.Files.newInputStream(ks)) {
            k.load(in, "changeit".toCharArray());
        }
        javax.net.ssl.KeyManagerFactory kmf =
                javax.net.ssl.KeyManagerFactory.getInstance(javax.net.ssl.KeyManagerFactory.getDefaultAlgorithm());
        kmf.init(k, "changeit".toCharArray());
        javax.net.ssl.SSLContext ctx = javax.net.ssl.SSLContext.getInstance("TLS");
        ctx.init(kmf.getKeyManagers(), null, null);
        return ctx.getServerSocketFactory().createServerSocket(0, 128, InetAddress.getLoopbackAddress());
    }

    /**
     * L10: on TLS, a silent close doesn't block the shared liveness thread when a writer is stuck on a peer that
     * stopped reading: another connection's silent close still comes in time.
     */
    static void aStuckTlsWriterDoesntStopTheLivenessCheck() throws Exception {
        try (Node t = new Node(tlsListener()); Node frozen = new Node()) {
            t.stopAfterOpen = true;
            NativeConnection.Options o = new NativeConnection.Options("127.0.0.1", t.ss.getLocalPort(), "acme", null, "t",
                    true, null, 2000);
            NativeConnection c = new NativeConnection(o);
            NativeSession s = c.session(null);
            String big = "SELECT '" + "x".repeat(32 << 20) + "'";
            Thread w = new Thread(() -> {
                try {
                    s.query(big, null, 0);
                } catch (SQLException ignored) {
                    // closed silent
                }
            }, "big-writer");
            w.setDaemon(true);
            w.start();
            Thread.sleep(500); // the writer is stuck; the liveness check closes its socket at about 2 s
            NativeConnection c2 = new NativeConnection(base().at(frozen.addr, null));
            NativeSession s2 = c2.session(null);
            frozen.frozen = true;
            long t0 = System.nanoTime();
            long[] failed = new long[1];
            Thread q = new Thread(() -> {
                try {
                    s2.query("SELECT 1", null, 0);
                } catch (SQLException e) {
                    failed[0] = System.nanoTime();
                }
            });
            q.setDaemon(true);
            q.start();
            q.join(6000);
            long ms = failed[0] == 0 ? -1 : (failed[0] - t0) / 1_000_000;
            System.out.println("  the plain socket to a frozen node closed after " + ms + " ms (-1: not in 6 s)");
            check(failed[0] != 0 && ms < 3500, "a frozen node's socket closed after " + ms
                    + " ms (-1: not in 6 s) while a TLS writer was stuck: the liveness thread is blocked");
            c2.close();
        }
    }

    /** L11: closeClusters() while a first smart connect is under way: that cluster is closed, not kept. */
    static void aClusterConnectingAtCloseIsClosed() throws Exception {
        try (Node n = lone()) {
            n.loginDelayMs = 500;
            String url = "jdbc:sprig://" + n.addr + "/db?tls=off&token=t&user=acme&failoverTimeout=3000";
            AtomicReference<Object> got = new AtomicReference<>();
            Thread a = new Thread(() -> {
                try {
                    got.set(DriverManager.getConnection(url));
                } catch (SQLException e) {
                    got.set(e);
                }
            });
            a.setDaemon(true);
            a.start();
            Thread.sleep(200);
            SprigDriver.closeClusters();
            a.join(5000);
            if (got.get() instanceof Connection c) {
                c.close();
            }
            SprigDriver.closeClusters();
            check(got.get() instanceof Cluster.ClusterClosed, "the connect made across closeClusters() (kept): " + got.get());
        }
    }

    public static void main(String[] a) throws Exception {
        Class.forName("io.sprigdb.jdbc.SprigDriver");
        String[] names = {"urlSeedsAndOptions", "layoutRequest", "redirectFollowed", "relayFallback", "socketsSpread",
            "reopenAndPrepareAgain", "retryRules", "lostTransaction", "readersOnACopy", "jdbcConnections",
            "cancelledOpenClosesItsChannel", "frozenLeaderIsLeft", "longStatementIsNotCut", "savepointRollbackKeepsTheGuard",
            "refusedOpensBackOffUnderTheCap", "closeStopsReopening", "poolHooksDropTheGuard",
            "anAnswerBeforeTheChannelEndIsAnAnswer", "aRefusedLoginClosesItsSocket", "aSlowClusterDoesntBlockOthers",
            "redirectsToASilentNodeCostOneTimeout", "aSlowDialHoldsUpOnlyItsNode", "silentNodesIdleSocketsClose",
            "aSilenceLongPastDoesntMakeItsNodeSilentNow", "aSilenceBeforeALoginDoesntMakeItsNodeSilentAfterIt",
            "aSlowLoginDoesntAbandonTheNodesWorkingSockets", "aClientStallIsntTakenForASilentServer",
            "relayedRefusalsBackOff", "aClusterConnectingAtCloseIsClosed", "aStuckTlsWriterDoesntStopTheLivenessCheck",
            "aClientLateOnEveryCheckStillClosesAFrozenServer"};
        if (a.length > 0) {
            names = a;
        }
        int failed = 0;
        for (String n : names) {
            try {
                ClusterTest.class.getDeclaredMethod(n).invoke(null);
                System.out.println("PASS " + n);
            } catch (java.lang.reflect.InvocationTargetException e) {
                failed++;
                System.out.println("FAIL " + n + ": " + e.getCause());
                e.getCause().printStackTrace(System.out);
            }
        }
        System.out.println(names.length + " tests, " + failed + " failed");
        System.exit(failed == 0 ? 0 : 1);
    }
}
