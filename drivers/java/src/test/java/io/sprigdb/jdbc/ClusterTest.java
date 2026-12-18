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
import java.util.List;
import java.util.Locale;
import java.util.Map;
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

        Node() throws IOException {
            ss = new ServerSocket(0, 128, InetAddress.getLoopbackAddress());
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

        void serve(Socket s) {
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
                    return;
                }
                synchronized (this) {
                    logins++;
                }
                write(out, NativeConnection.AUTH_OK, 0, 0, f.request(), new Proto.Writer().str(2, "acme").str(3, "app").toBytes());
                Map<Integer, Boolean> inTxn = new HashMap<>();
                while (true) {
                    f = read(in);
                    if (f.kind() == NativeConnection.PING) {
                        write(out, NativeConnection.PONG, 0, f.channel(), f.request(), f.body());
                    } else if (f.kind() == NativeConnection.GOAWAY) {
                        return;
                    } else if (f.kind() == NativeConnection.REQUEST) {
                        for (Proto.Field x : Proto.fields(f.body())) {
                            if (x.num == 1 || x.num == 2) {
                                done(out, 0, f.request(), 0, false);
                            } else if (x.num == 4) {
                                Layout l = layout;
                                if (l == null) {
                                    write(out, NativeConnection.ERROR, NativeConnection.FLAG_LAST, 0, f.request(), error(1047, false, ""));
                                } else {
                                    write(out, NativeConnection.LAYOUT, NativeConnection.FLAG_LAST, 0, f.request(), layoutBody(l));
                                }
                            } else if (x.num == 3 && sql(s, out, f, x.bytes, inTxn)) {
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
        boolean sql(Socket s, OutputStream out, NativeConnection.Frame f, byte[] body, Map<Integer, Boolean> inTxn)
                throws IOException {
            for (Proto.Field x : Proto.fields(body)) {
                int ch = f.channel();
                switch (x.num) {
                    case 1 -> {
                        String q = x.str();
                        ServerError e;
                        boolean hang;
                        synchronized (this) {
                            sqls.add(q);
                            e = errs.get(q);
                            hang = q.equals(hangOn);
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

    public static void main(String[] a) throws Exception {
        Class.forName("io.sprigdb.jdbc.SprigDriver");
        String[] names = {"urlSeedsAndOptions", "layoutRequest", "redirectFollowed", "relayFallback", "socketsSpread",
            "reopenAndPrepareAgain", "retryRules", "lostTransaction", "readersOnACopy", "jdbcConnections"};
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
