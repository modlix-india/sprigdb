package io.sprigdb.jdbc;

import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The smart driver (SE2495) through JDBC on a three-node live stack (`stack.sh env` exported, plus SPRIG_LIVE_PORT,
 * SPRIG_LIVE_BIN, SPRIG_OPS_STACK), as crates/sprig-driver/tests/cluster_live.rs. Arguments: d1, d2, both (d1 and d2)
 * or d2frozen (D2 with the leader's gateway stopped by SIGSTOP instead of killed; review18 #3).
 *
 * <ul>
 *   <li>D1: seeded with every node (a non-leader first), 16 connections run 50 x (INSERT + SELECT) and no login or
 *       request crosses a node-to-node hop; a readFrom=follower connection reads on a copy. Control: smart=off through
 *       the same non-leader seed is forwarded.
 *   <li>D2: 16 connections run bank transfers while the leader's gateway is killed (kill -9), 3 times: every connection
 *       has the new leader's answer to the BEGIN of a transfer begun after the kill within the election + 0.3 s (the
 *       driver's share; SE2695), the balances add up, no acknowledged transfer is missing. When every connection
 *       committed again (the new leader's first commits) is printed, not bounded. d2frozen: an answer within
 *       max(election, the 2 s liveness timeout) + 0.6 s.
 * </ul>
 */
public final class SmartLive {
    private SmartLive() {}

    static final String DB = "smartgj_java";

    static String env(String n) {
        String v = System.getenv(n);
        if (v == null || v.isEmpty()) {
            throw new IllegalStateException(n + " is not set: run against a live stack");
        }
        return v;
    }

    static void check(boolean ok, String what) {
        if (!ok) {
            throw new AssertionError(what);
        }
    }

    static String gw(int n) {
        return env("SPRIG_LIVE_GW" + n + "_NATIVE");
    }

    static int base() {
        return Integer.parseInt(env("SPRIG_LIVE_PORT"));
    }

    static String url(List<String> hosts, String params) {
        return "jdbc:sprig://" + String.join(",", hosts) + "/" + DB + "?tls=off&connectTimeout=5000" + params;
    }

    static Connection open(String url) throws SQLException {
        return DriverManager.getConnection(url, env("SPRIG_LIVE_USER"), env("SPRIG_LIVE_PASSWORD"));
    }

    static String httpGet(String host, int port, String path) {
        try (Socket s = new Socket()) {
            s.connect(new InetSocketAddress(host, port), 3000);
            s.setSoTimeout(5000);
            OutputStream o = s.getOutputStream();
            o.write(("GET " + path + " HTTP/1.0\r\nHost: " + host + "\r\n\r\n").getBytes(StandardCharsets.US_ASCII));
            o.flush();
            InputStream in = s.getInputStream();
            ByteArrayOutputStream b = new ByteArrayOutputStream();
            in.transferTo(b);
            String t = b.toString(StandardCharsets.UTF_8);
            int i = t.indexOf("\r\n\r\n");
            return i < 0 ? "" : t.substring(i + 4);
        } catch (Exception e) {
            return "";
        }
    }

    /** metric on node n (/metrics at B+90+n), summed over label sets holding every one of labels. */
    static double metric(int n, String name, String... labels) throws InterruptedException {
        String body = "";
        for (int i = 0; i < 20 && body.isEmpty(); i++) {
            body = httpGet("127.0.0.1", base() + 90 + n, "/metrics");
            if (body.isEmpty()) {
                Thread.sleep(500);
            }
        }
        check(!body.isEmpty(), "node " + n + "'s /metrics doesn't answer");
        double sum = 0;
        for (String l : body.split("\n")) {
            int i = l.lastIndexOf(' ');
            if (i < 0) {
                continue;
            }
            String k = l.substring(0, i);
            if (!k.equals(name) && !k.startsWith(name + "{")) {
                continue;
            }
            boolean all = true;
            for (String x : labels) {
                all &= k.contains(x);
            }
            if (all) {
                sum += Double.parseDouble(l.substring(i + 1));
            }
        }
        return sum;
    }

    static double[] hops() throws InterruptedException {
        double a = 0, b = 0;
        for (int n = 1; n <= 3; n++) {
            a += metric(n, "sprig_native_logins_total", "result=\"forwarded\"");
            b += metric(n, "sprig_node_forwarded_connections_total", "protocol=\"native\"");
        }
        return new double[] {a, b};
    }

    static int gwOf(String addr) {
        for (int n = 1; n <= 3; n++) {
            if (gw(n).equals(addr)) {
                return n;
            }
        }
        throw new AssertionError(addr + " is none of the 3 gateways");
    }

    static void stack(String... args) throws Exception {
        List<String> cmd = new ArrayList<>(List.of("bash", env("SPRIG_OPS_STACK")));
        cmd.addAll(List.of(args));
        Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
        String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        check(p.waitFor() == 0, "stack.sh " + cmd + ": " + out);
    }

    /** The unit's leader (Raft id) as node n knows it; 0 when none or no answer. */
    static long leaderOf(int n, long unit) {
        String body = httpGet("127.0.0.1", base() + 100 * n + 1, "/admin/v1/engine/units");
        try {
            Map<?, ?> v = (Map<?, ?>) Json.parse(body);
            for (Object o : (List<?>) v.get("units")) {
                Map<?, ?> u = (Map<?, ?>) o;
                if (u.get("unit") instanceof Number x && x.longValue() == unit) {
                    return u.get("leader") instanceof Number l ? l.longValue() : 0;
                }
            }
        } catch (RuntimeException e) {
            // not answering, or not JSON yet
        }
        return 0;
    }

    /** The gateway leading the unit as the nodes report it (its Raft id is its number); 0 when none answers. */
    static int raftLeader(long unit) {
        for (int n = 1; n <= 3; n++) {
            long x = leaderOf(n, unit);
            if (x >= 1 && x <= 3) {
                return (int) x;
            }
        }
        return 0;
    }

    static long tenantUnit() throws Exception {
        Process p = new ProcessBuilder(env("SPRIG_LIVE_BIN") + "/sprigctl", "--endpoint", env("SPRIG_LIVE_ADMIN"), "-o",
                "json", "tenant", "show", env("SPRIG_LIVE_TENANT")).start();
        String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        p.waitFor();
        Matcher m = Pattern.compile("\"(?:tenant_id|id)\"\\s*:\\s*(\\d+)").matcher(out);
        check(m.find(), "no tenant id in " + out);
        return Long.parseLong(m.group(1));
    }

    static List<String> all() {
        return List.of(gw(1), gw(2), gw(3));
    }

    static ClusterSession cs(Connection c) throws SQLException {
        return c.unwrap(ClusterSession.class);
    }

    /** Runs ddl through the smart driver; the leader's address. */
    static String setup(String... ddl) throws SQLException {
        try (Connection c = open(url(all(), "&application=java-setup").replace("/" + DB + "?", "/?"));
             Statement s = c.createStatement()) {
            s.execute("CREATE DATABASE IF NOT EXISTS " + DB);
            for (String q : ddl) {
                s.execute(q);
            }
            return cs(c).node();
        }
    }

    static void d1() throws Exception {
        String leader = setup("DROP TABLE IF EXISTS " + DB + ".d1", "CREATE TABLE " + DB + ".d1 (id BIGINT PRIMARY KEY, v VARCHAR(20))");
        int l = gwOf(leader);
        int other = l == 1 ? 2 : 1;
        // The control: today's driver (smart=off), one connection through a node that doesn't lead.
        double[] h0 = hops();
        try (Connection c = open(url(List.of(gw(other)), "&smart=off&application=java-d1-control"));
             PreparedStatement ps = c.prepareStatement("INSERT INTO d1 VALUES (?, 'old')")) {
            for (int i = 0; i < 100; i++) {
                ps.setLong(1, i);
                ps.executeUpdate();
            }
        }
        double[] h1 = hops();
        System.out.printf("D1 control (smart=off via gw%d, leader gw%d): logins forwarded %s -> %s, native connections forwarded %s -> %s%n",
                other, l, h0[0], h1[0], h0[1], h1[1]);
        check(h1[0] - h0[0] >= 1, "the control's login wasn't handed on");

        List<String> seeds = new ArrayList<>(List.of(gw(other)));
        for (int n = 1; n <= 3; n++) {
            if (n != other) {
                seeds.add(gw(n));
            }
        }
        SprigDriver.closeClusters();
        h0 = hops();
        String u = url(seeds, "&application=java-d1");
        String[] nodes = new String[16];
        List<Thread> ts = new ArrayList<>();
        List<Throwable> errs = new ArrayList<>();
        for (int w = 0; w < 16; w++) {
            int ww = w;
            Thread t = new Thread(() -> {
                try (Connection c = open(u);
                     PreparedStatement ins = c.prepareStatement("INSERT INTO d1 VALUES (?, 'new')");
                     PreparedStatement sel = c.prepareStatement("SELECT v FROM d1 WHERE id = ?")) {
                    for (int i = 0; i < 50; i++) {
                        long id = 1000 + ww * 1000L + i;
                        ins.setLong(1, id);
                        ins.executeUpdate();
                        sel.setLong(1, id);
                        try (ResultSet rs = sel.executeQuery()) {
                            check(rs.next() && "new".equals(rs.getString(1)), "read back " + id);
                        }
                    }
                    nodes[ww] = cs(c).node();
                } catch (Throwable e) {
                    synchronized (errs) {
                        errs.add(e);
                    }
                }
            });
            t.start();
            ts.add(t);
        }
        for (Thread t : ts) {
            t.join();
        }
        check(errs.isEmpty(), "workers: " + errs);
        for (String n : nodes) {
            check(leader.equals(n), "a connection ran on " + n + ", the leader is " + leader);
        }
        byte[] token;
        try (Connection w = open(u); Statement s = w.createStatement()) {
            s.executeUpdate("INSERT INTO d1 VALUES (99999, 'fresh')");
            token = cs(w).rywToken();
        }
        try (Connection r = open(url(seeds, "&readFrom=follower&application=java-d1-reader")); Statement s = r.createStatement()) {
            cs(r).readAfter(token);
            try (ResultSet rs = s.executeQuery("SELECT v FROM d1 WHERE id = 99999")) {
                check(rs.next() && "fresh".equals(rs.getString(1)), "the reader read the fresh row");
            }
            String rn = cs(r).node();
            System.out.println("reader connection on " + rn + " (leader " + leader + ")");
            check(!leader.equals(rn), "the reader reads on the leader");
            try {
                s.executeUpdate("INSERT INTO d1 VALUES (99998, 'no')");
                check(false, "a reader connection wrote");
            } catch (SQLException expected) {
                // read-only
            }
            System.out.println("sockets: " + cs(r).cluster().sockets());
        }
        SprigDriver.closeClusters();
        h1 = hops();
        System.out.printf("D1 smart driver (seeds %s): logins forwarded %s -> %s, native connections forwarded %s -> %s%n",
                seeds, h0[0], h1[0], h0[1], h1[1]);
        check(h1[0] == h0[0] && h1[1] == h0[1], "D1: a hop");
        System.out.println("D1 PASS");
    }

    static final class Worker {
        final List<Long> acked = new ArrayList<>();
        final List<Long> commits = new ArrayList<>();
        /** When each acknowledged transfer began. */
        final List<Long> starts = new ArrayList<>();
        /** When each transfer whose BEGIN was answered began, and the answer (SE2695). */
        final List<Long> answerStarts = new ArrayList<>();
        final List<Long> answers = new ArrayList<>();
        final List<String> errs = new ArrayList<>();
    }

    static void bank(Connection c, int w, AtomicBoolean stop, Worker rec) {
        long seq = 0;
        long r = 0x9E3779B97F4A7C15L ^ (w + 1);
        // A prepare lost to a leader move (the session closed: "served by another node now") is tried again, as
        // cluster_live.rs's worker goes on after any error; it used to end the worker (SE2695).
        while (!stop.get()) {
            try (PreparedStatement up = c.prepareStatement("UPDATE bank SET bal = bal + ? WHERE id = ?");
                 PreparedStatement led = c.prepareStatement("INSERT INTO ledger VALUES (?)")) {
                c.setAutoCommit(false);
                SprigConnection sc = c.unwrap(SprigConnection.class);
                ClusterSession cs = cs(c);
                while (!stop.get()) {
                    r ^= r << 13;
                    r ^= r >>> 7;
                    r ^= r << 17;
                    long a = Long.remainderUnsigned(r, 100) + 1, b = Long.remainderUnsigned(r >>> 20, 100) + 1;
                    if (a == b) {
                        continue;
                    }
                    long x = 1 + Long.remainderUnsigned(r, 7);
                    long uid = w * 100_000_000L + ++seq;
                    long lo = Math.min(a, b), hi = Math.max(a, b), dlo = a < b ? -x : x;
                    long began = System.nanoTime();
                    try {
                        // BEGIN on its own, so its answer is timed apart from the first UPDATE's (SE2695).
                        sc.begin();
                        long answered = System.nanoTime();
                        if (cs.inTransaction()) { // a BEGIN went out and was answered (not skipped after a lost one)
                            synchronized (rec) {
                                rec.answerStarts.add(began);
                                rec.answers.add(answered);
                            }
                        }
                        up.setLong(1, dlo);
                        up.setLong(2, lo);
                        up.executeUpdate();
                        up.setLong(1, -dlo);
                        up.setLong(2, hi);
                        up.executeUpdate();
                        led.setLong(1, uid);
                        led.executeUpdate();
                        c.commit();
                        synchronized (rec) {
                            rec.acked.add(uid);
                            rec.commits.add(System.nanoTime());
                            rec.starts.add(began);
                        }
                    } catch (SQLException e) {
                        synchronized (rec) {
                            if (rec.errs.size() < 3) {
                                rec.errs.add(e.getClass().getSimpleName() + ": " + e.getMessage());
                            }
                        }
                        try {
                            c.rollback();
                        } catch (SQLException ignored) {
                            // the next transfer tries again
                        }
                    }
                }
            } catch (SQLException e) {
                synchronized (rec) {
                    if (rec.errs.size() < 3) {
                        rec.errs.add("prepare: " + e);
                    }
                }
                try {
                    c.rollback();
                } catch (SQLException ignored) {
                    // the next prepare tries again
                }
                try {
                    Thread.sleep(20);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
    }

    /**
     * D2. With {@code frozen}, the leader's gateway is stopped (SIGSTOP, {@code stack.sh pause}) instead of killed, and
     * continued after the round: no RST or FIN reaches the driver, so only its liveness check (review18 #3) notices.
     * The bound is then max(election, 2.0 s liveness timeout) + 0.6 s instead of election + 0.3 s.
     */
    static void d2(boolean frozen) throws Exception {
        long unit = tenantUnit();
        StringBuilder rows = new StringBuilder();
        for (int i = 1; i <= 100; i++) {
            rows.append(i > 1 ? "," : "").append("(").append(i).append(", 1000)");
        }
        setup("DROP TABLE IF EXISTS " + DB + ".bank", "DROP TABLE IF EXISTS " + DB + ".ledger",
                "CREATE TABLE " + DB + ".bank (id INT PRIMARY KEY, bal BIGINT NOT NULL)",
                "CREATE TABLE " + DB + ".ledger (id BIGINT PRIMARY KEY)", "INSERT INTO " + DB + ".bank VALUES " + rows);
        String u = url(all(), "&application=java-d2");
        List<String> report = new ArrayList<>();
        boolean slow = false;
        for (int round = 1; round <= 3; round++) {
            // The 16 connections, all on one node: after a restart or a freeze the node that came back may take its
            // preferred leadership back while they open (a leader move, not a failure), so they open again then (as
            // cluster_live.rs does; SE2695).
            List<Connection> conns = new ArrayList<>();
            String leader = null;
            for (int attempt = 1; ; attempt++) {
                conns.clear();
                leader = null;
                String split = null;
                for (int i = 0; i < 16; i++) {
                    Connection c = open(u);
                    conns.add(c);
                    String n = cs(c).node();
                    if (leader == null) {
                        leader = n;
                    } else if (!leader.equals(n)) {
                        split = n;
                    }
                }
                if (split == null) {
                    break;
                }
                System.out.println("round " + round + ": connections opened on " + leader + " and " + split
                        + " (a leader move); again (" + attempt + ")");
                check(attempt < 10, "round " + round + ": the leader kept moving");
                for (Connection c : conns) {
                    c.close();
                }
                Thread.sleep(2000);
            }
            int l = gwOf(leader);
            AtomicBoolean stop = new AtomicBoolean();
            List<Worker> recs = new ArrayList<>();
            List<Thread> ts = new ArrayList<>();
            for (int i = 0; i < 16; i++) {
                Worker rec = new Worker();
                recs.add(rec);
                Connection c = conns.get(i);
                int w = i + round * 100;
                Thread t = new Thread(() -> bank(c, w, stop, rec));
                t.start();
                ts.add(t);
            }
            Thread.sleep(3000);
            // Kill the unit's leader now (it may have moved since the connections opened: a restarted node takes its
            // preferred leadership back).
            int now = raftLeader(unit);
            if (now != 0 && now != l) {
                System.out.println("round " + round + ": the leader moved from gw" + l + " to gw" + now + " since the connections opened");
                l = now;
            }
            stack(frozen ? "pause" : "kill", "gw" + l);
            long killed = System.nanoTime();
            long elected = 0;
            while (System.nanoTime() - killed < 10_000_000_000L && elected == 0) {
                for (int n = 1; n <= 3 && elected == 0; n++) {
                    long x = n == l ? 0 : leaderOf(n, unit);
                    if (x != 0 && x != l) {
                        elected = System.nanoTime() - killed;
                    }
                }
                Thread.sleep(20);
            }
            try {
                new NativeConnection(new NativeConnection.Options(NativeConnection.HostPort.parse(leader).host(),
                        NativeConnection.HostPort.parse(leader).port(), env("SPRIG_LIVE_USER"), env("SPRIG_LIVE_PASSWORD"),
                        null, false, null, 2000)).close();
                System.out.println("round " + round + ": today's driver reached the killed address");
            } catch (SQLException e) {
                System.out.println("round " + round + ": today's driver through the killed address: " + e.getMessage());
            }
            Thread.sleep(8000);
            stop.set(true);
            for (Thread t : ts) {
                t.join();
            }
            long back = 0;
            long answer = 0;
            List<Long> acked = new ArrayList<>();
            for (int i = 0; i < 16; i++) {
                Worker rec = recs.get(i);
                // Back: the first transfer begun after the kill commits (an answer already on its way at the kill
                // doesn't count).
                long took = Long.MAX_VALUE;
                for (int k = 0; k < rec.commits.size(); k++) {
                    if (rec.starts.get(k) > killed) {
                        took = rec.commits.get(k) - killed;
                        break;
                    }
                }
                back = Math.max(back, took);
                // Answered: the new leader answers the BEGIN of the first transfer begun after the kill (SE2695).
                long ans = Long.MAX_VALUE;
                for (int k = 0; k < rec.answers.size(); k++) {
                    if (rec.answerStarts.get(k) > killed) {
                        ans = rec.answers.get(k) - killed;
                        break;
                    }
                }
                answer = Math.max(answer, ans);
                acked.addAll(rec.acked);
                System.out.printf("round %d worker %d: %d commits, answered after %.3f s, back after %.3f s, first errors %s%n",
                        round, i, rec.acked.size(), ans / 1e9, took / 1e9, rec.errs);
            }
            long sum;
            Set<Long> present = new HashSet<>();
            try (Connection c = open(u); Statement s = c.createStatement()) {
                try (ResultSet rs = s.executeQuery("SELECT CAST(SUM(bal) AS SIGNED) FROM bank")) {
                    rs.next();
                    sum = rs.getLong(1);
                }
                for (int i = 0; i < acked.size(); i += 500) {
                    StringBuilder ids = new StringBuilder();
                    for (int j = i; j < Math.min(i + 500, acked.size()); j++) {
                        ids.append(j > i ? "," : "").append(acked.get(j));
                    }
                    try (ResultSet rs = s.executeQuery("SELECT id FROM ledger WHERE id IN (" + ids + ")")) {
                        while (rs.next()) {
                            present.add(rs.getLong(1));
                        }
                    }
                }
            }
            long missing = acked.stream().filter(x -> !present.contains(x)).count();
            // The driver's share (SE2695): from the election, and for a frozen leader from the liveness timeout too,
            // until every connection has the new leader's answer. The first commits after it are the server's (commit
            // share), not bounded.
            long from = frozen ? Math.max(elected, 2_000_000_000L) : elected;
            String line = String.format(
                    "D2" + (frozen ? " frozen" : "") + " round %d: " + (frozen ? "froze" : "killed") + " gw%d; new leader named after %.3f s; every connection answered after %.3f s (driver share %.3f s), committing again after %.3f s (commit share %.3f s); %d acknowledged, %d missing, sum %d",
                    round, l, elected / 1e9, answer / 1e9, Math.max(0, answer - from) / 1e9, back / 1e9,
                    (back - from) / 1e9, acked.size(), missing, sum);
            System.out.println(line);
            report.add(line);
            check(sum == 100_000, "round " + round + ": the balances add up to " + sum);
            check(missing == 0, "round " + round + ": acknowledged writes lost");
            check(elected != 0, "round " + round + ": no new leader within 10 s");
            long bound = from + (frozen ? 600_000_000L : 300_000_000L);
            if (answer > bound) {
                System.out.printf("round %d: answered after %.3f s, over the bound %.3f s%n", round, answer / 1e9, bound / 1e9);
                slow = true;
            }
            for (Connection c : conns) {
                c.close();
            }
            if (frozen) {
                stack("cont", "gw" + l);
            } else {
                stack("start", "gw" + l);
            }
            long deadline = System.nanoTime() + 120_000_000_000L;
            while (leaderOf(l, unit) == 0) {
                check(System.nanoTime() < deadline, "gw" + l + " didn't rejoin");
                Thread.sleep(500);
            }
            Thread.sleep(5000);
        }
        report.forEach(System.out::println);
        check(!slow, frozen ? "D2 frozen: a driver share over 0.6 s past max(election, 2.0 s)" : "D2: a driver share over 0.3 s");
        System.out.println(frozen ? "D2 FROZEN PASS" : "D2 PASS");
    }

    public static void main(String[] a) throws Exception {
        String what = a.length > 0 ? a[0] : "both";
        if (what.equals("d1") || what.equals("both")) {
            d1();
        }
        if (what.equals("d2") || what.equals("both")) {
            d2(false);
        }
        if (what.equals("d2frozen")) {
            d2(true);
        }
        SprigDriver.closeClusters();
        System.exit(0);
    }
}
