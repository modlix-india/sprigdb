package io.sprigdb.jdbc;

import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * The Java socket path (SE2504) against a scripted native server that keeps each request's byte window: a result is
 * credited once half the window is read (none for a small one), many sessions on one socket each get their own
 * answers, and a socket that dies mid-flight ends every waiting request with an error. Run as a main class; exits 1 on
 * a failure.
 */
public final class SocketPathTest {
    private SocketPathTest() {}

    /**
     * A scripted node: a BEARER login with window {@code window}, then {@code ECHO <x>} answered with one row x (header,
     * batch and Done in one write) and {@code BIG <batches> <bytes>} with that many one-row batches, sent only while
     * the request's window lasts (it waits for Credit as the server does). {@code dieAfter} closes the socket at that
     * many SQL requests.
     */
    static final class Server implements AutoCloseable {
        final ServerSocket ss;
        final int window;
        final Map<Integer, Integer> credits = new ConcurrentHashMap<>();
        final Map<Integer, Long> credited = new ConcurrentHashMap<>();
        final AtomicInteger requests = new AtomicInteger();
        volatile int dieAfter = Integer.MAX_VALUE;

        Server(int window) throws IOException {
            this.window = window;
            ss = new ServerSocket(0, 64, InetAddress.getLoopbackAddress());
            Thread t = new Thread(() -> {
                while (true) {
                    try {
                        Socket s = ss.accept();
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

        NativeConnection connect() throws SQLException {
            return new NativeConnection(new NativeConnection.Options("127.0.0.1", ss.getLocalPort(), "app", null, "t",
                    false, null, 5000));
        }

        @Override
        public void close() throws IOException {
            ss.close();
        }

        static byte[] frame(int kind, int flags, int ch, int id, byte[] body) {
            ByteArrayOutputStream o = new ByteArrayOutputStream();
            int n = body.length;
            o.write(n);
            o.write(n >>> 8);
            o.write(n >>> 16);
            o.write(n >>> 24);
            o.write(kind);
            o.write(flags);
            o.write(ch);
            o.write(ch >>> 8);
            o.write(id);
            o.write(id >>> 8);
            o.write(id >>> 16);
            o.write(id >>> 24);
            o.write(body, 0, n);
            return o.toByteArray();
        }

        static byte[] header() {
            byte[] col = new Proto.Writer().str(1, "v").uint(5, Rows.STRING).toBytes();
            return new Proto.Writer().message(1, col).toBytes();
        }

        static byte[] done() {
            return new Proto.Writer().uint(1, 1).toBytes();
        }

        void credit(NativeConnection.Frame f) {
            long b = 0;
            for (Proto.Field x : Proto.fields(f.body())) {
                if (x.num == 1) {
                    b = x.u;
                }
            }
            credits.merge(f.request(), 1, Integer::sum);
            credited.merge(f.request(), b, Long::sum);
        }

        void serve(Socket s) {
            try (s) {
                DataInputStream in = new DataInputStream(new BufferedInputStream(s.getInputStream()));
                OutputStream out = s.getOutputStream();
                in.readFully(new byte[8]);
                NativeConnection.Frame f = ClusterTest.Node.read(in);
                out.write(frame(NativeConnection.WELCOME, 0, 0, f.request(),
                        new Proto.Writer().uint(1, 1).uint(5, 9).uint(7, 64).uint(9, window).toBytes()));
                f = ClusterTest.Node.read(in);
                out.write(frame(NativeConnection.AUTH_OK, 0, 0, f.request(), new Proto.Writer().str(2, "acme").toBytes()));
                while (true) {
                    f = ClusterTest.Node.read(in);
                    if (f.kind() == NativeConnection.CREDIT) {
                        credit(f);
                        continue;
                    }
                    if (f.kind() == NativeConnection.GOAWAY) {
                        return;
                    }
                    if (f.kind() != NativeConnection.REQUEST) {
                        continue;
                    }
                    String sql = null;
                    for (Proto.Field x : Proto.fields(f.body())) {
                        if (x.num == 3) {
                            for (Proto.Field y : Proto.fields(x.bytes)) {
                                if (y.num == 1) {
                                    sql = y.str();
                                }
                            }
                        }
                    }
                    int ch = f.channel(), id = f.request();
                    if (sql == null) { // a channel open or close
                        out.write(frame(NativeConnection.DONE, NativeConnection.FLAG_LAST, ch, id, done()));
                        continue;
                    }
                    if (requests.incrementAndGet() >= dieAfter) {
                        return;
                    }
                    String[] w = sql.split(" ");
                    if (w[0].equals("ECHO")) {
                        ByteArrayOutputStream all = new ByteArrayOutputStream();
                        all.writeBytes(frame(NativeConnection.RESULT_HEADER, 0, ch, id, header()));
                        all.writeBytes(frame(NativeConnection.ROW_BATCH, 0, ch, id, Rows.encode(new Object[] {w[1]}).body));
                        all.writeBytes(frame(NativeConnection.DONE, NativeConnection.FLAG_LAST, ch, id, done()));
                        out.write(all.toByteArray());
                    } else {
                        int batches = Integer.parseInt(w[1]);
                        String v = "x".repeat(Integer.parseInt(w[2]));
                        out.write(frame(NativeConnection.RESULT_HEADER, 0, ch, id, header()));
                        long avail = window;
                        for (int i = 0; i < batches; i++) {
                            while (avail <= 0) { // the window is used up: wait for this request's Credit
                                NativeConnection.Frame c = ClusterTest.Node.read(in);
                                if (c.kind() == NativeConnection.CREDIT) {
                                    credit(c);
                                    if (c.request() == id) {
                                        avail = window - (sentFor(i, v) - credited.getOrDefault(id, 0L));
                                    }
                                }
                            }
                            byte[] b = Rows.encode(new Object[] {v}).body;
                            out.write(frame(NativeConnection.ROW_BATCH, 0, ch, id, b));
                            avail -= b.length;
                        }
                        out.write(frame(NativeConnection.DONE, NativeConnection.FLAG_LAST, ch, id, done()));
                    }
                }
            } catch (IOException e) {
                // the client closed it
            }
        }

        /** Bytes of the first {@code i} batches of value v. */
        static long sentFor(int i, String v) {
            return (long) i * Rows.encode(new Object[] {v}).body.length;
        }
    }

    static void check(boolean ok, String what) {
        if (!ok) {
            throw new AssertionError(what);
        }
    }

    /** A small result sends no Credit; a large one sends one each half window read, and never stalls. */
    static void creditHalfWindow() throws Exception {
        try (Server srv = new Server(4096); NativeConnection c = srv.connect(); NativeSession s = c.session(null)) {
            NativeSession.Result r = s.query("ECHO a", null, 0);
            check(r.rows.size() == 1 && "a".equals(r.rows.get(0)[0]), "echo row");
            s.query("ECHO b", null, 0); // the server has read any Credit sent before it
            check(srv.credits.isEmpty(), "no credit for a small result: " + srv.credits);
            NativeSession.Result big = s.query("BIG 10 1000", null, 0);
            check(big.rows.size() == 10, "big rows " + big.rows.size());
            s.query("ECHO c", null, 0);
            int sent = srv.credits.values().stream().mapToInt(Integer::intValue).sum();
            // Batches of 1003 bytes, a credit each 2048 read: after batches 3, 6 and 9.
            check(sent == 3, "credits for 10 batches in a 4096-byte window: " + srv.credits);
            NativeSession.Result huge = s.query("BIG 200 3000", null, 0);
            check(huge.rows.size() == 200, "huge rows " + huge.rows.size());
        }
    }

    /** 32 sessions on one socket, 2000 requests each, every answer its own. */
    static void manySessionsOneSocket() throws Exception {
        try (Server srv = new Server(1 << 20); NativeConnection c = srv.connect()) {
            int n = 32, each = 2000;
            AtomicReference<Throwable> bad = new AtomicReference<>();
            CountDownLatch end = new CountDownLatch(n);
            for (int t = 0; t < n; t++) {
                int me = t;
                Thread th = new Thread(() -> {
                    try (NativeSession s = c.session(null)) {
                        for (int i = 0; i < each; i++) {
                            String want = me + "-" + i;
                            NativeSession.Result r = s.query("ECHO " + want, null, 0);
                            check(want.equals(r.rows.get(0)[0]), "thread " + me + " got " + r.rows.get(0)[0]);
                        }
                    } catch (Throwable e) {
                        bad.compareAndSet(null, e);
                    } finally {
                        end.countDown();
                    }
                });
                th.setDaemon(true);
                th.start();
            }
            check(end.await(60, TimeUnit.SECONDS), "every session finished within 60 s");
            if (bad.get() != null) {
                throw new AssertionError("a session failed", bad.get());
            }
            check(srv.requests.get() == n * each, "requests " + srv.requests.get());
        }
    }

    /** The socket dies with 16 sessions waiting: each ends with an error within 5 s, and later requests aren't sent. */
    static void socketDiesMidFlight() throws Exception {
        try (Server srv = new Server(1 << 20); NativeConnection c = srv.connect()) {
            srv.dieAfter = 3000;
            int n = 16;
            List<Throwable> errs = new ArrayList<>();
            CountDownLatch end = new CountDownLatch(n);
            for (int t = 0; t < n; t++) {
                Thread th = new Thread(() -> {
                    try (NativeSession s = c.session(null)) {
                        while (true) {
                            s.query("ECHO x", null, 0);
                        }
                    } catch (Throwable e) {
                        synchronized (errs) {
                            errs.add(e);
                        }
                    } finally {
                        end.countDown();
                    }
                });
                th.setDaemon(true);
                th.start();
            }
            check(end.await(20, TimeUnit.SECONDS), "every waiting session ended");
            for (Throwable e : errs) {
                check(e instanceof SQLException, "an SQLException: " + e);
            }
            check(c.isClosed(), "the connection is closed");
            try {
                c.session(null);
                check(false, "a session on a dead socket");
            } catch (NativeConnection.NotSent e) {
                // certainly not sent
            }
        }
    }

    public static void main(String[] a) throws Exception {
        String[] names = {"creditHalfWindow", "manySessionsOneSocket", "socketDiesMidFlight"};
        int failed = 0;
        for (String n : names) {
            long t0 = System.nanoTime();
            try {
                switch (n) {
                    case "creditHalfWindow" -> creditHalfWindow();
                    case "manySessionsOneSocket" -> manySessionsOneSocket();
                    default -> socketDiesMidFlight();
                }
                System.out.printf("PASS %s (%d ms)%n", n, (System.nanoTime() - t0) / 1_000_000);
            } catch (Throwable e) {
                failed++;
                System.out.println("FAIL " + n + ": " + e);
                e.printStackTrace(System.out);
            }
        }
        System.out.println(names.length + " tests, " + failed + " failed");
        System.exit(failed == 0 ? 0 : 1);
    }
}
