package io.sprigdb.jdbc;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.ArrayList;
import java.util.List;
import java.util.SplittableRandom;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * A throughput run through JDBC, for the smart driver's A/B against smart=off: {@code Bench <url> <point|update>
 * <threads> <seconds> <warmup> [rows]}, with user and password in SPRIG_LIVE_USER and SPRIG_LIVE_PASSWORD. Each thread
 * holds its own connection and prepared statement (point: SELECT v FROM bench WHERE id = ?; update: UPDATE bench SET n
 * = n + 1 WHERE id = ?, autocommit), keys at random. Prints "BENCH ops_per_s=n".
 */
public final class Bench {
    private Bench() {}

    public static void main(String[] a) throws Exception {
        String url = a[0];
        boolean point = a[1].equals("point");
        int threads = Integer.parseInt(a[2]), secs = Integer.parseInt(a[3]), warm = Integer.parseInt(a[4]);
        int rows = a.length > 5 ? Integer.parseInt(a[5]) : 100000;
        String user = System.getenv("SPRIG_LIVE_USER"), pw = System.getenv("SPRIG_LIVE_PASSWORD");
        AtomicBoolean counting = new AtomicBoolean(), stop = new AtomicBoolean();
        AtomicLong ops = new AtomicLong();
        CountDownLatch opened = new CountDownLatch(threads), go = new CountDownLatch(1);
        List<Thread> ts = new ArrayList<>();
        for (int i = 0; i < threads; i++) {
            int seed = i;
            Thread t = new Thread(() -> {
                try (Connection c = DriverManager.getConnection(url, user, pw);
                     PreparedStatement ps = c.prepareStatement(point ? "SELECT v FROM bench WHERE id = ?"
                             : "UPDATE bench SET n = n + 1 WHERE id = ?")) {
                    opened.countDown();
                    go.await();
                    SplittableRandom r = new SplittableRandom(seed);
                    while (!stop.get()) {
                        ps.setLong(1, r.nextInt(rows));
                        if (point) {
                            try (ResultSet rs = ps.executeQuery()) {
                                rs.next();
                                rs.getString(1);
                            }
                        } else {
                            ps.executeUpdate();
                        }
                        if (counting.get()) {
                            ops.incrementAndGet();
                        }
                    }
                } catch (Exception e) {
                    e.printStackTrace();
                    opened.countDown();
                }
            });
            t.start();
            ts.add(t);
        }
        opened.await();
        go.countDown();
        Thread.sleep(warm * 1000L);
        counting.set(true);
        long start = System.nanoTime();
        Thread.sleep(secs * 1000L);
        long n = ops.get();
        double el = (System.nanoTime() - start) / 1e9;
        stop.set(true);
        for (Thread t : ts) {
            t.join();
        }
        System.out.printf("BENCH ops_per_s=%.0f ops=%d threads=%d workload=%s%n", n / el, n, threads, a[1]);
        SprigDriver.closeClusters();
        System.exit(0);
    }
}
