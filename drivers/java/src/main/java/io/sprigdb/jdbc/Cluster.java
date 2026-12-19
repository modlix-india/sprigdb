package io.sprigdb.jdbc;

import java.sql.SQLException;
import java.sql.SQLNonTransientConnectionException;
import java.sql.SQLTransientConnectionException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;

/**
 * The smart driver (SE2495): seed addresses, the tenant's layout, a few sockets per node, and sessions as channels on
 * them, with failover inside the driver. The same rules as the Rust core's {@code sprig_driver::Cluster}
 * (SE2496-SE2499):
 *
 * <ul>
 *   <li><b>No hop between nodes.</b> Every login asks the server where the tenant is served ({@code sprig_redirect});
 *       the driver connects there itself. When that node can't be reached from here, the driver logs in through a
 *       seed without the redirect and the server relays.
 *   <li><b>Sockets.</b> One socket's frames are read by one task on the server (about 130,000-140,000 requests a
 *       second, SE2485), so sessions are spread as they open: another socket opens when every socket to the node holds
 *       {@code sessionsPerSocket} sessions, when its channels are full, or when its request rate passes
 *       {@code socketRequestsPerS}, up to {@code maxSocketsPerNode}; past the cap a session joins the socket with the
 *       fewest.
 *   <li><b>Failover.</b> See {@link ClusterSession}. A failed session open that the server refused (no new leader
 *       named) waits 20 ms, doubling to 200 ms, before the next try; sockets never pass the cap, a refresh's included.
 *   <li><b>Silent nodes.</b> A node whose socket closed for answering nothing within the liveness timeout, or whose
 *       connect or login timed out, is silent for 5 s: refreshes skip it while another candidate exists, and it isn't
 *       dialed again (a redirect to it, or a session's reopen), so a frozen node costs one liveness timeout, not a
 *       connect timeout per try (review18 #3, smartdrv 5 and 6). When a socket closed silent, the node's other sockets
 *       close too; its 5 s count from that close, and a later login to the node ends them (review19 M3). A connect
 *       that timed out (a node busy at login) leaves the node's open sockets in use (review19 L7).
 *   <li><b>Close.</b> After {@link #close()} no socket is dialed or kept: sessions in use fail with
 *       {@link ClusterClosed} (review18 #6).
 * </ul>
 */
public final class Cluster implements AutoCloseable {
    /** How a cluster uses its sockets. */
    public record Options(int maxSocketsPerNode, int sessionsPerSocket, long socketRequestsPerS, long failoverTimeoutMs,
            int retries) {
        /** SE2499's defaults. */
        public static Options defaults() {
            return new Options(4, 16, 100_000, 10_000, 3);
        }
    }

    /** Where a reader session reads ({@code sprig_read_from}): "follower" or "nearest" (with a lag bound, 0: the server's). */
    public record ReadFrom(String kind, long maxLagMs) {
        Map<String, String> attributes() {
            Map<String, String> a = new LinkedHashMap<>();
            a.put("sprig_read_from", kind);
            if ("nearest".equals(kind) && maxLagMs > 0) {
                a.put("sprig_max_lag_ms", Long.toString(maxLagMs));
            }
            return a;
        }

        String key() {
            return kind + ":" + maxLagMs;
        }
    }

    /** The tenant's layout as the driver last read it. */
    public record ClusterLayout(String leader, String leaderName, List<String> voters, List<String> learners,
            boolean placed, boolean relayed) {
        static final ClusterLayout NONE = new ClusterLayout("", "", List.of(), List.of(), false, false);
    }

    /** One socket the cluster holds. */
    public record SocketStatus(String addr, String readFrom, int sessions) { }

    static final class Sock {
        final NativeConnection c;
        private long at = System.nanoTime();
        private int n;
        private long rate;
        int reserved;

        Sock(NativeConnection c) {
            this.c = c;
            this.n = c.requestsSent();
        }

        /** Requests per second, sampled at most every 250 ms. */
        synchronized long rate() {
            long el = System.nanoTime() - at;
            if (el >= 250_000_000L) {
                int now = c.requestsSent();
                rate = (now - n) * 1_000_000_000L / el;
                at = System.nanoTime();
                n = now;
            }
            return rate;
        }
    }

    private static final long SUSPECT_FOR_NS = 5_000_000_000L;
    /**
     * A silent node (it answered nothing within the liveness timeout, or a connect timed out) is left alone this long:
     * past the election that follows a freeze (1-2 s), short enough that a node that resumes and leads again is used.
     */
    private static final long SILENT_FOR_NS = 5_000_000_000L;
    private static final int MAX_REDIRECTS = 3;

    /** The cluster was closed: no failover, no new socket; neither a lost session nor an unusable node. */
    static final class ClusterClosed extends SQLNonTransientConnectionException {
        private static final long serialVersionUID = 1L;

        ClusterClosed() {
            super("the cluster is closed", "08003");
        }
    }

    final NativeConnection.Options base;
    final Options opts;
    final List<String> seeds;

    private ClusterLayout layout = ClusterLayout.NONE;
    private final Map<String, List<Sock>> socks = new HashMap<>();
    private final Map<String, Long> suspects = new HashMap<>();
    private final Map<String, Long> silent = new HashMap<>();
    /** Nodes one of whose sockets closed silent, from when it closed: no session goes there, their sockets close. */
    private final Map<String, Long> cut = new HashMap<>();
    private boolean closed;

    private final AtomicLong epoch = new AtomicLong();
    private final ReentrantLock refreshing = new ReentrantLock();
    /** One lock per socket key: a dial to one node doesn't hold up sockets to the others (review18 smartdrv 5). */
    private final Map<String, ReentrantLock> connecting = new HashMap<>();
    private final AtomicLong nextReader = new AtomicLong();

    /**
     * Logs in through the first seed (host:port, separated by commas) that answers, reads the tenant's layout and keeps
     * a socket to the node leading the tenant's unit. {@code base} gives the login and settings; its host is ignored.
     */
    public Cluster(String seedList, NativeConnection.Options base, Options opts) throws SQLException {
        List<String> s = new ArrayList<>();
        for (String a : seedList.split(",")) {
            if (!a.isBlank()) {
                s.add(NativeConnection.HostPort.parse(a).toString());
            }
        }
        if (s.isEmpty()) {
            throw new SQLNonTransientConnectionException("no seed address", "08001");
        }
        this.seeds = List.copyOf(s);
        this.base = base;
        this.opts = opts;
        refresh(0);
    }

    static String key(String addr, ReadFrom read) {
        return addr + "|" + (read == null ? "" : read.key());
    }

    /** The layout as the driver knows it now. */
    public synchronized ClusterLayout layout() {
        return layout;
    }

    /** The open sockets. */
    public synchronized List<SocketStatus> sockets() {
        List<SocketStatus> out = new ArrayList<>();
        socks.forEach((k, ss) -> {
            int bar = k.indexOf('|');
            for (Sock s : ss) {
                if (!s.c.isClosed()) {
                    out.add(new SocketStatus(k.substring(0, bar), k.substring(bar + 1), s.c.openSessions()));
                }
            }
        });
        out.sort((a, b) -> a.addr().compareTo(b.addr()));
        return out;
    }

    /** A session on the node leading the tenant's unit, in database when not null. */
    public ClusterSession session(String database) throws SQLException {
        ClusterSession s = new ClusterSession(this, database, null);
        s.open();
        return s;
    }

    /** A reader session: it reads on a copy (a node that doesn't lead the unit, when the layout names one), read-only. */
    public ClusterSession reader(String database, ReadFrom from) throws SQLException {
        ClusterSession s = new ClusterSession(this, database, from);
        s.open();
        return s;
    }

    /** Reads the layout again (the driver does so by itself after failures). */
    public void refreshLayout() throws SQLException {
        refresh(epoch.get());
    }

    long epoch() {
        return epoch.get();
    }

    /** Closes every socket; sessions on them end. */
    @Override
    public void close() {
        List<Sock> all = new ArrayList<>();
        synchronized (this) {
            closed = true;
            socks.values().forEach(all::addAll);
            socks.clear();
        }
        all.forEach(s -> s.c.close());
    }

    /** The server named leader as the tenant's leader now. Whether the layout changed. */
    synchronized boolean hint(String leader) {
        if (!layout.leader().equals(leader) && !layout.relayed()) {
            layout = new ClusterLayout(leader, leader, layout.voters(), layout.learners(), layout.placed(), false);
            epoch.incrementAndGet();
            return true;
        }
        return false;
    }

    synchronized void suspect(String addr) {
        suspects.put(addr, System.nanoTime());
    }

    synchronized boolean isSuspect(String addr) {
        Long at = suspects.get(addr);
        return at != null && System.nanoTime() - at < SUSPECT_FOR_NS;
    }

    synchronized void markSilent(String addr) {
        silent.put(addr, System.nanoTime());
    }

    synchronized boolean isSilent(String addr) {
        Long at = silent.get(addr);
        return at != null && System.nanoTime() - at < SILENT_FOR_NS;
    }

    private synchronized boolean isCut(String addr) {
        Long at = cut.get(addr);
        return at != null && System.nanoTime() - at < SILENT_FOR_NS;
    }

    /**
     * Drops addr's closed sockets (every kind). A socket the liveness check closed within the silent window makes the
     * node silent and cut from when it closed, not from now (review19 M3).
     */
    private synchronized void prune(String addr) {
        Long at = null;
        for (Map.Entry<String, List<Sock>> e : socks.entrySet()) {
            if (!e.getKey().startsWith(addr + "|")) {
                continue;
            }
            for (Sock s : e.getValue()) {
                if (s.c.isClosed() && s.c.silent() && (at == null || s.c.silentSince() - at > 0)) {
                    at = s.c.silentSince();
                }
            }
            e.getValue().removeIf(s -> s.c.isClosed());
        }
        if (at != null && System.nanoTime() - at < SILENT_FOR_NS) {
            for (Map<String, Long> m : List.of(silent, cut)) {
                Long had = m.get(addr);
                if (had == null || at - had > 0) {
                    m.put(addr, at);
                }
            }
        }
    }

    /** addr logged in: it is neither silent nor cut, and its closed sockets go (a silence from before isn't found after). */
    private synchronized void answered(String addr) {
        silent.remove(addr);
        cut.remove(addr);
        for (Map.Entry<String, List<Sock>> e : socks.entrySet()) {
            if (e.getKey().startsWith(addr + "|")) {
                e.getValue().removeIf(s -> s.c.isClosed());
            }
        }
    }

    synchronized boolean isClosed() {
        return closed;
    }

    /** The error of a node not dialed because it is silent. */
    static SQLTransientConnectionException silentError(String addr) {
        return new SQLTransientConnectionException(
                "node " + addr + " answered nothing lately (silent); it isn't dialed again for now", "08001");
    }

    /** The leader named in e (39502: the tenant is served there; 39110: the unit moved there), or null. */
    static String namedLeader(Throwable e) {
        ServerError s = serverError(e);
        if (s != null && (s.getErrorCode() == 39110 || s.getErrorCode() == 39502) && !s.leader.isEmpty()) {
            return s.leader;
        }
        return null;
    }

    /** The server's error in e or its causes, or null. */
    static ServerError serverError(Throwable e) {
        for (Throwable t = e; t != null; t = t.getCause()) {
            if (t instanceof ServerError s) {
                return s;
            }
        }
        return null;
    }

    /**
     * Whether connecting to a node failed for a reason another node may not have: down, unreachable, not serving. A
     * refused login (a server error that isn't retryable) is the same everywhere.
     */
    static boolean nodeUnusable(SQLException e) {
        if (e instanceof ClusterClosed) {
            return false;
        }
        if (e instanceof ServerError s) {
            return s.retryable;
        }
        ServerError s = serverError(e);
        if (s != null && !(e instanceof SQLNonTransientConnectionException)) {
            return s.retryable;
        }
        return e instanceof SQLNonTransientConnectionException || e instanceof java.sql.SQLTransientConnectionException;
    }

    private NativeConnection.Options nodeOptions(String addr, ReadFrom read, boolean redirect) {
        Map<String, String> a = new LinkedHashMap<>(base.attributes() == null ? Map.of() : base.attributes());
        if (redirect) {
            a.put("sprig_redirect", "1");
        }
        if (read != null) {
            a.putAll(read.attributes());
        }
        return base.at(addr, a);
    }

    /** A connection and the address it reached, following redirects (none asked for with relay). */
    record Dialed(NativeConnection conn, String at) { }

    Dialed dial(String addr, ReadFrom read, boolean relay) throws SQLException {
        if (relay) {
            try {
                return new Dialed(new NativeConnection(nodeOptions(addr, read, false)), addr);
            } catch (SQLException e) {
                if (NativeConnection.timedOut(e)) {
                    markSilent(addr);
                }
                throw e;
            }
        }
        String at = addr;
        for (int i = 0; i < MAX_REDIRECTS; i++) {
            if (!at.equals(addr) && isSilent(at)) {
                // A redirect to a node that answered nothing lately (a stale name during an election): not dialed again,
                // so it costs no connect timeout per seed (review18 smartdrv 6).
                throw silentError(at);
            }
            try {
                return new Dialed(new NativeConnection(nodeOptions(at, read, true)), at);
            } catch (SQLException e) {
                if (NativeConnection.timedOut(e)) {
                    markSilent(at);
                }
                String next = namedLeader(e);
                if (next != null && !next.equals(at)) {
                    at = next;
                    continue;
                }
                if (!at.equals(addr) && nodeUnusable(e)) {
                    suspect(at); // named by another node, and can't be reached
                }
                throw e;
            }
        }
        throw new SQLNonTransientConnectionException("more than " + MAX_REDIRECTS + " redirects from " + addr, "08001");
    }

    /** The nodes to try when the leader is lost: the last leader, the layout's copies, then the seeds; suspects last. */
    synchronized List<String> candidates() {
        LinkedHashSet<String> all = new LinkedHashSet<>();
        all.add(layout.leader());
        all.addAll(layout.voters());
        all.addAll(layout.learners());
        all.addAll(seeds);
        all.remove("");
        List<String> good = new ArrayList<>(), bad = new ArrayList<>();
        long now = System.nanoTime();
        for (String a : all) {
            Long at = suspects.get(a);
            (at != null && now - at < SUSPECT_FOR_NS ? bad : good).add(a);
        }
        good.addAll(bad);
        return good;
    }

    /** Finds the leader again and reads the layout, unless another caller did since seen (the epoch it saw). */
    void refresh(long seen) throws SQLException {
        refreshing.lock();
        try {
            if (isClosed()) {
                throw new ClusterClosed();
            }
            if (epoch.get() != seen) {
                return;
            }
            long deadline = System.nanoTime() + opts.failoverTimeoutMs() * 1_000_000L;
            long pause = 20;
            boolean first = seen == 0;
            while (true) {
                boolean relay = layout().relayed();
                SQLException last = refreshPass(relay);
                if (last == null) {
                    return;
                }
                if (!nodeUnusable(last)) {
                    throw last;
                }
                // At the first connect, a client that can't reach the nodes' own addresses is served through a seed.
                if (first && !relay) {
                    first = false;
                    if (relayPass() == null) {
                        return;
                    }
                }
                if (System.nanoTime() > deadline) {
                    throw last;
                }
                sleep(pause);
                pause = Math.min(pause * 2, 200);
            }
        } finally {
            refreshing.unlock();
        }
    }

    static void sleep(long ms) throws SQLException {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new SQLException("interrupted", "70100", e);
        }
    }

    /** One try of every candidate: the first that logs in (following redirects) and answers the layout wins. */
    private SQLException refreshPass(boolean relay) {
        SQLException last = new SQLNonTransientConnectionException("no node answered", "08001");
        List<String> all = candidates();
        boolean allSilent = all.stream().allMatch(this::isSilent);
        for (String addr : all) {
            if (!allSilent && isSilent(addr)) {
                continue; // a frozen node would cost a connect timeout; it's tried only when nothing else is left
            }
            Dialed d;
            try {
                d = dial(addr, null, relay);
            } catch (SQLException e) {
                if (!nodeUnusable(e)) {
                    return e;
                }
                if (!isSuspect(addr)) {
                    suspect(addr);
                }
                last = e;
                continue;
            }
            try {
                install(d.conn().layout(), d.at(), d.conn(), relay);
                return null;
            } catch (SQLException e) {
                d.conn().close();
                if (e instanceof ClusterClosed) {
                    return e;
                }
                last = e;
            }
        }
        return last;
    }

    /** Logs in through a seed without redirects; relayed when the layout names a leader that isn't the seed. */
    private SQLException relayPass() {
        SQLException last = new SQLNonTransientConnectionException("no seed answered", "08001");
        for (String addr : seeds) {
            try {
                Dialed d = dial(addr, null, true);
                Layout l;
                try {
                    l = d.conn().layout();
                } catch (SQLException e) {
                    d.conn().close();
                    throw e;
                }
                boolean relayed = l != null && !l.units().isEmpty() && !l.units().get(0).leader().isEmpty()
                        && !l.units().get(0).leader().equals(d.at()) && !l.node().equals(d.at());
                install(l, d.at(), d.conn(), relayed);
                return null;
            } catch (SQLException e) {
                if (e instanceof ClusterClosed) {
                    return e;
                }
                last = e;
            }
        }
        return last;
    }

    /**
     * Takes l (read over conn, which reached at and is served there unless relayed) as the layout. The socket is kept
     * only under the cap (review18 #5); after {@link #close()} it is closed and nothing is taken.
     */
    private void install(Layout l, String at, NativeConnection conn, boolean relayed) throws SQLException {
        boolean keep;
        synchronized (this) {
            if (closed) {
                keep = false;
            } else {
                String name = l != null && !l.node().isEmpty() && !relayed ? l.node() : at;
                if (l != null && !l.units().isEmpty()) {
                    Layout.UnitLayout u = l.units().get(0);
                    layout = new ClusterLayout(at, name, List.copyOf(u.voters()), List.copyOf(u.learners()), true, relayed);
                } else {
                    layout = new ClusterLayout(at, name, List.of(), List.of(), false, relayed);
                }
                suspects.remove(at);
                answered(at);
                List<Sock> ss = socks.computeIfAbsent(key(at, null), k -> new ArrayList<>());
                ss.removeIf(s -> s.c.isClosed());
                keep = ss.size() < Math.max(opts.maxSocketsPerNode(), 1);
                if (keep) {
                    ss.add(new Sock(conn));
                }
                epoch.incrementAndGet();
                if (keep) {
                    return;
                }
            }
        }
        conn.close();
        if (isClosed()) {
            throw new ClusterClosed();
        }
    }

    /**
     * A socket to addr for sessions of kind read: the open one with the fewest sessions that isn't full or busy (any:
     * or past the cap, one with a free channel). Its reservation is taken.
     */
    private synchronized Sock pick(String addr, ReadFrom read, boolean any) {
        prune(addr); // a socket that answered nothing within the liveness timeout makes its node cut
        if (isCut(addr)) {
            // No new session goes to a silent node, and its other sockets (every kind) close now, so every session on
            // it fails over together, not each after its own socket's liveness timeout.
            socks.entrySet().removeIf(e -> {
                if (!e.getKey().startsWith(addr + "|")) {
                    return false;
                }
                e.getValue().forEach(x -> x.c.abandon());
                return true;
            });
            return null;
        }
        List<Sock> ss = socks.get(key(addr, read));
        if (ss == null) {
            return null;
        }
        Sock best = null;
        int bestN = 0;
        for (Sock s : ss) {
            int n = s.c.openSessions() + s.reserved;
            if (n >= s.c.maxChannels()) {
                continue;
            }
            if (!any && (n >= opts.sessionsPerSocket() || s.rate() >= opts.socketRequestsPerS())) {
                continue;
            }
            if (best == null || n < bestN) {
                best = s;
                bestN = n;
            }
        }
        if (best != null) {
            best.reserved++;
        }
        return best;
    }

    private synchronized void unreserve(Sock s) {
        s.reserved--;
    }

    record Picked(Sock sock, String at) { }

    /** A socket (reserved) to addr for sessions of kind read, and the address it reached. */
    private Picked socket(String addr, ReadFrom read) throws SQLException {
        Sock s = pick(addr, read, false);
        if (s != null) {
            return new Picked(s, addr);
        }
        ReentrantLock one;
        synchronized (this) {
            one = connecting.computeIfAbsent(key(addr, read), k -> new ReentrantLock());
        }
        one.lock();
        try {
            s = pick(addr, read, false);
            if (s != null) {
                return new Picked(s, addr);
            }
            int open = 0;
            boolean shut;
            synchronized (this) {
                for (Sock x : socks.getOrDefault(key(addr, read), List.of())) {
                    if (!x.c.isClosed()) {
                        open++;
                    }
                }
                shut = closed;
            }
            if (shut) {
                throw new ClusterClosed();
            }
            if (open >= Math.max(opts.maxSocketsPerNode(), 1)) {
                s = pick(addr, read, true);
                if (s != null) {
                    return new Picked(s, addr);
                }
                throw new SQLException("every channel of the " + open + " sockets to " + addr + " is open", "08004");
            }
            if (isSilent(addr)) {
                // A connect to it timed out lately (a node busy at login): its open sockets still serve (review19 L7).
                if (!isCut(addr)) {
                    s = pick(addr, read, true);
                    if (s != null) {
                        return new Picked(s, addr);
                    }
                }
                // Its socket answered nothing within the liveness timeout (or a connect timed out), perhaps while this
                // thread waited for the lock: fail now, so the open goes to a refresh instead of a connect timeout.
                throw silentError(addr);
            }
            Dialed d = dial(addr, read, layout().relayed());
            if (!d.at().equals(addr)) {
                if (read == null) {
                    hint(d.at()); // the server named another leader
                } else {
                    suspect(addr); // that node serves no reader now
                }
            }
            Sock n = new Sock(d.conn());
            boolean shutNow, full = false;
            synchronized (this) {
                shutNow = closed;
                if (!shutNow) {
                    answered(d.at());
                    List<Sock> ss = socks.computeIfAbsent(key(d.at(), read), k -> new ArrayList<>());
                    ss.removeIf(x -> x.c.isClosed());
                    full = ss.size() >= Math.max(opts.maxSocketsPerNode(), 1);
                    if (!full) {
                        n.reserved = 1;
                        ss.add(n);
                    }
                }
            }
            if (shutNow) {
                d.conn().close();
                throw new ClusterClosed();
            }
            if (full) {
                // Redirected to a node whose sockets are at the cap: no socket past it (review18 #5).
                d.conn().close();
                Sock p = pick(d.at(), read, true);
                if (p == null) {
                    throw new SQLException("every channel of the sockets to " + d.at() + " is open", "08004");
                }
                return new Picked(p, d.at());
            }
            return new Picked(n, d.at());
        } finally {
            one.unlock();
        }
    }

    /** A session and the node it runs on. */
    record Opened(NativeSession session, String addr) { }

    private Opened openOn(String addr, ReadFrom read, String database) throws SQLException {
        Picked p = socket(addr, read);
        // The reservation counts the session until its channel is taken.
        return new Opened(p.sock().c.session(database, () -> unreserve(p.sock())), p.at());
    }

    /** Opens a session on the leader, refreshing the layout when the leader can't be reached. */
    Opened openLeader(String database) throws SQLException {
        long deadline = System.nanoTime() + opts.failoverTimeoutMs() * 1_000_000L;
        long pause = 20;
        while (true) {
            String leader = layout().leader();
            long seen = epoch.get();
            try {
                return openOn(leader, null, database);
            } catch (SQLException e) {
                if (System.nanoTime() > deadline || !(nodeUnusable(e) || ClusterSession.lost(e))) {
                    throw e;
                }
                String l = namedLeader(e);
                if (l != null && !l.equals(leader) && hint(l)) {
                    continue; // another leader: at once
                }
                // The named leader can't be taken (a relayed layout: hint is a no-op): the backoff below, as Rust and Go
                // (review19 L9).
                if (l == null) {
                    if (serverError(e) == null) {
                        suspect(leader);
                    }
                    refresh(seen);
                }
                if (serverError(e) != null) {
                    // The node answered and refused, naming no other leader: wait before the next try, so a refusal
                    // isn't met by a login per millisecond (review18 #5).
                    sleep(pause);
                    pause = Math.min(pause * 2, 200);
                }
            }
        }
    }

    /** Opens a reader session on a copy the layout names (round robin), or on the leader when there is none. */
    Opened openReader(String database, ReadFrom from) throws SQLException {
        long deadline = System.nanoTime() + opts.failoverTimeoutMs() * 1_000_000L;
        long pause = 20;
        while (true) {
            ClusterLayout l = layout();
            long seen = epoch.get();
            List<String> copies = new ArrayList<>();
            List<String> all = new ArrayList<>(l.learners());
            all.addAll(l.voters());
            for (String a : all) {
                if (!a.equals(l.leader()) && !a.equals(l.leaderName()) && !isSuspect(a)
                        && (copies.isEmpty() || !copies.get(copies.size() - 1).equals(a))) {
                    copies.add(a);
                }
            }
            if (copies.isEmpty() || l.relayed()) {
                copies = List.of(l.leader());
            }
            String addr = copies.get((int) (nextReader.incrementAndGet() % copies.size()));
            try {
                return openOn(addr, from, database);
            } catch (SQLException e) {
                if (System.nanoTime() > deadline || !(nodeUnusable(e) || ClusterSession.lost(e))) {
                    throw e;
                }
                suspect(addr);
                if (copies.size() == 1) {
                    refresh(seen);
                }
                if (serverError(e) != null) {
                    sleep(pause); // refused, as in openLeader (review18 #5)
                    pause = Math.min(pause * 2, 200);
                }
            }
        }
    }
}
