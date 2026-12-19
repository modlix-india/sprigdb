package io.sprigdb.jdbc;

import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.DriverPropertyInfo;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.SQLNonTransientConnectionException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.Properties;
import java.util.logging.Logger;

/**
 * SprigDB's JDBC driver, on the native protocol (port 54726).
 *
 * <p>URL: {@code jdbc:sprig://host[:port][,host[:port]...][/database][?tls=off&application=name&connectTimeout=ms]},
 * with {@code user} and {@code password} (or {@code token}) as properties or URL parameters. {@code user} is {@code
 * tenant.user}.
 *
 * <p>By default (the smart driver, SE2495) every JDBC connection is a channel on one of a few sockets per node, kept
 * by one {@link Cluster} per URL and login in this process: the hosts are seeds, the driver asks where the tenant is
 * served and connects there itself, and a node failure or leader move is handled inside the driver (SE2499). More
 * parameters: {@code smart=on|off} (off: one native connection per JDBC connection, to the first host), {@code
 * readFrom=follower|nearest} (read-only reader connections on a copy), {@code maxLagMs}, {@code maxSocketsPerNode}
 * (4), {@code sessionsPerSocket} (16), {@code failoverTimeout} (ms, 10000), {@code livenessTimeoutMs} (2000; a socket
 * with a request waiting that reads nothing for this long is closed, a ping going out at half of it; 0: off).
 */
public final class SprigDriver implements java.sql.Driver {
    static final String PREFIX = "jdbc:sprig://";

    /** The clusters of this process, by URL and login. */
    private static final Map<String, Cluster> CLUSTERS = new ConcurrentHashMap<>();
    /** One lock per cluster key, so a slow first connect holds up only connections of its own key (review18 smarttp 1). */
    private static final Map<String, Object> MAKING = new ConcurrentHashMap<>();
    /** closeClusters() calls so far, under CLOSING: a cluster that connected across one isn't kept (review19 L11). */
    private static final Object CLOSING = new Object();
    private static long closes;

    static {
        try {
            DriverManager.registerDriver(new SprigDriver());
        } catch (SQLException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    /** A parsed URL. */
    record Url(String hosts, String database, Properties props) {
        static Url parse(String url, Properties info) throws SQLException {
            String rest = url.substring(PREFIX.length());
            int end = rest.length();
            for (char c : new char[] {'/', '?'}) {
                int i = rest.indexOf(c);
                if (i >= 0 && i < end) {
                    end = i;
                }
            }
            String hosts = rest.substring(0, end);
            String path = rest.substring(end);
            String query = null;
            int q = path.indexOf('?');
            if (q >= 0) {
                query = path.substring(q + 1);
                path = path.substring(0, q);
            }
            Properties p = new Properties();
            if (info != null) {
                p.putAll(info);
            }
            if (query != null && !query.isEmpty()) {
                for (String kv : query.split("&")) {
                    int i = kv.indexOf('=');
                    String k = URLDecoder.decode(i < 0 ? kv : kv.substring(0, i), StandardCharsets.UTF_8);
                    String v = i < 0 ? "" : URLDecoder.decode(kv.substring(i + 1), StandardCharsets.UTF_8);
                    p.setProperty(k, v);
                }
            }
            if (hosts.isBlank()) {
                throw new SQLNonTransientConnectionException("the URL names no host", "08001");
            }
            String db = path.length() <= 1 ? null : URLDecoder.decode(path.substring(1), StandardCharsets.UTF_8);
            return new Url(hosts, db, p);
        }

        int num(String name, int dflt) throws SQLException {
            String v = props.getProperty(name);
            if (v == null || v.isEmpty()) {
                return dflt;
            }
            try {
                int n = Integer.parseInt(v);
                if (n >= 0) {
                    return n;
                }
            } catch (NumberFormatException ignored) {
                // below
            }
            throw new SQLNonTransientConnectionException(name + "=" + v, "08001");
        }

        boolean smart() throws SQLException {
            String v = props.getProperty("smart", "on");
            return switch (v) {
                case "on", "true", "1", "" -> true;
                case "off", "false", "0" -> false;
                default -> throw new SQLNonTransientConnectionException("smart=" + v, "08001");
            };
        }

        Cluster.ReadFrom readFrom() throws SQLException {
            String v = props.getProperty("readFrom", "");
            return switch (v) {
                case "", "leader" -> null;
                case "follower", "nearest" -> new Cluster.ReadFrom(v, num("maxLagMs", 0));
                default -> throw new SQLNonTransientConnectionException("readFrom=" + v, "08001");
            };
        }

        Cluster.Options options() throws SQLException {
            Cluster.Options d = Cluster.Options.defaults();
            return new Cluster.Options(Math.max(1, num("maxSocketsPerNode", d.maxSocketsPerNode())),
                    Math.max(1, num("sessionsPerSocket", d.sessionsPerSocket())), d.socketRequestsPerS(),
                    num("failoverTimeout", (int) d.failoverTimeoutMs()), d.retries());
        }

        NativeConnection.Options native0(String host) throws SQLException {
            NativeConnection.HostPort hp = NativeConnection.HostPort.parse(host);
            return new NativeConnection.Options(hp.host(), hp.port(), props.getProperty("user", ""),
                    props.getProperty("password"), props.getProperty("token"),
                    !"off".equals(props.getProperty("tls", "required")), props.getProperty("application"),
                    num("connectTimeout", 10000), Map.of(), num("livenessTimeoutMs", NativeConnection.LIVENESS_MS));
        }
    }

    @Override
    public Connection connect(String url, Properties info) throws SQLException {
        if (!acceptsURL(url)) {
            return null;
        }
        Url u = Url.parse(url, info);
        String first = u.hosts().split(",")[0];
        if (!u.smart()) {
            if (!u.props().getProperty("readFrom", "").isEmpty()) {
                throw new SQLNonTransientConnectionException("readFrom needs the smart driver (smart=on)", "08001");
            }
            NativeConnection c = new NativeConnection(u.native0(first));
            try {
                return new SprigConnection(c, c.session(u.database()), url);
            } catch (SQLException e) {
                c.close();
                throw e;
            }
        }
        Cluster cl = cluster(url, u);
        Cluster.ReadFrom rf = u.readFrom();
        ClusterSession s = rf == null ? cl.session(u.database()) : cl.reader(u.database(), rf);
        return new SprigConnection(null, s, url);
    }

    /** The process's cluster for this URL and login, made at its first connection. */
    static Cluster cluster(String url, Url u) throws SQLException {
        String key = url + "\u0000" + u.props().getProperty("user", "") + "\u0000" + u.props().getProperty("password", "")
                + "\u0000" + u.props().getProperty("token", "");
        Cluster c = CLUSTERS.get(key);
        if (c != null) {
            return c;
        }
        synchronized (MAKING.computeIfAbsent(key, k -> new Object())) {
            c = CLUSTERS.get(key);
            if (c == null) {
                long seen;
                synchronized (CLOSING) {
                    seen = closes;
                }
                c = new Cluster(u.hosts(), u.native0(u.hosts().split(",")[0]), u.options());
                synchronized (CLOSING) {
                    if (closes == seen) {
                        CLUSTERS.put(key, c);
                        return c;
                    }
                }
                // closeClusters() ran while it connected: not kept, and its sockets close.
                c.close();
                throw new Cluster.ClusterClosed();
            }
            return c;
        }
    }

    /** Closes every cluster's sockets (their connections end); later connections make new ones. */
    public static void closeClusters() {
        List<Cluster> all = new java.util.ArrayList<>();
        synchronized (CLOSING) {
            closes++;
            for (String k : List.copyOf(CLUSTERS.keySet())) {
                Cluster c = CLUSTERS.remove(k);
                if (c != null) {
                    all.add(c);
                }
            }
        }
        all.forEach(Cluster::close);
    }

    @Override
    public boolean acceptsURL(String url) {
        return url != null && url.startsWith(PREFIX);
    }

    @Override
    public DriverPropertyInfo[] getPropertyInfo(String url, Properties info) {
        return new DriverPropertyInfo[] {
            new DriverPropertyInfo("user", info == null ? null : info.getProperty("user")),
            new DriverPropertyInfo("password", null),
            new DriverPropertyInfo("token", null),
            new DriverPropertyInfo("tls", "required"),
            new DriverPropertyInfo("application", null),
            new DriverPropertyInfo("smart", "on"),
            new DriverPropertyInfo("readFrom", null),
            new DriverPropertyInfo("livenessTimeoutMs", Integer.toString(NativeConnection.LIVENESS_MS)),
        };
    }

    @Override
    public int getMajorVersion() {
        return 0;
    }

    @Override
    public int getMinorVersion() {
        return 1;
    }

    @Override
    public boolean jdbcCompliant() {
        return false;
    }

    @Override
    public Logger getParentLogger() throws SQLFeatureNotSupportedException {
        throw new SQLFeatureNotSupportedException("getParentLogger");
    }
}
