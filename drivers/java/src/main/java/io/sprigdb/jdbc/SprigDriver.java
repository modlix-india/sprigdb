package io.sprigdb.jdbc;

import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.DriverPropertyInfo;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.util.Properties;
import java.util.logging.Logger;

/**
 * SprigDB's JDBC driver, on the native protocol (port 54726).
 *
 * <p>URL: {@code jdbc:sprig://host[:port][/database][?tls=off&application=name&connectTimeout=ms]}, with {@code
 * user} and {@code password} (or {@code token}) as properties or URL parameters. {@code user} is {@code
 * tenant.user}.
 */
public final class SprigDriver implements java.sql.Driver {
    static final String PREFIX = "jdbc:sprig://";

    static {
        try {
            DriverManager.registerDriver(new SprigDriver());
        } catch (SQLException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    @Override
    public Connection connect(String url, Properties info) throws SQLException {
        if (!acceptsURL(url)) {
            return null;
        }
        URI u = URI.create("sprig://" + url.substring(PREFIX.length()));
        Properties p = new Properties();
        if (info != null) {
            p.putAll(info);
        }
        if (u.getRawQuery() != null) {
            for (String kv : u.getRawQuery().split("&")) {
                int i = kv.indexOf('=');
                String k = URLDecoder.decode(i < 0 ? kv : kv.substring(0, i), StandardCharsets.UTF_8);
                String v = i < 0 ? "" : URLDecoder.decode(kv.substring(i + 1), StandardCharsets.UTF_8);
                p.setProperty(k, v);
            }
        }
        String db = u.getPath() == null || u.getPath().length() <= 1 ? null : u.getPath().substring(1);
        int timeout = Integer.parseInt(p.getProperty("connectTimeout", "10000"));
        NativeConnection.Options o = new NativeConnection.Options(u.getHost(), u.getPort() < 0 ? 54726 : u.getPort(),
                p.getProperty("user", ""), p.getProperty("password"), p.getProperty("token"),
                !"off".equals(p.getProperty("tls", "required")), p.getProperty("application"), timeout);
        NativeConnection c = new NativeConnection(o);
        try {
            return new SprigConnection(c, c.session(db), url);
        } catch (SQLException e) {
            c.close();
            throw e;
        }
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
