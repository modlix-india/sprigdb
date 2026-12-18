package io.sprigdb.jdbc;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

/** A smoke test against a live stack (SPRIG_LIVE_GW1_NATIVE, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD). */
public final class Live {
    private Live() {}

    static void check(boolean ok, String what) {
        if (!ok) {
            throw new AssertionError(what);
        }
    }

    public static void main(String[] a) throws Exception {
        String addr = System.getenv("SPRIG_LIVE_GW1_NATIVE");
        String extra = System.getenv("SPRIG_LIVE_URL_PARAMS");
        String url = "jdbc:sprig://" + addr + "/?tls=off&application=java-live" + (extra == null ? "" : extra);
        try (Connection c = DriverManager.getConnection(url, System.getenv("SPRIG_LIVE_USER"), System.getenv("SPRIG_LIVE_PASSWORD"));
             Statement s = c.createStatement()) {
            s.execute("CREATE DATABASE IF NOT EXISTS drv_java");
            s.execute("CREATE TABLE IF NOT EXISTS drv_java.t (id BIGINT PRIMARY KEY, v VARCHAR(20), d DECIMAL(10,2), at DATETIME(3))");
            s.execute("DELETE FROM drv_java.t");
            try (PreparedStatement ps = c.prepareStatement("INSERT INTO drv_java.t VALUES (?, ?, ?, ?)")) {
                ps.setLong(1, 1);
                ps.setString(2, "a");
                ps.setBigDecimal(3, new BigDecimal("1.50"));
                ps.setTimestamp(4, java.sql.Timestamp.valueOf("2024-02-29 13:45:01.25"));
                check(ps.executeUpdate() == 1, "insert");
            }
            try (ResultSet rs = s.executeQuery("SELECT id, v, d, at FROM drv_java.t")) {
                check(rs.next(), "a row");
                check(rs.getLong("id") == 1 && rs.getString("v").equals("a"), "values");
                check(rs.getBigDecimal("d").equals(new BigDecimal("1.50")), "decimal " + rs.getBigDecimal("d"));
                check(rs.getTimestamp("at").toString().equals("2024-02-29 13:45:01.25"), "timestamp " + rs.getTimestamp("at"));
                check(rs.getMetaData().getColumnCount() == 4, "metadata");
                check(!rs.next(), "one row");
            }
            c.setAutoCommit(false);
            s.execute("INSERT INTO drv_java.t (id, v) VALUES (2, 'b')");
            c.rollback();
            c.setAutoCommit(true);
            try (ResultSet rs = s.executeQuery("SELECT COUNT(*) FROM drv_java.t")) {
                check(rs.next() && rs.getInt(1) == 1, "rolled back");
            }
            try {
                s.execute("SELECT * FROM drv_java.no_such_table");
                check(false, "no error for a missing table");
            } catch (SQLException e) {
                check(e.getErrorCode() == 1146, "1146, got " + e.getErrorCode());
            }
            check(c.getMetaData().getDatabaseProductName().equals("SprigDB"), "product");
            s.execute("DROP DATABASE drv_java");
        }
        System.out.println("JAVA_LIVE PASS");
        SprigDriver.closeClusters();
    }
}
