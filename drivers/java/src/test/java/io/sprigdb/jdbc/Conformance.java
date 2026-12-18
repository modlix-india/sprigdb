package io.sprigdb.jdbc;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

/**
 * The conformance suite (drivers/conformance) for this driver: each recorded case runs against the replay server
 * (its binary in SPRIG_CONFORMANCE_SERVER), which checks the frames this driver sends; the results must equal the
 * recorded ones. Run with the cases folder as the argument; exits 1 on a failure.
 */
public final class Conformance {
    private Conformance() {}

    static Object param(Map<String, Object> p) {
        String v = (String) p.get("value");
        return switch ((String) p.get("type")) {
            case "null" -> null;
            case "int" -> Long.parseLong(v);
            case "uint" -> new BigInteger(v);
            case "f64" -> Double.parseDouble(v);
            case "text" -> v;
            case "bytes" -> HexFormat.of().parseHex(v.startsWith("0x") ? v.substring(2) : v);
            default -> throw new IllegalArgumentException("no parameter type " + p.get("type"));
        };
    }

    static Map<String, Object> result(NativeSession.Result r) {
        Map<String, Object> m = new LinkedHashMap<>();
        List<Object> cols = new ArrayList<>();
        for (Column c : r.columns) {
            Map<String, Object> cm = new LinkedHashMap<>();
            cm.put("name", c.name);
            cm.put("type", c.wireType());
            cm.put("sql_type", c.sqlType);
            cols.add(cm);
        }
        List<Object> rows = new ArrayList<>();
        for (Object[] row : r.rows) {
            List<Object> vals = new ArrayList<>();
            for (int i = 0; i < row.length; i++) {
                vals.add(Rows.canonical(row[i], r.columns.get(i)));
            }
            rows.add(vals);
        }
        m.put("columns", cols);
        m.put("rows", rows);
        m.put("affected_rows", r.affectedRows);
        m.put("last_insert_id", r.lastInsertId);
        m.put("warnings", (long) r.warnings);
        m.put("in_transaction", r.inTransaction);
        m.put("truncated", r.truncated);
        m.put("committed", r.commitTs != 0);
        return m;
    }

    static Map<String, Object> error(SQLException e) {
        Map<String, Object> m = new LinkedHashMap<>();
        Map<String, Object> err = new LinkedHashMap<>();
        if (e instanceof ServerError s) {
            err.put("code", (long) s.getErrorCode());
            err.put("sqlstate", s.getSQLState());
            err.put("message", s.getMessage());
            err.put("retryable", s.retryable);
            if (!s.leader.isEmpty()) {
                err.put("leader", s.leader);
            }
        } else if (e.getCause() instanceof ServerError s) {
            return error(s);
        } else {
            err.put("driver", e.getMessage());
        }
        m.put("error", err);
        return m;
    }

    static Map<String, Object> layout(Layout l) {
        Map<String, Object> m = new LinkedHashMap<>();
        if (l == null) {
            m.put("layout", null);
            return m;
        }
        List<Object> units = new ArrayList<>();
        for (Layout.UnitLayout u : l.units()) {
            Map<String, Object> um = new LinkedHashMap<>();
            um.put("unit", u.unit());
            um.put("leader", u.leader());
            um.put("voters", new ArrayList<Object>(u.voters()));
            um.put("learners", new ArrayList<Object>(u.learners()));
            units.add(um);
        }
        Map<String, Object> lm = new LinkedHashMap<>();
        lm.put("node", l.node());
        lm.put("units", units);
        m.put("layout", lm);
        return m;
    }

    static Map<String, Object> ok() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("ok", true);
        return m;
    }

    @SuppressWarnings("unchecked")
    static List<Object> run(NativeConnection conn, List<Object> steps) {
        Map<String, NativeSession> sessions = new LinkedHashMap<>();
        Map<String, NativeSession.Prepared> stmts = new LinkedHashMap<>();
        List<Object> out = new ArrayList<>();
        for (Object o : steps) {
            Map<String, Object> s = (Map<String, Object>) o;
            String name = (String) s.getOrDefault("session", "a");
            String st = (String) s.getOrDefault("statement", "s");
            List<Object> ps = (List<Object>) s.getOrDefault("params", List.of());
            Object[] args = ps.stream().map(p -> param((Map<String, Object>) p)).toArray();
            NativeSession sess = sessions.get(name);
            Object got;
            try {
                switch ((String) s.get("op")) {
                    case "login" -> got = ok();
                    case "layout" -> got = layout(conn.layout());
                    case "open" -> {
                        sessions.put(name, conn.session((String) s.get("database")));
                        got = ok();
                    }
                    case "close" -> {
                        sessions.remove(name);
                        sess.close();
                        got = ok();
                    }
                    case "limits" -> {
                        sess.maxRows = ((Number) s.getOrDefault("max_rows", 0L)).longValue();
                        sess.maxBytes = ((Number) s.getOrDefault("max_bytes", 0L)).longValue();
                        got = ok();
                    }
                    case "query", "query_params" -> got = result(sess.query((String) s.get("sql"), args, 0));
                    case "prepare" -> {
                        NativeSession.Prepared p = sess.prepare((String) s.get("sql"));
                        stmts.put(st, p);
                        Map<String, Object> m = new LinkedHashMap<>();
                        m.put("params", (long) p.params.size());
                        List<Object> names = new ArrayList<>();
                        p.columns.forEach(c -> names.add(c.name));
                        m.put("columns", names);
                        got = m;
                    }
                    case "execute" -> got = result(sess.execute(stmts.get(st), args, 0));
                    case "close_statement" -> {
                        sess.closeStatement(stmts.remove(st));
                        got = ok();
                    }
                    default -> throw new IllegalArgumentException("no step " + s.get("op"));
                }
            } catch (SQLException e) {
                got = error(e);
            }
            out.add(got);
        }
        if (!sessions.isEmpty()) {
            throw new IllegalStateException("a case closes its sessions");
        }
        return out;
    }

    /** Numbers compare as numbers whatever their Java type. */
    static boolean same(Object a, Object b) {
        if (a instanceof Number x && b instanceof Number y) {
            return x.doubleValue() == y.doubleValue();
        }
        if (a instanceof Map<?, ?> x && b instanceof Map<?, ?> y) {
            if (!x.keySet().equals(y.keySet())) {
                return false;
            }
            return x.keySet().stream().allMatch(k -> same(x.get(k), y.get(k)));
        }
        if (a instanceof List<?> x && b instanceof List<?> y) {
            if (x.size() != y.size()) {
                return false;
            }
            for (int i = 0; i < x.size(); i++) {
                if (!same(x.get(i), y.get(i))) {
                    return false;
                }
            }
            return true;
        }
        return java.util.Objects.equals(a, b);
    }

    @SuppressWarnings("unchecked")
    public static void main(String[] a) throws Exception {
        String server = System.getenv("SPRIG_CONFORMANCE_SERVER");
        List<Path> files;
        try (Stream<Path> st = Files.list(Path.of(a[0]))) {
            files = st.filter(p -> p.toString().endsWith(".json")).sorted().toList();
        }
        int ran = 0, failed = 0;
        for (Path f : files) {
            Map<String, Object> c = (Map<String, Object>) Json.parse(Files.readString(f, StandardCharsets.UTF_8));
            if (((List<Object>) c.get("frames")).isEmpty()) {
                continue;
            }
            ran++;
            Process p = new ProcessBuilder(server, f.toString()).redirectErrorStream(true).start();
            BufferedReader r = new BufferedReader(new InputStreamReader(p.getInputStream(), StandardCharsets.UTF_8));
            String line = r.readLine();
            String addr = line.substring("listening ".length());
            int colon = addr.lastIndexOf(':');
            Map<String, Object> login = (Map<String, Object>) c.get("login");
            boolean redirect = Boolean.TRUE.equals(login.get("redirect"));
            List<Object> got;
            try {
                NativeConnection conn = new NativeConnection(new NativeConnection.Options(addr.substring(0, colon),
                        Integer.parseInt(addr.substring(colon + 1)), (String) login.get("user"),
                        (String) login.get("password"), null, false, null, 10000,
                        redirect ? Map.of("sprig_redirect", "1") : Map.of()));
                got = run(conn, (List<Object>) c.get("steps"));
                conn.close();
            } catch (SQLException e) {
                if (!redirect) {
                    throw e;
                }
                got = new ArrayList<>(List.of(error(e))); // a refused login: the login step's result
            }
            StringBuilder rest = new StringBuilder();
            for (String l; (l = r.readLine()) != null; ) {
                rest.append(l).append('\n');
            }
            int code = p.waitFor();
            List<Object> want = (List<Object>) c.get("results");
            boolean ok = code == 0 && got.size() == want.size();
            for (int i = 0; ok && i < got.size(); i++) {
                if (!same(got.get(i), want.get(i))) {
                    ok = false;
                    System.out.println(c.get("name") + " step " + i + ":\n got  " + got.get(i) + "\n want " + want.get(i));
                }
            }
            if (code != 0) {
                System.out.println(c.get("name") + ": the replay server said\n" + rest);
            }
            System.out.println((ok ? "PASS " : "FAIL ") + c.get("name"));
            if (!ok) {
                failed++;
            }
        }
        System.out.println(ran + " cases, " + failed + " failed");
        System.exit(failed == 0 && ran > 0 ? 0 : 1);
    }
}
