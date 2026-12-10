package io.sprigdb.jdbc;

/** A result column, from a ResultHeader. */
public final class Column {
    final String name;
    final String originalName;
    final String table;
    final String database;
    final int type;
    final String sqlType;
    final int scale;
    final boolean nullable;
    final boolean primaryKey;
    final boolean autoIncrement;

    Column(byte[] body) {
        String n = "", on = "", t = "", db = "", st = "";
        int ty = 0, sc = 0;
        boolean nu = false, pk = false, ai = false;
        for (Proto.Field f : Proto.fields(body)) {
            switch (f.num) {
                case 1 -> n = f.str();
                case 2 -> on = f.str();
                case 3 -> t = f.str();
                case 4 -> db = f.str();
                case 5 -> ty = (int) f.u;
                case 6 -> st = f.str();
                case 7 -> sc = (int) f.u;
                case 9 -> nu = f.u != 0;
                case 10 -> pk = f.u != 0;
                case 11 -> ai = f.u != 0;
                default -> { }
            }
        }
        name = n;
        originalName = on;
        table = t;
        database = db;
        type = ty;
        sqlType = st;
        scale = sc;
        nullable = nu;
        primaryKey = pk;
        autoIncrement = ai;
    }

    /** The name as the statement wrote it. */
    public String name() {
        return name;
    }

    /** The wire type's name: {@code Int64}, {@code String}, {@code Decimal}, ... */
    public String wireType() {
        return type > 0 && type < Rows.NAMES.length ? Rows.NAMES[type] : "Unknown";
    }

    /** The SQL type: {@code bigint}, {@code varchar}, ... */
    public String sqlType() {
        return sqlType;
    }

    public int scale() {
        return scale;
    }
}
