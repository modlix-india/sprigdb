package sprig

// database/sql: the "sprig" driver. Each database/sql connection is one
// native connection with one session; database/sql pools them.
//
//	db, err := sql.Open("sprig", "sprig://acme.app:secret@db.example.com:54726/shop?tls=off&application=billing")
//
// DSN parameters: tls=off|required (default required), ca=<PEM file>,
// server_name=<name>, token=<API key or token> (BEARER; the user names the
// tenant), application=<name>, timeout=<duration>.

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"net/url"
	"reflect"
	"strings"
	"time"
)

func init() {
	sql.Register("sprig", &Driver{})
}

// Driver is the database/sql driver.
type Driver struct{}

// ParseDSN reads a DSN into a Config and a database.
func ParseDSN(dsn string) (Config, string, error) {
	u, err := url.Parse(dsn)
	if err != nil {
		return Config{}, "", err
	}
	if u.Scheme != "sprig" {
		return Config{}, "", fmt.Errorf("sprig: a DSN starts with sprig://, not %s://", u.Scheme)
	}
	cfg := Config{Addr: u.Host, User: u.User.Username()}
	cfg.Password, _ = u.User.Password()
	q := u.Query()
	switch q.Get("tls") {
	case "off":
		cfg.NoTLS = true
	case "", "required":
	default:
		return Config{}, "", fmt.Errorf("sprig: tls=%s", q.Get("tls"))
	}
	if ca := q.Get("ca"); ca != "" {
		if cfg.TLS, err = LoadCAFile(ca); err != nil {
			return Config{}, "", err
		}
	}
	if sn := q.Get("server_name"); sn != "" {
		if cfg.TLS == nil {
			cfg.TLS = defaultTLS()
		}
		cfg.TLS.ServerName = sn
	}
	cfg.Token = q.Get("token")
	cfg.Application = q.Get("application")
	if t := q.Get("timeout"); t != "" {
		if cfg.Timeout, err = time.ParseDuration(t); err != nil {
			return Config{}, "", err
		}
	}
	return cfg, strings.TrimPrefix(u.Path, "/"), nil
}

// Open opens a connection.
func (d *Driver) Open(dsn string) (driver.Conn, error) {
	c, err := d.OpenConnector(dsn)
	if err != nil {
		return nil, err
	}
	return c.Connect(context.Background())
}

// OpenConnector parses dsn once.
func (d *Driver) OpenConnector(dsn string) (driver.Connector, error) {
	cfg, db, err := ParseDSN(dsn)
	if err != nil {
		return nil, err
	}
	return &Connector{Config: cfg, Database: db}, nil
}

// Connector connects with a Config.
type Connector struct {
	Config   Config
	Database string
}

// Connect opens one native connection and its session.
func (k *Connector) Connect(ctx context.Context) (driver.Conn, error) {
	c, err := Connect(ctx, k.Config)
	if err != nil {
		return nil, err
	}
	s, err := c.Session(ctx, k.Database)
	if err != nil {
		c.Close()
		return nil, err
	}
	return &sqlConn{c: c, s: s}, nil
}

// Driver is the connector's driver.
func (k *Connector) Driver() driver.Driver { return &Driver{} }

type sqlConn struct {
	c *Conn
	s *Session
}

func (c *sqlConn) Session() *Session { return c.s }

func badConn(err error) error {
	var closed *ErrClosed
	if errors.As(err, &closed) {
		return driver.ErrBadConn
	}
	return err
}

func values(args []driver.NamedValue) ([]any, error) {
	out := make([]any, len(args))
	for i, a := range args {
		if a.Name != "" {
			return nil, errors.New("sprig: named parameters aren't supported; use ?")
		}
		switch v := a.Value.(type) {
		case time.Time:
			out[i] = v.Format("2006-01-02 15:04:05.999999")
		default:
			out[i] = v
		}
	}
	return out, nil
}

func (c *sqlConn) Prepare(query string) (driver.Stmt, error) {
	return c.PrepareContext(context.Background(), query)
}

func (c *sqlConn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	st, err := c.s.Prepare(ctx, query)
	if err != nil {
		return nil, badConn(err)
	}
	return &sqlStmt{c: c, st: st}, nil
}

func (c *sqlConn) Close() error { return c.c.Close() }

func (c *sqlConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

func (c *sqlConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	start := "BEGIN"
	if opts.ReadOnly {
		start = "START TRANSACTION READ ONLY"
	}
	if lvl := sql.IsolationLevel(opts.Isolation); lvl != sql.LevelDefault {
		names := map[sql.IsolationLevel]string{sql.LevelReadUncommitted: "READ UNCOMMITTED", sql.LevelReadCommitted: "READ COMMITTED",
			sql.LevelRepeatableRead: "REPEATABLE READ", sql.LevelSerializable: "SERIALIZABLE"}
		n, ok := names[lvl]
		if !ok {
			return nil, fmt.Errorf("sprig: isolation level %v isn't supported", lvl)
		}
		if _, err := c.s.Query(ctx, "SET TRANSACTION ISOLATION LEVEL "+n); err != nil {
			return nil, badConn(err)
		}
	}
	if _, err := c.s.Query(ctx, start); err != nil {
		return nil, badConn(err)
	}
	return &sqlTx{c: c}, nil
}

func (c *sqlConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	v, err := values(args)
	if err != nil {
		return nil, err
	}
	r, err := c.s.Query(ctx, query, v...)
	if err != nil {
		return nil, badConn(err)
	}
	return sqlResult(r), nil
}

func (c *sqlConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	v, err := values(args)
	if err != nil {
		return nil, err
	}
	r, err := c.s.Query(ctx, query, v...)
	if err != nil {
		return nil, badConn(err)
	}
	return &sqlRows{r: r}, nil
}

func (c *sqlConn) Ping(ctx context.Context) error { return badConn(c.c.Ping(ctx)) }

// ResetSession runs before a pooled connection is reused: one left inside
// a transaction (an abandoned Tx) is not reused.
func (c *sqlConn) ResetSession(context.Context) error {
	if c.c.Closed() || c.s.InTransaction() {
		return driver.ErrBadConn
	}
	return nil
}

func (c *sqlConn) IsValid() bool { return !c.c.Closed() }

// CheckNamedValue keeps the driver's own types (uint64, []byte) as they are.
func (c *sqlConn) CheckNamedValue(nv *driver.NamedValue) error {
	switch v := nv.Value.(type) {
	case nil, int64, uint64, float64, bool, []byte, string, time.Time:
		return nil
	case int:
		nv.Value = int64(v)
	case int32:
		nv.Value = int64(v)
	case uint32:
		nv.Value = uint64(v)
	case uint:
		nv.Value = uint64(v)
	case float32:
		nv.Value = float64(v)
	default:
		dv, err := driver.DefaultParameterConverter.ConvertValue(v)
		if err != nil {
			return err
		}
		nv.Value = dv
	}
	return nil
}

type sqlTx struct{ c *sqlConn }

func (t *sqlTx) Commit() error {
	_, err := t.c.s.Query(context.Background(), "COMMIT")
	return badConn(err)
}

func (t *sqlTx) Rollback() error {
	_, err := t.c.s.Query(context.Background(), "ROLLBACK")
	return badConn(err)
}

type sqlStmt struct {
	c  *sqlConn
	st *Statement
}

func (s *sqlStmt) Close() error {
	return badConn(s.c.s.CloseStatement(context.Background(), s.st))
}

func (s *sqlStmt) NumInput() int { return len(s.st.Params) }

func (s *sqlStmt) Exec(args []driver.Value) (driver.Result, error) {
	return nil, errors.New("sprig: use ExecContext")
}

func (s *sqlStmt) Query(args []driver.Value) (driver.Rows, error) {
	return nil, errors.New("sprig: use QueryContext")
}

func (s *sqlStmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	v, err := values(args)
	if err != nil {
		return nil, err
	}
	r, err := s.c.s.Execute(ctx, s.st, v...)
	if err != nil {
		return nil, badConn(err)
	}
	return sqlResult(r), nil
}

func (s *sqlStmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	v, err := values(args)
	if err != nil {
		return nil, err
	}
	r, err := s.c.s.Execute(ctx, s.st, v...)
	if err != nil {
		return nil, badConn(err)
	}
	return &sqlRows{r: r}, nil
}

func (s *sqlStmt) CheckNamedValue(nv *driver.NamedValue) error { return s.c.CheckNamedValue(nv) }

type sqlResultT struct{ r Result }

func sqlResult(r Result) driver.Result { return sqlResultT{r} }

func (r sqlResultT) LastInsertId() (int64, error) { return int64(r.r.LastInsertID), nil }
func (r sqlResultT) RowsAffected() (int64, error) { return int64(r.r.AffectedRows), nil }

type sqlRows struct {
	r   Result
	pos int
}

func (r *sqlRows) Columns() []string {
	out := make([]string, len(r.r.Columns))
	for i, c := range r.r.Columns {
		out[i] = c.Name
	}
	return out
}

func (r *sqlRows) Close() error { return nil }

// toDriver maps a row value onto database/sql's types: DATE and DATETIME
// become time.Time (UTC), DECIMAL and TIME text, YEAR an int64, a UINT64
// past int64 stays uint64 (scan it into a uint64 or a string), VECTOR its
// text form.
func toDriver(v any, c Column) driver.Value {
	switch x := v.(type) {
	case nil:
		return nil
	case int64, float64, string, []byte:
		return x
	case uint64:
		if x <= 1<<63-1 {
			return int64(x)
		}
		return fmt.Sprint(x)
	case float32:
		return float64(x)
	case uint16:
		return int64(x)
	case DecimalValue:
		return x.Text(c.Scale)
	case DateValue:
		return time.Date(int(x.Year), time.Month(x.Month), int(x.Day), 0, 0, 0, 0, time.UTC)
	case DateTimeValue:
		return time.Date(int(x.Date.Year), time.Month(x.Date.Month), int(x.Date.Day), int(x.Hour), int(x.Minute), int(x.Second), int(x.Micros)*1000, time.UTC)
	case TimeValue:
		return Canonical(x, c)
	case []float32:
		parts := make([]string, len(x))
		for i, f := range x {
			parts[i] = fmt.Sprint(f)
		}
		return "[" + strings.Join(parts, ",") + "]"
	}
	return fmt.Sprint(v)
}

func (r *sqlRows) Next(dest []driver.Value) error {
	if r.pos >= len(r.r.Rows) {
		return io.EOF
	}
	for i, v := range r.r.Rows[r.pos] {
		dest[i] = toDriver(v, r.r.Columns[i])
	}
	r.pos++
	return nil
}

func (r *sqlRows) ColumnTypeDatabaseTypeName(i int) string {
	return strings.ToUpper(r.r.Columns[i].SQLType)
}

func (r *sqlRows) ColumnTypeNullable(i int) (bool, bool) { return r.r.Columns[i].Nullable, true }

func (r *sqlRows) ColumnTypeScanType(i int) reflect.Type {
	switch r.r.Columns[i].Type {
	case Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32, Year:
		return reflect.TypeOf(int64(0))
	case UInt64:
		return reflect.TypeOf(uint64(0))
	case Float32, Float64:
		return reflect.TypeOf(float64(0))
	case Date, DateTime, Timestamp:
		return reflect.TypeOf(time.Time{})
	case Bytes, Bit, Document, Geometry:
		return reflect.TypeOf([]byte(nil))
	}
	return reflect.TypeOf("")
}

func (r *sqlRows) ColumnTypePrecisionScale(i int) (int64, int64, bool) {
	if r.r.Columns[i].Type == Decimal {
		return 65, int64(r.r.Columns[i].Scale), true
	}
	return 0, 0, false
}
