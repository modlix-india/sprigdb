package sprig

// database/sql: the "sprig" driver.
//
//	db, err := sql.Open("sprig", "sprig://acme.app:secret@db1:54726,db2:54726/shop?tls=off&application=billing")
//
// By default (the smart driver, SE2495) each database/sql connection is a
// channel on one of a few sockets per node that the sql.DB's Cluster
// keeps: the hosts are seeds, the driver asks the server where the tenant
// is served and connects there itself, and a node failure or leader move is
// handled inside the driver (SE2499). smart=off keeps one native connection
// with one session per database/sql connection, to the first host.
//
// DSN parameters: tls=off|required (default required), ca=<PEM file>,
// server_name=<name>, token=<API key or token> (BEARER; the user names the
// tenant), application=<name>, timeout=<duration>; smart=on|off (default
// on), readFrom=follower|nearest (every connection a read-only reader on a
// copy), maxLagMs=<ms> (nearest), maxSocketsPerNode=<n> (4),
// sessionsPerSocket=<n> (16), failoverTimeout=<duration> (10s),
// retries=<n> (3; 0: none), livenessTimeout=<duration> (2s; 0: off: a
// socket on which a request waits and nothing arrives for this long, not
// even a ping's answer, is closed and its sessions fail over).

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"time"
)

func init() {
	sql.Register("sprig", &Driver{})
}

// Driver is the database/sql driver.
type Driver struct{}

// DSN is a parsed DSN.
type DSN struct {
	Config   Config
	Database string
	// Smart: connections are channels of a Cluster (the default).
	Smart    bool
	Options  ClusterOptions
	ReadFrom *ReadFrom
}

// ParseDSN reads a DSN into a Config and a database.
func ParseDSN(dsn string) (Config, string, error) {
	d, err := ParseDSNFull(dsn)
	return d.Config, d.Database, err
}

// ParseDSNFull reads every part of a DSN. The host part may list several
// host:port seeds separated by commas.
func ParseDSNFull(dsn string) (DSN, error) {
	rest, ok := strings.CutPrefix(dsn, "sprig://")
	if !ok {
		scheme, _, _ := strings.Cut(dsn, "://")
		return DSN{}, fmt.Errorf("sprig: a DSN starts with sprig://, not %s://", scheme)
	}
	// The authority ends at the first / or ?; its hosts are read here
	// (url.Parse takes one host only). User info is percent-encoded.
	end := len(rest)
	if i := strings.IndexAny(rest, "/?"); i >= 0 {
		end = i
	}
	auth := rest[:end]
	from := strings.LastIndex(auth, "@") + 1
	hosts := auth[from:]
	u, err := url.Parse("sprig://" + auth[:from] + "seeds" + rest[end:])
	if err != nil {
		return DSN{}, err
	}
	cfg := Config{Addr: hosts, User: u.User.Username()}
	cfg.Password, _ = u.User.Password()
	q := u.Query()
	switch q.Get("tls") {
	case "off":
		cfg.NoTLS = true
	case "", "required":
	default:
		return DSN{}, fmt.Errorf("sprig: tls=%s", q.Get("tls"))
	}
	if ca := q.Get("ca"); ca != "" {
		if cfg.TLS, err = LoadCAFile(ca); err != nil {
			return DSN{}, err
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
			return DSN{}, err
		}
	}
	if t := q.Get("livenessTimeout"); t != "" {
		if cfg.LivenessTimeout, err = time.ParseDuration(t); err != nil || cfg.LivenessTimeout < 0 {
			return DSN{}, fmt.Errorf("sprig: livenessTimeout=%s", t)
		}
		if cfg.LivenessTimeout == 0 {
			cfg.LivenessTimeout = -1 // off
		}
	}
	d := DSN{Config: cfg, Database: strings.TrimPrefix(u.Path, "/"), Smart: true, Options: DefaultClusterOptions()}
	switch q.Get("smart") {
	case "", "on", "1", "true":
	case "off", "0", "false":
		d.Smart = false
	default:
		return DSN{}, fmt.Errorf("sprig: smart=%s", q.Get("smart"))
	}
	num := func(name string, into *int) error {
		if v := q.Get(name); v != "" {
			n, err := strconv.Atoi(v)
			if err != nil || n < 1 {
				return fmt.Errorf("sprig: %s=%s", name, v)
			}
			*into = n
		}
		return nil
	}
	if err := num("maxSocketsPerNode", &d.Options.MaxSocketsPerNode); err != nil {
		return DSN{}, err
	}
	if err := num("sessionsPerSocket", &d.Options.SessionsPerSocket); err != nil {
		return DSN{}, err
	}
	if v := q.Get("retries"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			return DSN{}, fmt.Errorf("sprig: retries=%s", v)
		}
		d.Options.Retries = n
		if n == 0 {
			d.Options.Retries = -1 // none
		}
	}
	if t := q.Get("failoverTimeout"); t != "" {
		if d.Options.FailoverTimeout, err = time.ParseDuration(t); err != nil {
			return DSN{}, err
		}
	}
	switch rf := q.Get("readFrom"); rf {
	case "", "leader":
	case "follower", "nearest":
		d.ReadFrom = &ReadFrom{Kind: rf}
		lag := 0
		if err := num("maxLagMs", &lag); err != nil {
			return DSN{}, err
		}
		d.ReadFrom.MaxLag = time.Duration(lag) * time.Millisecond
	default:
		return DSN{}, fmt.Errorf("sprig: readFrom=%s", rf)
	}
	if len(Seeds(cfg.Addr)) == 0 {
		return DSN{}, errors.New("sprig: a DSN names at least one host")
	}
	if !d.Smart {
		// Today's driver: the first host.
		d.Config.Addr = Seeds(cfg.Addr)[0]
		if d.ReadFrom != nil {
			return DSN{}, errors.New("sprig: readFrom needs the smart driver (smart=on)")
		}
	}
	return d, nil
}

// Open opens a connection.
func (d *Driver) Open(dsn string) (driver.Conn, error) {
	c, err := d.OpenConnector(dsn)
	if err != nil {
		return nil, err
	}
	return c.Connect(context.Background())
}

// OpenConnector parses dsn once; sql.OpenDB / sql.Open keep one connector
// (and with the smart driver, one Cluster) per sql.DB.
func (d *Driver) OpenConnector(dsn string) (driver.Connector, error) {
	p, err := ParseDSNFull(dsn)
	if err != nil {
		return nil, err
	}
	return &Connector{Config: p.Config, Database: p.Database, Smart: p.Smart, Options: p.Options, ReadFrom: p.ReadFrom}, nil
}

// Connector connects with a Config. With Smart, its connections are
// channels of one Cluster, made at the first Connect.
type Connector struct {
	Config   Config
	Database string
	Smart    bool
	Options  ClusterOptions
	ReadFrom *ReadFrom

	mu      sync.Mutex
	cluster *Cluster
}

// Cluster is the connector's cluster (nil before the first smart connect).
func (k *Connector) Cluster() *Cluster {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.cluster
}

func (k *Connector) getCluster(ctx context.Context) (*Cluster, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.cluster == nil {
		c, err := NewCluster(ctx, k.Config, k.Options)
		if err != nil {
			return nil, err
		}
		k.cluster = c
	}
	return k.cluster, nil
}

// Connect opens a database/sql connection: a channel of the cluster, or
// (not Smart) one native connection and its session.
func (k *Connector) Connect(ctx context.Context) (driver.Conn, error) {
	if k.Smart {
		cl, err := k.getCluster(ctx)
		if err != nil {
			return nil, err
		}
		var cs *ClusterSession
		if k.ReadFrom != nil {
			cs, err = cl.Reader(ctx, k.Database, *k.ReadFrom)
		} else {
			cs, err = cl.Session(ctx, k.Database)
		}
		if err != nil {
			return nil, err
		}
		return &sqlConn{s: &smartSession{s: cs}}, nil
	}
	c, err := Connect(ctx, k.Config)
	if err != nil {
		return nil, err
	}
	s, err := c.Session(ctx, k.Database)
	if err != nil {
		c.Close()
		return nil, err
	}
	return &sqlConn{s: &plainSession{c: c, s: s}}, nil
}

// Driver is the connector's driver.
func (k *Connector) Driver() driver.Driver { return &Driver{} }

// Close closes the cluster's sockets (sql.DB.Close calls it).
func (k *Connector) Close() error {
	k.mu.Lock()
	c := k.cluster
	k.cluster = nil
	k.mu.Unlock()
	if c != nil {
		return c.Close()
	}
	return nil
}

// sqlSession is what a database/sql connection runs on: one native
// connection's session, or a cluster session.
type sqlSession interface {
	query(ctx context.Context, sql string, args []any) (Result, error)
	prepare(ctx context.Context, sql string) (sqlPrepared, error)
	inTransaction() bool
	ping(ctx context.Context) error
	valid() bool
	reset() error
	close() error
	// err maps an error onto database/sql's rules.
	err(error) error
}

type sqlPrepared interface {
	numInput() int
	execute(ctx context.Context, args []any) (Result, error)
	close(ctx context.Context) error
}

type plainSession struct {
	c *Conn
	s *Session
}

func (p *plainSession) query(ctx context.Context, sql string, args []any) (Result, error) {
	return p.s.Query(ctx, sql, args...)
}

func (p *plainSession) prepare(ctx context.Context, sql string) (sqlPrepared, error) {
	st, err := p.s.Prepare(ctx, sql)
	if err != nil {
		return nil, err
	}
	return &plainPrepared{s: p.s, st: st}, nil
}

func (p *plainSession) inTransaction() bool            { return p.s.InTransaction() }
func (p *plainSession) ping(ctx context.Context) error { return p.c.Ping(ctx) }
func (p *plainSession) valid() bool                    { return !p.c.Closed() }
func (p *plainSession) close() error                   { return p.c.Close() }
func (p *plainSession) err(err error) error            { return badConn(err) }

func (p *plainSession) reset() error {
	if p.c.Closed() || p.s.InTransaction() {
		return driver.ErrBadConn
	}
	return nil
}

type plainPrepared struct {
	s  *Session
	st *Statement
}

func (p *plainPrepared) numInput() int { return len(p.st.Params) }
func (p *plainPrepared) execute(ctx context.Context, args []any) (Result, error) {
	return p.s.Execute(ctx, p.st, args...)
}
func (p *plainPrepared) close(ctx context.Context) error { return p.s.CloseStatement(ctx, p.st) }

type smartSession struct {
	s      *ClusterSession
	closed bool
}

func (p *smartSession) query(ctx context.Context, sql string, args []any) (Result, error) {
	return p.s.Query(ctx, sql, args...)
}

func (p *smartSession) prepare(ctx context.Context, sql string) (sqlPrepared, error) {
	st, err := p.s.Prepare(ctx, sql)
	if err != nil {
		return nil, err
	}
	return &smartPrepared{s: p.s, st: st}, nil
}

func (p *smartSession) inTransaction() bool            { return p.s.InTransaction() }
func (p *smartSession) ping(ctx context.Context) error { return p.s.Ping(ctx) }
func (p *smartSession) valid() bool                    { return !p.closed }

func (p *smartSession) close() error {
	p.closed = true
	return p.s.Close(context.Background())
}

// reset: a pool reusing the connection has given up any transaction it
// lost; one left inside a live transaction (an abandoned Tx) isn't reused.
func (p *smartSession) reset() error {
	p.s.ResetLostTransaction()
	if p.closed || p.s.InTransaction() {
		return driver.ErrBadConn
	}
	return nil
}

// err: SE2499 in database/sql. driver.ErrBadConn (database/sql then runs
// the call again on another connection) only when the request certainly
// wasn't sent; a request whose socket broke while it waited may have run,
// so its error goes to the caller; the lost-transaction guard's refusal
// goes to the caller as is.
func (p *smartSession) err(err error) error {
	if err == nil {
		return nil
	}
	var t *txnLostError
	if errors.As(err, &t) {
		return t
	}
	var n *notSentError
	if errors.As(err, &n) {
		if isClosedErr(n.err) {
			return driver.ErrBadConn
		}
		return n.err
	}
	return err
}

type smartPrepared struct {
	s  *ClusterSession
	st *ClusterStatement
}

func (p *smartPrepared) numInput() int { return len(p.st.Params) }
func (p *smartPrepared) execute(ctx context.Context, args []any) (Result, error) {
	return p.s.Execute(ctx, p.st, args...)
}
func (p *smartPrepared) close(ctx context.Context) error { return p.s.CloseStatement(ctx, p.st) }

type sqlConn struct {
	s sqlSession
}

// Session is the connection's native session (nil with the smart driver:
// see ClusterSession).
func (c *sqlConn) Session() *Session {
	if p, ok := c.s.(*plainSession); ok {
		return p.s
	}
	return nil
}

// ClusterSession is the connection's cluster session (nil with smart=off).
func (c *sqlConn) ClusterSession() *ClusterSession {
	if p, ok := c.s.(*smartSession); ok {
		return p.s
	}
	return nil
}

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
	st, err := c.s.prepare(ctx, query)
	if err != nil {
		return nil, c.s.err(err)
	}
	return &sqlStmt{c: c, st: st}, nil
}

func (c *sqlConn) Close() error { return c.s.close() }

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
		if _, err := c.s.query(ctx, "SET TRANSACTION ISOLATION LEVEL "+n, nil); err != nil {
			return nil, c.s.err(err)
		}
	}
	if _, err := c.s.query(ctx, start, nil); err != nil {
		return nil, c.s.err(err)
	}
	return &sqlTx{c: c}, nil
}

func (c *sqlConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	v, err := values(args)
	if err != nil {
		return nil, err
	}
	r, err := c.s.query(ctx, query, v)
	if err != nil {
		return nil, c.s.err(err)
	}
	return sqlResult(r), nil
}

func (c *sqlConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	v, err := values(args)
	if err != nil {
		return nil, err
	}
	r, err := c.s.query(ctx, query, v)
	if err != nil {
		return nil, c.s.err(err)
	}
	return &sqlRows{r: r}, nil
}

func (c *sqlConn) Ping(ctx context.Context) error { return c.s.err(c.s.ping(ctx)) }

// ResetSession runs before a pooled connection is reused: one left inside
// a transaction (an abandoned Tx) is not reused.
func (c *sqlConn) ResetSession(context.Context) error { return c.s.reset() }

func (c *sqlConn) IsValid() bool { return c.s.valid() }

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
	_, err := t.c.s.query(context.Background(), "COMMIT", nil)
	return t.c.s.err(err)
}

func (t *sqlTx) Rollback() error {
	_, err := t.c.s.query(context.Background(), "ROLLBACK", nil)
	return t.c.s.err(err)
}

type sqlStmt struct {
	c  *sqlConn
	st sqlPrepared
}

func (s *sqlStmt) Close() error {
	return s.c.s.err(s.st.close(context.Background()))
}

func (s *sqlStmt) NumInput() int { return s.st.numInput() }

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
	r, err := s.st.execute(ctx, v)
	if err != nil {
		return nil, s.c.s.err(err)
	}
	return sqlResult(r), nil
}

func (s *sqlStmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	v, err := values(args)
	if err != nil {
		return nil, err
	}
	r, err := s.st.execute(ctx, v)
	if err != nil {
		return nil, s.c.s.err(err)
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
