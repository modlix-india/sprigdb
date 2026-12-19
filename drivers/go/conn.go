package sprig

// A connection on the native protocol: the preface, Hello/Welcome, the
// login, then requests on channels (sessions), answered by a reader
// goroutine that routes frames by channel and request.

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

// Version is this driver's version, sent in Hello.
const Version = "0.1.0"

// DefaultPort is the native listener's default port.
const DefaultPort = 54726

// The frame kinds this driver uses.
const (
	kHello         = 1
	kWelcome       = 2
	kAuthStart     = 3
	kAuthChallenge = 4
	kAuthResponse  = 5
	kAuthOk        = 6
	kRequest       = 7
	kResultHeader  = 8
	kRowBatch      = 9
	kDone          = 10
	kError         = 11
	kCancel        = 12
	kCredit        = 13
	kPing          = 14
	kPong          = 15
	kGoaway        = 16
	// kLayout is optional kind 128: the tenant's layout (SE2496).
	kLayout = 128
)

const (
	flagCompressed = 1
	flagLast       = 2
)

var preface = []byte("SPRIG\x00\x01\x00")

// Error is an error the server sent.
type Error struct {
	Code         uint32
	Name         string
	SQLState     string
	Message      string
	Retryable    bool
	RetryAfterMs uint32
	// Leader is, for 39110 and 39502, the native address of the node
	// leading the tenant's data, when the server knows it.
	Leader string
}

func (e *Error) Error() string {
	return fmt.Sprintf("sprig: %d (%s): %s", e.Code, e.SQLState, e.Message)
}

// ErrClosed is returned once the connection is closed; Reason says why
// when the server said.
type ErrClosed struct{ Reason *Error }

func (e *ErrClosed) Error() string {
	if e.Reason != nil {
		return "sprig: the connection is closed: " + e.Reason.Error()
	}
	return "sprig: the connection is closed"
}

// Unwrap is the server's reason, when it gave one.
func (e *ErrClosed) Unwrap() error {
	if e.Reason == nil {
		return nil
	}
	return e.Reason
}

// Config says how to reach and log in.
type Config struct {
	// Addr is host:port (port 54726 when missing).
	Addr string
	// User is tenant.user for a password login, or the tenant for a token.
	User     string
	Password string
	// Token is an API key or an identity provider's token (BEARER).
	Token string
	// TLS: nil for TLS with the system's roots; NoTLS for plain TCP.
	TLS         *tls.Config
	NoTLS       bool
	Application string
	Timeout     time.Duration
	// Attributes go in Hello beside application (the smart driver's
	// sprig_redirect, sprig_read_from, sprig_max_lag_ms).
	Attributes map[string]string
	// LivenessTimeout: while a request waits for its answer and nothing
	// has been read from the socket for half of it, the driver sends a
	// Ping; when nothing at all has been read for the whole of it, the
	// connection is closed as silent (a frozen node or a cut network that
	// sends no reset). 0: 2 s; negative: off.
	LivenessTimeout time.Duration
}

// DefaultLivenessTimeout is Config.LivenessTimeout's default.
const DefaultLivenessTimeout = 2 * time.Second

type frame struct {
	kind    uint8
	flags   uint8
	channel uint16
	request uint32
	body    []byte
}

func (f frame) last() bool { return f.flags&flagLast != 0 }

// Conn is one connection.
type Conn struct {
	nc       net.Conn
	wmu      sync.Mutex
	w        *bufio.Writer
	mu       sync.Mutex
	routes   map[[2]uint32]chan frame
	ended    map[uint16]*Error
	channels []bool
	closed   *ErrClosed
	nextID   atomic.Uint32
	// quietSince (unix ns): the last frame read, or the moment a request
	// was sent on a socket with nothing waiting, whichever is later.
	quietSince atomic.Int64
	// silent: closed because the server answered nothing within the
	// liveness timeout; silentAt (unix ns): when, so the cluster dates the
	// node's silence from it, not from when it looks (review19 M3).
	silent   atomic.Bool
	silentAt atomic.Int64
	done     chan struct{}
	Welcome  struct {
		ConnectionID       uint64
		ServerVersion      string
		MaxChannels        uint32
		InitialWindowBytes uint32
	}
	Tenant, User string
	// Addr is the address this connection reached.
	Addr string
}

func readFrame(r io.Reader) (frame, error) {
	var h [12]byte
	if _, err := io.ReadFull(r, h[:]); err != nil {
		return frame{}, err
	}
	f := frame{kind: h[4], flags: h[5], channel: binary.LittleEndian.Uint16(h[6:]), request: binary.LittleEndian.Uint32(h[8:])}
	n := binary.LittleEndian.Uint32(h[:4])
	if n > 256<<20 {
		return frame{}, errors.New("sprig: a frame over 256 MiB")
	}
	f.body = make([]byte, n)
	if _, err := io.ReadFull(r, f.body); err != nil {
		return frame{}, err
	}
	if f.flags&flagCompressed != 0 {
		return frame{}, errors.New("sprig: a compressed frame, though none was offered")
	}
	return f, nil
}

func (c *Conn) write(f frame) error {
	var h [12]byte
	binary.LittleEndian.PutUint32(h[:], uint32(len(f.body)))
	h[4], h[5] = f.kind, f.flags
	binary.LittleEndian.PutUint16(h[6:], f.channel)
	binary.LittleEndian.PutUint32(h[8:], f.request)
	c.wmu.Lock()
	defer c.wmu.Unlock()
	if _, err := c.w.Write(h[:]); err != nil {
		return err
	}
	if _, err := c.w.Write(f.body); err != nil {
		return err
	}
	return c.w.Flush()
}

// Connect connects, says Hello and logs in.
func Connect(ctx context.Context, cfg Config) (*Conn, error) {
	addr := cfg.Addr
	if _, _, err := net.SplitHostPort(addr); err != nil {
		addr = net.JoinHostPort(addr, fmt.Sprint(DefaultPort))
	}
	timeout := cfg.Timeout
	if timeout == 0 {
		timeout = 10 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	var d net.Dialer
	nc, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	if !cfg.NoTLS {
		tc := cfg.TLS
		if tc == nil {
			tc = &tls.Config{}
		} else {
			tc = tc.Clone()
		}
		if tc.ServerName == "" {
			tc.ServerName, _, _ = net.SplitHostPort(addr)
		}
		tc.NextProtos = []string{"sprig/1"}
		t := tls.Client(nc, tc)
		if err := t.HandshakeContext(ctx); err != nil {
			nc.Close()
			return nil, err
		}
		nc = t
	}
	if dl, ok := ctx.Deadline(); ok {
		_ = nc.SetDeadline(dl)
	}
	c := &Conn{nc: nc, w: bufio.NewWriter(nc), routes: map[[2]uint32]chan frame{}, ended: map[uint16]*Error{}, Addr: addr,
		done: make(chan struct{})}
	if err := c.handshake(cfg); err != nil {
		nc.Close()
		return nil, err
	}
	_ = nc.SetDeadline(time.Time{})
	c.channels = make([]bool, c.Welcome.MaxChannels+1)
	c.channels[0] = true
	c.nextID.Store(10)
	c.quietSince.Store(time.Now().UnixNano())
	go c.readLoop()
	live := cfg.LivenessTimeout
	if live == 0 {
		live = DefaultLivenessTimeout
	}
	if live > 0 {
		go c.watch(live)
	}
	return c, nil
}

// testWatchTick, when set (tests only), runs at each liveness check before
// it looks: a test makes a check late with it, as a client stall would.
var testWatchTick atomic.Pointer[func()]

// watch is the liveness check (review18 #3): while a request waits and
// nothing has been read for half of t, one Ping goes out on channel 0 (the
// server answers it on its reader, even while a statement runs); when
// nothing at all has been read for t, the connection closes as silent, so
// its waiting requests fail as on a closed socket and the cluster's
// failover starts. A check that wakes more than t/4 late (the client
// stalled: a GC pause, CPU throttling, a suspended VM) doesn't close: the
// reader may not have read what arrived meanwhile, so it pings and the
// next check decides (review19 L6). That grace is given once per silence
// (SE2655): a client late on every check (a starved goroutine scheduler,
// a throttled container) still closes a frozen server's socket, within t
// and two checks.
func (c *Conn) watch(t time.Duration) {
	period := max(t/8, 10*time.Millisecond)
	tick := time.NewTicker(period)
	defer tick.Stop()
	var pinged int64
	// The silence (its quietSince stamp) a late check already passed over
	// a close in (SE2655).
	var graced int64 = -1
	last := time.Now()
	for {
		select {
		case <-c.done:
			return
		case <-tick.C:
		}
		if h := testWatchTick.Load(); h != nil {
			(*h)()
		}
		late := time.Since(last) > period+t/4
		if late {
			// The tick that queued while this one was late doesn't count:
			// the next check is a whole period away.
			select {
			case <-tick.C:
			default:
			}
			tick.Reset(period)
		}
		last = time.Now()
		c.mu.Lock()
		waiting := len(c.routes) > 0
		c.mu.Unlock()
		if !waiting {
			continue
		}
		since := c.quietSince.Load()
		quiet := time.Since(time.Unix(0, since))
		if quiet >= t && late && graced != since {
			graced = since
		} else if quiet >= t {
			c.silentAt.Store(time.Now().UnixNano())
			c.silent.Store(true)
			c.shut(&Error{Code: 2013, Name: "NO_ANSWER", SQLState: "08S01",
				Message: fmt.Sprintf("the server sent nothing for %v while a request waited, not even an answer to a ping; the connection is closed", t)})
			return
		}
		if quiet >= t/2 && (pinged != since || late) {
			pinged = since
			// Not on this goroutine: a write to a frozen peer can block.
			go func() { _ = c.write(frame{kind: kPing, body: encodePing(1)}) }()
		}
	}
}

// silentClosed says whether the connection was closed by the liveness
// check (its node answered nothing).
func (c *Conn) silentClosed() bool { return c.silent.Load() }

// silentSince is when the connection was closed as silent (zero: it
// wasn't).
func (c *Conn) silentSince() time.Time {
	if ns := c.silentAt.Load(); ns != 0 {
		return time.Unix(0, ns)
	}
	return time.Time{}
}

// abandon closes the connection as silent because another socket to the
// same node answered nothing: its waiting requests fail now, not after
// their own liveness timeout.
func (c *Conn) abandon() {
	if c.Closed() {
		return
	}
	c.silentAt.Store(time.Now().UnixNano())
	c.silent.Store(true)
	c.shut(&Error{Code: 2013, Name: "NO_ANSWER", SQLState: "08S01",
		Message: "another socket to this node answered nothing within the liveness timeout; the connection is closed"})
}

func (c *Conn) handshake(cfg Config) error {
	c.wmu.Lock()
	_, err := c.w.Write(preface)
	c.wmu.Unlock()
	if err != nil {
		return err
	}
	h := hello{minVersion: 1, maxVersion: 1, driverName: "sprig-driver-go", driverVersion: Version}
	if cfg.Application != "" || len(cfg.Attributes) > 0 {
		h.attributes = map[string]string{}
		for k, v := range cfg.Attributes {
			h.attributes[k] = v
		}
		if cfg.Application != "" {
			h.attributes["application"] = cfg.Application
		}
	}
	if err := c.write(frame{kind: kHello, request: 1, body: h.encode()}); err != nil {
		return err
	}
	r := bufio.NewReader(c.nc)
	expect := func(kind uint8) (frame, error) {
		f, err := readFrame(r)
		if err != nil {
			return f, err
		}
		if f.kind == kError {
			return f, decodeError(f.body)
		}
		if f.kind != kind {
			return f, fmt.Errorf("sprig: expected frame kind %d, got %d", kind, f.kind)
		}
		return f, nil
	}
	f, err := expect(kWelcome)
	if err != nil {
		return err
	}
	w, err := decodeWelcome(f.body)
	if err != nil {
		return err
	}
	if w.version != 1 {
		return fmt.Errorf("sprig: the server chose protocol version %d", w.version)
	}
	c.Welcome.ConnectionID, c.Welcome.ServerVersion = w.connectionID, w.serverVersion
	c.Welcome.MaxChannels, c.Welcome.InitialWindowBytes = w.maxChannels, w.initialWindowBytes
	var ok authOk
	if cfg.Token != "" {
		if err := c.write(frame{kind: kAuthStart, request: 2, body: encodeAuthStart("BEARER", cfg.User, []byte(cfg.Token))}); err != nil {
			return err
		}
	} else {
		s := newScram(cfg.User, cfg.Password)
		if err := c.write(frame{kind: kAuthStart, request: 2, body: encodeAuthStart("SCRAM-SHA-256", cfg.User, s.first())}); err != nil {
			return err
		}
		f, err := expect(kAuthChallenge)
		if err != nil {
			return err
		}
		first, err := payloadOf(f.body)
		if err != nil {
			return err
		}
		fin, err := s.final(first)
		if err != nil {
			return err
		}
		if err := c.write(frame{kind: kAuthResponse, request: 2, body: encodePayload(fin)}); err != nil {
			return err
		}
		f, err = expect(kAuthOk)
		if err != nil {
			return err
		}
		if ok, err = decodeAuthOk(f.body); err != nil {
			return err
		}
		if !s.verify(ok.payload) {
			return errors.New("sprig: the server didn't prove it knows the account's password")
		}
		c.Tenant, c.User = ok.tenant, ok.user
		c.nc = &bufferedConn{Conn: c.nc, r: r}
		return nil
	}
	f, err = expect(kAuthOk)
	if err != nil {
		return err
	}
	if ok, err = decodeAuthOk(f.body); err != nil {
		return err
	}
	c.Tenant, c.User = ok.tenant, ok.user
	c.nc = &bufferedConn{Conn: c.nc, r: r}
	return nil
}

// bufferedConn keeps bytes the handshake's reader read ahead.
type bufferedConn struct {
	net.Conn
	r *bufio.Reader
}

func (b *bufferedConn) Read(p []byte) (int, error) { return b.r.Read(p) }

// liveReader notes every read that brought bytes: the liveness check's
// clock (a large frame arriving slowly is not silence).
type liveReader struct{ c *Conn }

func (l liveReader) Read(p []byte) (int, error) {
	n, err := l.c.nc.Read(p)
	if n > 0 {
		l.c.quietSince.Store(time.Now().UnixNano())
	}
	return n, err
}

func (c *Conn) readLoop() {
	r := bufio.NewReaderSize(liveReader{c}, 64<<10)
	for {
		f, err := readFrame(r)
		if err != nil {
			c.shut(nil)
			return
		}
		switch {
		case f.kind == kGoaway:
			c.shut(decodeGoaway(f.body))
			return
		case f.kind == kPing:
			_ = c.write(frame{kind: kPong, channel: f.channel, request: f.request, body: f.body})
		case f.kind == kError && f.request == 0 && f.channel != 0:
			// The channel's session ended.
			c.mu.Lock()
			c.ended[f.channel] = decodeError(f.body)
			for k, ch := range c.routes {
				if k[0] == uint32(f.channel) {
					close(ch)
					delete(c.routes, k)
				}
			}
			c.mu.Unlock()
		default:
			k := [2]uint32{uint32(f.channel), f.request}
			c.mu.Lock()
			ch := c.routes[k]
			if f.last() {
				delete(c.routes, k)
			}
			c.mu.Unlock()
			if ch != nil {
				ch <- f
				if f.last() {
					close(ch)
				}
			}
		}
	}
}

func (c *Conn) shut(reason *Error) {
	c.mu.Lock()
	if c.closed == nil {
		c.closed = &ErrClosed{Reason: reason}
		if c.done != nil {
			close(c.done)
		}
	}
	for k, ch := range c.routes {
		close(ch)
		delete(c.routes, k)
	}
	c.mu.Unlock()
	c.nc.Close()
}

// gone is the error for a request whose answer stopped on channel ch.
func (c *Conn) gone(ch uint16) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if e := c.ended[ch]; e != nil {
		return e
	}
	if c.closed != nil {
		return c.closed
	}
	return &ErrClosed{}
}

// notSentError is a request's error when the request certainly didn't
// leave: its connection or channel had ended before it was written.
type notSentError struct{ err error }

func (e *notSentError) Error() string { return e.err.Error() }
func (e *notSentError) Unwrap() error { return e.err }

// NotSent says whether err failed a request before it was sent, so the
// request certainly didn't run.
func NotSent(err error) bool {
	var n *notSentError
	return errors.As(err, &n)
}

// send sends a request on ch; its answer's frames arrive on the channel
// returned, which closes after the last.
func (c *Conn) send(ch uint16, kind uint8, body []byte) (uint32, chan frame, error) {
	id := c.nextID.Add(1)
	out := make(chan frame, 64)
	c.mu.Lock()
	if c.closed != nil {
		c.mu.Unlock()
		return 0, nil, &notSentError{c.closed}
	}
	if e := c.ended[ch]; e != nil {
		c.mu.Unlock()
		return 0, nil, &notSentError{e}
	}
	if len(c.routes) == 0 {
		// The silence the liveness check measures starts now.
		c.quietSince.Store(time.Now().UnixNano())
	}
	c.routes[[2]uint32{uint32(ch), id}] = out
	c.mu.Unlock()
	if err := c.write(frame{kind: kind, channel: ch, request: id, body: body}); err != nil {
		c.shut(nil)
		return 0, nil, err
	}
	return id, out, nil
}

// Ping is a round trip to the server.
func (c *Conn) Ping(ctx context.Context) error {
	_, ch, err := c.send(0, kPing, encodePing(1))
	if err != nil {
		return err
	}
	select {
	case _, ok := <-ch:
		if !ok {
			return c.gone(0)
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Layout asks where the tenant's data is served (SE2496). nil, with no
// error, from a server that doesn't answer layout requests.
func (c *Conn) Layout(ctx context.Context) (*Layout, error) {
	_, ch, err := c.send(0, kRequest, request{layout: true}.encode())
	if err != nil {
		return nil, err
	}
	select {
	case f, ok := <-ch:
		if !ok {
			return nil, c.gone(0)
		}
		for range ch {
		}
		switch f.kind {
		case kLayout:
			return decodeLayout(f.body)
		case kError:
			// An older server: a request it can't read.
			return nil, nil
		}
		return nil, fmt.Errorf("sprig: a layout request answered frame kind %d", f.kind)
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// OpenSessions is the number of channels open on the connection.
func (c *Conn) OpenSessions() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, used := range c.channels[1:] {
		if used {
			n++
		}
	}
	return n
}

// requestsSent counts the requests sent so far (it wraps): how busy the
// connection's one reader on the server is.
func (c *Conn) requestsSent() uint32 { return c.nextID.Load() }

// Closed says whether the connection is closed.
func (c *Conn) Closed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed != nil
}

// Close says Goaway and closes the connection.
func (c *Conn) Close() error {
	if !c.Closed() {
		_ = c.write(frame{kind: kGoaway, flags: flagLast})
	}
	c.shut(nil)
	return nil
}

// Result is one statement's result.
type Result struct {
	Columns       []Column
	Rows          [][]any
	AffectedRows  uint64
	LastInsertID  uint64
	Warnings      uint32
	InTransaction bool
	Truncated     bool
	Cancelled     bool
	CommitTs      uint64
	RywToken      []byte
}

// Statement is a prepared statement.
type Statement struct {
	ID      uint32
	Columns []Column
	Params  []Column
}

// Session is one channel: its own database, variables, transaction and
// prepared statements.
type Session struct {
	c        *Conn
	ch       uint16
	MaxRows  uint64
	MaxBytes uint64
	mu       sync.Mutex
	token    []byte
	next     []byte
	inTxn    bool
}

// Session opens a session, in database when it isn't empty.
func (c *Conn) Session(ctx context.Context, database string) (*Session, error) {
	return c.session(ctx, database, nil)
}

// session opens a session; taken (when not nil) runs once the channel
// number is taken, or the open failed before.
func (c *Conn) session(ctx context.Context, database string, taken func()) (*Session, error) {
	if taken != nil {
		var once sync.Once
		t := taken
		taken = func() { once.Do(t) }
		defer taken()
	} else {
		taken = func() {}
	}
	c.mu.Lock()
	n := -1
	for i, used := range c.channels {
		if !used {
			n = i
			c.channels[i] = true
			break
		}
	}
	c.mu.Unlock()
	taken()
	if n < 0 {
		return nil, &configError{"every channel of the connection is open"}
	}
	free := func() {
		c.mu.Lock()
		c.channels[n] = false
		delete(c.ended, uint16(n))
		c.mu.Unlock()
	}
	body := request{openChannel: &openChannel{channel: uint32(n), database: database}}.encode()
	_, ans, err := c.send(0, kRequest, body)
	if err != nil {
		free()
		return nil, err
	}
	select {
	case f, ok := <-ans:
		if !ok {
			free()
			return nil, c.gone(0)
		}
		if f.kind == kError {
			free()
			return nil, decodeError(f.body)
		}
	case <-ctx.Done():
		// The server opens the channel anyway (review18 #1): close it right
		// behind the open (the server reads a socket's frames in order) and
		// free the number only then, so a later open of n finds it free.
		go func() {
			ch := uint32(n)
			_ = c.write(frame{kind: kRequest, request: c.nextID.Add(1), body: request{closeChannel: &ch}.encode()})
			free()
		}()
		return nil, ctx.Err()
	}
	return &Session{c: c, ch: uint16(n)}, nil
}

// RywToken is the session's newest read-your-writes token.
func (s *Session) RywToken() []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]byte(nil), s.token...)
}

// ReadAfter makes the session's next reads see at least the writes token
// names (from any session or connection).
func (s *Session) ReadAfter(token []byte) {
	s.mu.Lock()
	s.next = append([]byte(nil), token...)
	s.mu.Unlock()
}

// Closed says whether the session can't be used any more: its channel or
// its connection ended.
func (s *Session) Closed() bool {
	s.c.mu.Lock()
	defer s.c.mu.Unlock()
	return s.c.closed != nil || s.c.ended[s.ch] != nil
}

// InTransaction says whether the session was inside a transaction after
// its last answer.
func (s *Session) InTransaction() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.inTxn
}

func (s *Session) run(ctx context.Context, q *sqlRequest) ([]Result, []Column, uint32, error) {
	r := request{sql: q, maxRows: s.MaxRows, maxBytes: s.MaxBytes}
	s.mu.Lock()
	r.rywToken, s.next = s.next, nil
	s.mu.Unlock()
	if dl, ok := ctx.Deadline(); ok {
		if ms := time.Until(dl).Milliseconds(); ms > 0 {
			r.deadlineMs = uint32(min(ms, 1<<31))
		}
	}
	id, ans, err := s.c.send(s.ch, kRequest, r.encode())
	if err != nil {
		return nil, nil, 0, err
	}
	var sets []Result
	var cur Result
	var types []WireType
	var params []Column
	// Credit goes out once half the window is read, as the Rust and Java
	// drivers do (SE2546): a small result costs no extra frame and a large
	// one never waits for the window.
	window := int(s.c.Welcome.InitialWindowBytes)
	if window <= 0 {
		window = 1 << 20
	}
	creditAt, unread := max(window/2, 1), 0
	for {
		var f frame
		var ok bool
		select {
		case f, ok = <-ans:
		case <-ctx.Done():
			_ = s.c.write(frame{kind: kCancel, channel: s.ch, request: id})
			f, ok = <-ans
		}
		if !ok {
			return nil, nil, 0, s.c.gone(s.ch)
		}
		switch f.kind {
		case kResultHeader:
			cols, ps, err := decodeResultHeader(f.body)
			if err != nil {
				return nil, nil, 0, err
			}
			cur.Columns, params = cols, ps
			types = types[:0]
			for _, c := range cols {
				types = append(types, c.Type)
			}
		case kRowBatch:
			rows, err := decodeBatch(types, f.body)
			if err != nil {
				return nil, nil, 0, err
			}
			cur.Rows = append(cur.Rows, rows...)
			if unread += len(f.body); unread >= creditAt {
				_ = s.c.write(frame{kind: kCredit, channel: s.ch, request: id, body: encodeCredit(uint32(unread))})
				unread = 0
			}
		case kDone:
			d, err := decodeDone(f.body)
			if err != nil {
				return nil, nil, 0, err
			}
			cur.AffectedRows, cur.LastInsertID, cur.Warnings = d.affectedRows, d.lastInsertID, d.warnings
			cur.InTransaction, cur.Truncated, cur.Cancelled = d.inTransaction, d.truncated, d.cancelled
			cur.CommitTs, cur.RywToken = d.commitTs, d.rywToken
			s.mu.Lock()
			if len(d.rywToken) > 0 {
				s.token = d.rywToken
			}
			s.inTxn = d.inTransaction
			s.mu.Unlock()
			sets = append(sets, cur)
			cur = Result{}
			if f.last() {
				for range ans {
				}
				return sets, params, d.statementID, nil
			}
		case kError:
			for range ans {
			}
			return nil, nil, 0, decodeError(f.body)
		default:
			return nil, nil, 0, fmt.Errorf("sprig: a request answered frame kind %d", f.kind)
		}
	}
}

func last(sets []Result) Result {
	if len(sets) == 0 {
		return Result{}
	}
	return sets[len(sets)-1]
}

// Query runs sql, with args bound to its ? markers when given: its (last) result.
func (s *Session) Query(ctx context.Context, sql string, args ...any) (Result, error) {
	q := &sqlRequest{op: 1, text: sql}
	if len(args) > 0 {
		q.paramTypes, q.params = encodeParams(args)
	}
	sets, _, _, err := s.run(ctx, q)
	return last(sets), err
}

// Prepare prepares sql.
func (s *Session) Prepare(ctx context.Context, sql string) (*Statement, error) {
	sets, params, id, err := s.run(ctx, &sqlRequest{op: 2, text: sql})
	if err != nil {
		return nil, err
	}
	return &Statement{ID: id, Columns: last(sets).Columns, Params: params}, nil
}

// Execute runs a prepared statement with args.
func (s *Session) Execute(ctx context.Context, st *Statement, args ...any) (Result, error) {
	if len(args) != len(st.Params) {
		return Result{}, fmt.Errorf("sprig: the statement takes %d parameters, not %d", len(st.Params), len(args))
	}
	q := &sqlRequest{op: 3, statement: st.ID}
	if len(args) > 0 {
		q.paramTypes, q.params = encodeParams(args)
		for _, p := range st.Params {
			q.scales = append(q.scales, uint64(p.Scale))
		}
	}
	sets, _, _, err := s.run(ctx, q)
	return last(sets), err
}

// CloseStatement drops a prepared statement.
func (s *Session) CloseStatement(ctx context.Context, st *Statement) error {
	_, _, _, err := s.run(ctx, &sqlRequest{op: 4, statement: st.ID})
	return err
}

// Close ends the session: an open transaction rolls back.
func (s *Session) Close(ctx context.Context) error {
	ch := uint32(s.ch)
	_, ans, err := s.c.send(0, kRequest, request{closeChannel: &ch}.encode())
	defer func() {
		s.c.mu.Lock()
		s.c.channels[s.ch] = false
		delete(s.c.ended, s.ch)
		s.c.mu.Unlock()
	}()
	if err != nil {
		return err
	}
	select {
	case _, ok := <-ans:
		if !ok {
			return s.c.gone(0)
		}
		for range ans {
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// LoadCAFile is a TLS config trusting the PEM CAs in path, as well as none
// of the system's.
func LoadCAFile(path string) (*tls.Config, error) {
	pem, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		return nil, errors.New("sprig: no certificates in " + path)
	}
	return &tls.Config{RootCAs: pool}, nil
}

func defaultTLS() *tls.Config { return &tls.Config{} }
