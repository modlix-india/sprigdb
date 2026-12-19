package sprig

// The smart driver (SE2495): seed addresses, the tenant's layout, a few
// sockets per node, sessions as channels on them, and failover inside the
// driver. The same rules as the Rust core's sprig_driver::Cluster
// (SE2496-SE2499).
//
//	NewCluster(ctx, cfg, opts)   log in through any seed that answers; read the
//	                             layout (which node leads the tenant's unit,
//	                             where its copies are)
//	cluster.Session(ctx, db)     a channel on a socket to the leader
//	cluster.Reader(ctx, db, rf)  a channel on a socket to a copy
//	session.Query(..)            runs there; when its socket or channel ends,
//	                             the next call reopens it on the leader the
//	                             layout names then
//
//   - No hop between nodes. Every login asks the server to say where the
//     tenant is served (sprig_redirect) instead of handing the connection
//     over and relaying it; the driver connects there itself. When the named
//     node can't be reached from here, the driver logs in through a seed
//     without the redirect and the server relays.
//   - Sockets. One socket's frames are read by one task on the server
//     (about 130,000-140,000 requests a second, SE2485), so sessions are
//     spread as they open: another socket opens when every socket to the
//     node holds SessionsPerSocket sessions, when its channels are full, or
//     when its request rate passes SocketRequestsPerS, up to
//     MaxSocketsPerNode; past the cap a session joins the socket with the
//     fewest.
//   - Failover. A socket that closes fails the requests waiting on it; each
//     session reopens at its next call on the node the refreshed layout
//     names, with its database, limits and read-your-writes token. A
//     request the server answered retryable outside a transaction is run
//     again there. A request whose socket broke while it waited may or may
//     not have run: its error goes to the caller. A session lost inside a
//     transaction refuses every statement until BEGIN, START TRANSACTION,
//     ROLLBACK or SET autocommit.
//   - Session state. SET variables and temporary tables are not carried
//     over (as a MySQL reconnect); prepared statements are prepared again on
//     first use.

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// ReadFrom says where a reader session reads (sprig_read_from, as on
// 3306): "follower" (a copy as fresh as the leader) or "nearest" (a copy
// at most MaxLag behind; the server's default when 0).
type ReadFrom struct {
	Kind   string
	MaxLag time.Duration
}

func (r ReadFrom) attributes() map[string]string {
	a := map[string]string{"sprig_read_from": r.Kind}
	if r.Kind == "nearest" && r.MaxLag > 0 {
		a["sprig_max_lag_ms"] = strconv.FormatInt(r.MaxLag.Milliseconds(), 10)
	}
	return a
}

func (r *ReadFrom) key() string {
	if r == nil {
		return ""
	}
	return r.Kind + ":" + r.MaxLag.String()
}

// ClusterOptions says how a Cluster uses its sockets.
type ClusterOptions struct {
	// MaxSocketsPerNode caps the sockets to one node, per kind (sessions
	// on the leader, reader sessions).
	MaxSocketsPerNode int
	// SessionsPerSocket is how many sessions a socket takes before the
	// next session opens another socket to the node (under the cap).
	SessionsPerSocket int
	// SocketRequestsPerS: a socket past this rate is busy, so the next
	// session opens another socket (under the cap).
	SocketRequestsPerS uint64
	// FailoverTimeout bounds finding the tenant's leader again.
	FailoverTimeout time.Duration
	// Retries is how often a request answered retryable (outside a
	// transaction) is run again: 0 takes the default (3), a negative
	// number none.
	Retries int
}

// DefaultClusterOptions are SE2499's defaults.
func DefaultClusterOptions() ClusterOptions {
	return ClusterOptions{MaxSocketsPerNode: 4, SessionsPerSocket: 16, SocketRequestsPerS: 100_000,
		FailoverTimeout: 10 * time.Second, Retries: 3}
}

// ClusterLayout is the tenant's layout as the driver last read it.
type ClusterLayout struct {
	// Leader is the address sessions open on.
	Leader string
	// LeaderName is the server's name for that node (its registry
	// address), which Voters and Learners use.
	LeaderName string
	Voters     []string
	Learners   []string
	// Placed: the server placed the unit on named nodes; false: any node
	// serves it and the driver stays where it logged in.
	Placed bool
	// Relayed: the leader is reached through a seed that relays (the
	// layout's addresses can't be reached from here).
	Relayed bool
}

// SocketStatus is one socket the cluster holds.
type SocketStatus struct {
	Addr     string
	ReadFrom string
	Sessions int
}

type sock struct {
	c        *Conn
	mu       sync.Mutex
	at       time.Time
	n        uint32
	rate     uint64
	reserved int // sessions picked for this socket, not yet open
}

func newSock(c *Conn) *sock { return &sock{c: c, at: time.Now(), n: c.requestsSent()} }

// requestRate is the socket's requests per second, sampled at most every
// 250 ms.
func (s *sock) requestRate() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	if el := time.Since(s.at); el >= 250*time.Millisecond {
		n := s.c.requestsSent()
		s.rate = uint64(n-s.n) * 1000 / uint64(max(el.Milliseconds(), 1))
		s.at, s.n = time.Now(), n
	}
	return s.rate
}

type sockKey struct{ addr, read string }

// Cluster is the tenant's data on a few sockets per node; sessions are
// channels on them. Safe for concurrent use.
type Cluster struct {
	cfg   Config
	opts  ClusterOptions
	seeds []string

	mu       sync.Mutex
	layout   ClusterLayout
	socks    map[sockKey][]*sock
	suspects map[string]time.Time
	// silent: nodes whose socket answered nothing within the liveness
	// timeout, or whose dial timed out; skipped while another node is left.
	silent map[string]time.Time
	// cut: nodes one of whose sockets the liveness check closed, from when
	// it closed: no session goes there, and their other sockets close. A
	// dial that timed out (a node busy at login) makes a node silent, not
	// cut: its open sockets still serve (review19 L7).
	cut map[string]time.Time
	// connecting: one lock per (node, kind), held while a socket is made.
	connecting map[sockKey]*sync.Mutex
	closed     bool

	epoch      atomic.Uint64
	refreshing sync.Mutex
	nextReader atomic.Uint64
}

// A suspect node is tried last for this long.
const suspectFor = 5 * time.Second

// A silent node is skipped for this long while another node is left: past
// the election that follows a freeze (1-2 s), short enough that a node that
// resumes and leads again is used again.
const silentFor = 5 * time.Second

// ErrClusterClosed is the error of a call on a cluster closed by Close: it
// isn't a failover, so nothing is retried and no socket is made.
var ErrClusterClosed = errors.New("sprig: the cluster is closed")

// silentError: the node answered nothing lately (review18 #3), so the
// driver doesn't dial it again while another node is left.
type silentError struct{ addr string }

func (e *silentError) Error() string {
	return "sprig: " + e.addr + " answered nothing lately (silent); not dialled again yet"
}

// Redirects followed per connect.
const maxRedirects = 3

// Seeds are the addresses cfg.Addr names, separated by commas, each with
// the default port when it names none.
func Seeds(addr string) []string {
	var out []string
	for _, a := range strings.Split(addr, ",") {
		a = strings.TrimSpace(a)
		if a == "" {
			continue
		}
		if _, p, err := net.SplitHostPort(a); err != nil || p == "" {
			a = net.JoinHostPort(strings.Trim(a, "[]"), strconv.Itoa(DefaultPort))
		}
		out = append(out, a)
	}
	return out
}

// namedLeader is the leader the server named in err (39502: the tenant is
// served there; 39110: the unit moved there), if any.
func namedLeader(err error) string {
	var e *Error
	if !errors.As(err, &e) {
		return ""
	}
	if (e.Code == 39110 || e.Code == 39502) && e.Leader != "" {
		return e.Leader
	}
	return ""
}

// sessionLost says whether err means the session can't be used any more.
func sessionLost(err error) bool {
	var cfg *configError
	if errors.Is(err, ErrClusterClosed) || errors.As(err, &cfg) {
		return false
	}
	var e *Error
	if errors.As(err, &e) {
		var c *ErrClosed
		return errors.As(err, &c) || e.Code == 39110 || e.Code == 39502
	}
	return !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) || isTimeout(err)
}

func isTimeout(err error) bool {
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}

// nodeUnusable says whether connecting to a node failed for a reason
// another node may not have: down, unreachable, not serving. A refused
// login (a server error that isn't retryable) is the same everywhere.
func nodeUnusable(err error) bool {
	if errors.Is(err, ErrClusterClosed) {
		return false
	}
	var e *Error
	if errors.As(err, &e) {
		var c *ErrClosed
		return errors.As(err, &c) || e.Retryable
	}
	var cfg *configError
	return !errors.As(err, &cfg)
}

type configError struct{ msg string }

func (e *configError) Error() string { return "sprig: " + e.msg }

// NewCluster logs in through the first of cfg's seed addresses (cfg.Addr,
// separated by commas) that answers, reads the tenant's layout and keeps a
// socket to the node leading the tenant's unit.
func NewCluster(ctx context.Context, cfg Config, opts ClusterOptions) (*Cluster, error) {
	seeds := Seeds(cfg.Addr)
	if len(seeds) == 0 {
		return nil, &configError{"no seed address"}
	}
	d := DefaultClusterOptions()
	if opts.MaxSocketsPerNode <= 0 {
		opts.MaxSocketsPerNode = d.MaxSocketsPerNode
	}
	if opts.SessionsPerSocket <= 0 {
		opts.SessionsPerSocket = d.SessionsPerSocket
	}
	if opts.SocketRequestsPerS == 0 {
		opts.SocketRequestsPerS = d.SocketRequestsPerS
	}
	if opts.FailoverTimeout <= 0 {
		opts.FailoverTimeout = d.FailoverTimeout
	}
	if opts.Retries == 0 {
		opts.Retries = d.Retries
	} else if opts.Retries < 0 {
		opts.Retries = 0
	}
	c := &Cluster{cfg: cfg, opts: opts, seeds: seeds, socks: map[sockKey][]*sock{}, suspects: map[string]time.Time{},
		silent: map[string]time.Time{}, cut: map[string]time.Time{}, connecting: map[sockKey]*sync.Mutex{}}
	if err := c.refresh(ctx, 0); err != nil {
		return nil, err
	}
	return c, nil
}

// Layout is the layout as the driver knows it now.
func (c *Cluster) Layout() ClusterLayout {
	c.mu.Lock()
	defer c.mu.Unlock()
	l := c.layout
	l.Voters = append([]string(nil), l.Voters...)
	l.Learners = append([]string(nil), l.Learners...)
	return l
}

// Sockets lists the open sockets.
func (c *Cluster) Sockets() []SocketStatus {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []SocketStatus
	for k, ss := range c.socks {
		for _, s := range ss {
			if !s.c.Closed() {
				out = append(out, SocketStatus{Addr: k.addr, ReadFrom: k.read, Sessions: s.c.OpenSessions()})
			}
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Addr < out[j].Addr })
	return out
}

// Session opens a session on the node leading the tenant's unit, in
// database when it isn't empty.
func (c *Cluster) Session(ctx context.Context, database string) (*ClusterSession, error) {
	s := newClusterSession(c, database, nil)
	if _, err := s.current(ctx); err != nil {
		return nil, err
	}
	return s, nil
}

// Reader opens a reader session: it reads on a copy (a node that doesn't
// lead the unit, when the layout names one), read-only.
func (c *Cluster) Reader(ctx context.Context, database string, from ReadFrom) (*ClusterSession, error) {
	s := newClusterSession(c, database, &from)
	if _, err := s.current(ctx); err != nil {
		return nil, err
	}
	return s, nil
}

// RefreshLayout reads the layout again (the driver does so by itself
// after failures).
func (c *Cluster) RefreshLayout(ctx context.Context) error { return c.refresh(ctx, c.epoch.Load()) }

// Close closes every socket; sessions on them end, and their next calls
// fail with ErrClusterClosed (no socket is made again).
func (c *Cluster) Close() error {
	c.mu.Lock()
	c.closed = true
	var all []*sock
	for _, ss := range c.socks {
		all = append(all, ss...)
	}
	c.socks = map[sockKey][]*sock{}
	c.mu.Unlock()
	for _, s := range all {
		s.c.Close()
	}
	return nil
}

// hint: the server named leader as the tenant's leader now. Whether the
// layout changed.
func (c *Cluster) hint(leader string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.layout.Leader != leader && !c.layout.Relayed {
		c.layout.Leader, c.layout.LeaderName = leader, leader
		c.epoch.Add(1)
		return true
	}
	return false
}

func (c *Cluster) markSilent(addr string) {
	c.mu.Lock()
	c.silent[addr] = time.Now()
	c.mu.Unlock()
}

func (c *Cluster) isSilent(addr string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.silentLocked(addr)
}

func (c *Cluster) silentLocked(addr string) bool {
	at, ok := c.silent[addr]
	return ok && time.Since(at) < silentFor
}

func (c *Cluster) cutLocked(addr string) bool {
	at, ok := c.cut[addr]
	return ok && time.Since(at) < silentFor
}

// pruneLocked drops addr's closed sockets (every kind). A socket the
// liveness check closed within the silent window makes the node silent and
// cut from when it closed, not from now (review19 M3). c.mu held.
func (c *Cluster) pruneLocked(addr string) {
	var at time.Time
	for k, list := range c.socks {
		if k.addr != addr {
			continue
		}
		keep := list[:0]
		for _, s := range list {
			if t := s.c.silentSince(); t.After(at) {
				at = t
			}
			if !s.c.Closed() {
				keep = append(keep, s)
			}
		}
		c.socks[k] = keep
	}
	if !at.IsZero() && time.Since(at) < silentFor {
		for _, m := range []map[string]time.Time{c.silent, c.cut} {
			if at.After(m[addr]) {
				m[addr] = at
			}
		}
	}
}

// answeredLocked: addr logged in, so it is neither silent nor cut, and its
// closed sockets go (a silence from before the login isn't found after
// it). c.mu held.
func (c *Cluster) answeredLocked(addr string) {
	delete(c.silent, addr)
	delete(c.cut, addr)
	for k, list := range c.socks {
		if k.addr != addr {
			continue
		}
		keep := list[:0]
		for _, s := range list {
			if !s.c.Closed() {
				keep = append(keep, s)
			}
		}
		c.socks[k] = keep
	}
}

func (c *Cluster) isClosed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

func (c *Cluster) suspect(addr string) {
	c.mu.Lock()
	c.suspects[addr] = time.Now()
	c.mu.Unlock()
}

func (c *Cluster) isSuspect(addr string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	at, ok := c.suspects[addr]
	return ok && time.Since(at) < suspectFor
}

// nodeCfg is the settings of a connection to addr.
func (c *Cluster) nodeCfg(addr string, read *ReadFrom, redirect bool) Config {
	cfg := c.cfg
	cfg.Addr = addr
	cfg.Attributes = map[string]string{}
	for k, v := range c.cfg.Attributes {
		cfg.Attributes[k] = v
	}
	if redirect {
		cfg.Attributes["sprig_redirect"] = "1"
	}
	if read != nil {
		for k, v := range read.attributes() {
			cfg.Attributes[k] = v
		}
	}
	return cfg
}

// dial connects to addr, following the server's redirects to the node
// that serves the tenant: the connection and the address it reached. With
// relay, no redirect is asked for: the server hands the login on.
func (c *Cluster) dial(ctx context.Context, addr string, read *ReadFrom, relay bool) (*Conn, string, error) {
	if relay {
		conn, err := Connect(ctx, c.nodeCfg(addr, read, false))
		return conn, addr, err
	}
	at := addr
	for i := 0; i < maxRedirects; i++ {
		if at != addr && c.isSilent(at) {
			// Named by another node, but it answered nothing lately: don't
			// wait a connect timeout on it again (review18 smartdrv 6).
			return nil, "", &silentError{at}
		}
		conn, err := Connect(ctx, c.nodeCfg(at, read, true))
		if err == nil {
			return conn, at, nil
		}
		if ctx.Err() == nil && (isTimeout(err) || errors.Is(err, context.DeadlineExceeded)) {
			c.markSilent(at)
		}
		if next := namedLeader(err); next != "" && next != at {
			at = next
			continue
		}
		if at != addr && nodeUnusable(err) {
			// A node named by another that can't be reached (stopped, or
			// a name stale during an election).
			c.suspect(at)
		}
		return nil, "", err
	}
	return nil, "", fmt.Errorf("sprig: more than %d redirects from %s", maxRedirects, addr)
}

// candidates are the nodes to try when the leader is lost: the last
// leader, the layout's copies, then the seeds; suspects last, and silent
// nodes not at all while another is left.
func (c *Cluster) candidates() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var all []string
	seen := map[string]bool{}
	l := c.layout
	for _, list := range [][]string{{l.Leader}, l.Voters, l.Learners, c.seeds} {
		for _, a := range list {
			if a != "" && !seen[a] {
				seen[a] = true
				all = append(all, a)
			}
		}
	}
	var good, bad, silent []string
	for _, a := range all {
		if c.silentLocked(a) {
			silent = append(silent, a)
		} else if at, ok := c.suspects[a]; ok && time.Since(at) < suspectFor {
			bad = append(bad, a)
		} else {
			good = append(good, a)
		}
	}
	if len(good)+len(bad) == 0 {
		return silent
	}
	return append(good, bad...)
}

// refresh finds the leader again and reads the layout, unless another
// caller did since seen (the epoch the caller saw).
func (c *Cluster) refresh(ctx context.Context, seen uint64) error {
	c.refreshing.Lock()
	defer c.refreshing.Unlock()
	if c.isClosed() {
		return ErrClusterClosed
	}
	if c.epoch.Load() != seen {
		return nil
	}
	deadline := time.Now().Add(c.opts.FailoverTimeout)
	pause := 20 * time.Millisecond
	first := seen == 0
	for {
		relay := c.Layout().Relayed
		last := c.refreshPass(ctx, relay)
		if last == nil {
			return nil
		}
		if !nodeUnusable(last) {
			return last
		}
		// At the first connect, a client that can't reach the nodes' own
		// addresses (only the seeds) is served through a seed.
		if first && !relay {
			first = false
			if c.relayPass(ctx) == nil {
				return nil
			}
		}
		if time.Now().After(deadline) || ctx.Err() != nil {
			return last
		}
		time.Sleep(pause)
		pause = min(pause*2, 200*time.Millisecond)
	}
}

// refreshPass tries every candidate once: the first that logs in
// (following redirects) and answers the layout wins.
func (c *Cluster) refreshPass(ctx context.Context, relay bool) error {
	var last error = errors.New("sprig: no node answered while finding the tenant's leader")
	for _, addr := range c.candidates() {
		conn, at, err := c.dial(ctx, addr, nil, relay)
		if err != nil {
			if !nodeUnusable(err) {
				return err
			}
			if !c.isSuspect(addr) {
				c.suspect(addr)
			}
			last = err
			continue
		}
		l, err := conn.Layout(ctx)
		if err != nil {
			conn.Close()
			last = err
			continue
		}
		return c.install(l, at, conn, relay)
	}
	return last
}

// relayPass logs in through a seed without redirects; relayed when the
// layout names a leader that isn't the seed.
func (c *Cluster) relayPass(ctx context.Context) error {
	var last error = errors.New("sprig: no seed answered")
	for _, addr := range c.seeds {
		conn, at, err := c.dial(ctx, addr, nil, true)
		if err != nil {
			last = err
			continue
		}
		l, err := conn.Layout(ctx)
		if err != nil {
			conn.Close()
			last = err
			continue
		}
		relayed := l != nil && len(l.Units) > 0 && l.Units[0].Leader != "" && l.Units[0].Leader != at && l.Node != at
		return c.install(l, at, conn, relayed)
	}
	return last
}

// install takes l (read over conn, which reached at and is served there
// unless relayed) as the layout. conn joins the node's sockets while under
// MaxSocketsPerNode; past it, it is closed (review18 #5). After Close,
// nothing is installed.
func (c *Cluster) install(l *Layout, at string, conn *Conn, relayed bool) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		conn.Close()
		return ErrClusterClosed
	}
	name := at
	if l != nil && l.Node != "" && !relayed {
		name = l.Node
	}
	nl := ClusterLayout{Leader: at, LeaderName: name, Relayed: relayed}
	if l != nil && len(l.Units) > 0 {
		u := l.Units[0]
		nl.Voters, nl.Learners, nl.Placed = u.Voters, u.Learners, true
	}
	delete(c.suspects, at)
	c.answeredLocked(at)
	k := sockKey{at, ""}
	if c.openLocked(k) < max(c.opts.MaxSocketsPerNode, 1) {
		c.socks[k] = append(c.socks[k], newSock(conn))
	} else {
		conn.Close()
	}
	c.layout = nl
	c.epoch.Add(1)
	return nil
}

// openLocked counts k's open sockets (c.mu held).
func (c *Cluster) openLocked(k sockKey) int {
	n := 0
	for _, s := range c.socks[k] {
		if !s.c.Closed() {
			n++
		}
	}
	return n
}

// pick is a socket to addr for sessions of kind read: the open one with
// the fewest sessions that isn't full or busy (any: or past the cap, with
// a free channel). Its reservation is taken; release it with done.
func (c *Cluster) pick(addr string, read *ReadFrom, any bool) *sock {
	c.mu.Lock()
	defer c.mu.Unlock()
	// A socket the liveness check closed: its node answered nothing.
	c.pruneLocked(addr)
	ss := c.socks[sockKey{addr, read.key()}]
	if c.cutLocked(addr) {
		// No new session goes to a silent node, and its other sockets
		// (every kind) close now, so every session on it fails over
		// together, not each after its own socket's liveness timeout.
		for key, list := range c.socks {
			if key.addr == addr {
				for _, s := range list {
					s.c.abandon()
				}
				delete(c.socks, key)
			}
		}
		return nil
	}
	var best *sock
	bestN := 0
	for _, s := range ss {
		n := s.c.OpenSessions() + s.reserved
		if n >= int(s.c.Welcome.MaxChannels) {
			continue
		}
		if !any && (n >= c.opts.SessionsPerSocket || s.requestRate() >= c.opts.SocketRequestsPerS) {
			continue
		}
		if best == nil || n < bestN {
			best, bestN = s, n
		}
	}
	if best != nil {
		best.reserved++
	}
	return best
}

func (c *Cluster) unreserve(s *sock) {
	c.mu.Lock()
	s.reserved--
	c.mu.Unlock()
}

// socket is a socket to addr for sessions of kind read (reserved: call
// unreserve once the session is open), and the address it reached.
func (c *Cluster) socket(ctx context.Context, addr string, read *ReadFrom) (*sock, string, error) {
	if s := c.pick(addr, read, false); s != nil {
		return s, addr, nil
	}
	// One socket is made at a time per node and kind; other nodes' sockets
	// don't wait behind this one's dial (review18 smartdrv 5).
	k := sockKey{addr, read.key()}
	c.mu.Lock()
	lk := c.connecting[k]
	if lk == nil {
		lk = &sync.Mutex{}
		c.connecting[k] = lk
	}
	c.mu.Unlock()
	lk.Lock()
	defer lk.Unlock()
	if s := c.pick(addr, read, false); s != nil {
		return s, addr, nil
	}
	c.mu.Lock()
	open := c.openLocked(k)
	closed, silent, cut := c.closed, c.silentLocked(addr), c.cutLocked(addr)
	c.mu.Unlock()
	if closed {
		return nil, "", ErrClusterClosed
	}
	if open >= max(c.opts.MaxSocketsPerNode, 1) {
		if s := c.pick(addr, read, true); s != nil {
			return s, addr, nil
		}
		return nil, "", &configError{fmt.Sprintf("every channel of the %d sockets to %s is open", open, addr)}
	}
	if silent {
		// A dial to it timed out lately (a node busy at login): its open
		// sockets still serve (review19 L7).
		if !cut {
			if s := c.pick(addr, read, true); s != nil {
				return s, addr, nil
			}
		}
		// It answered nothing lately (its last socket, or a dial, timed
		// out): the open goes to a refresh instead of a connect timeout.
		return nil, "", &silentError{addr}
	}
	conn, at, err := c.dial(ctx, addr, read, c.Layout().Relayed)
	if err != nil {
		return nil, "", err
	}
	if at != addr {
		if read == nil {
			c.hint(at) // the server named another leader
		} else {
			c.suspect(addr) // that node serves no reader now
		}
	}
	s := newSock(conn)
	s.reserved = 1
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		conn.Close()
		return nil, "", ErrClusterClosed
	}
	c.answeredLocked(at)
	ka := sockKey{at, read.key()}
	if c.openLocked(ka) >= max(c.opts.MaxSocketsPerNode, 1) {
		// Redirected to a node already at the cap, or a refresh's socket
		// (or a redirect from elsewhere) filled it during the dial
		// (review19 L8).
		c.mu.Unlock()
		conn.Close()
		if p := c.pick(at, read, true); p != nil {
			return p, at, nil
		}
		return nil, "", &configError{fmt.Sprintf("every channel of the sockets to %s is open", at)}
	}
	c.socks[ka] = append(c.socks[ka], s)
	c.mu.Unlock()
	return s, at, nil
}

// openOn opens a session on a socket to addr.
func (c *Cluster) openOn(ctx context.Context, addr string, read *ReadFrom, database string) (*Session, string, error) {
	s, at, err := c.socket(ctx, addr, read)
	if err != nil {
		return nil, "", err
	}
	// The reservation counts the session until its channel is taken.
	sess, err := s.c.session(ctx, database, func() { c.unreserve(s) })
	return sess, at, err
}

// openLeader opens a session on the leader, refreshing the layout when the
// leader can't be reached.
func (c *Cluster) openLeader(ctx context.Context, database string) (*Session, string, error) {
	deadline := time.Now().Add(c.opts.FailoverTimeout)
	b := backoff{}
	failed := ""
	for {
		leader, epoch := c.Layout().Leader, c.epoch.Load()
		if leader == failed {
			// The next try goes where the last one failed: wait first
			// (review18 #5: no login or open loop at full speed).
			if err := b.wait(ctx); err != nil {
				return nil, "", err
			}
		}
		s, at, err := c.openOn(ctx, leader, nil, database)
		if err == nil {
			return s, at, nil
		}
		if time.Now().After(deadline) || ctx.Err() != nil || !(nodeUnusable(err) || sessionLost(err)) {
			return nil, "", err
		}
		failed = leader
		if l := namedLeader(err); l != "" && c.hint(l) {
			continue
		}
		var e *Error
		if !errors.As(err, &e) {
			c.suspect(leader)
		}
		if err := c.refresh(ctx, epoch); err != nil {
			return nil, "", err
		}
	}
}

// openReader opens a reader session on a copy the layout names (round
// robin), or on the leader when there is none.
func (c *Cluster) openReader(ctx context.Context, database string, from *ReadFrom) (*Session, string, error) {
	deadline := time.Now().Add(c.opts.FailoverTimeout)
	b := backoff{}
	failed := ""
	for {
		l, epoch := c.Layout(), c.epoch.Load()
		var copies []string
		for _, a := range append(append([]string(nil), l.Learners...), l.Voters...) {
			if a != l.Leader && a != l.LeaderName && !c.isSuspect(a) && (len(copies) == 0 || copies[len(copies)-1] != a) {
				copies = append(copies, a)
			}
		}
		if len(copies) == 0 || l.Relayed {
			copies = []string{l.Leader}
		}
		addr := copies[c.nextReader.Add(1)%uint64(len(copies))]
		if addr == failed {
			if err := b.wait(ctx); err != nil {
				return nil, "", err
			}
		}
		s, at, err := c.openOn(ctx, addr, from, database)
		if err == nil {
			return s, at, nil
		}
		if time.Now().After(deadline) || ctx.Err() != nil || !(nodeUnusable(err) || sessionLost(err)) {
			return nil, "", err
		}
		failed = addr
		c.suspect(addr)
		if len(copies) == 1 {
			if err := c.refresh(ctx, epoch); err != nil {
				return nil, "", err
			}
		}
	}
}

// backoff is the pause before trying a node again that just failed: 20 ms,
// doubling to 200 ms (as refresh).
type backoff struct{ pause time.Duration }

func (b *backoff) wait(ctx context.Context) error {
	if b.pause == 0 {
		b.pause = 20 * time.Millisecond
	}
	t := time.NewTimer(b.pause)
	defer t.Stop()
	b.pause = min(b.pause*2, 200*time.Millisecond)
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// ClusterStatement is a prepared statement of a ClusterSession: prepared
// again on the new node after a failover.
type ClusterStatement struct {
	key     uint64
	Columns []Column
	Params  []Column
}

type clusterPrepared struct {
	sql string
	gen uint64
	on  *Statement
}

type current struct {
	s    *Session
	addr string
	gen  uint64
}

// ClusterSession is a session of a Cluster: one channel on a socket to the
// node that serves it, reopened there after a failure.
type ClusterSession struct {
	cluster  *Cluster
	database string
	read     *ReadFrom

	mu       sync.Mutex
	cur      *current
	opening  sync.Mutex
	gen      atomic.Uint64
	maxRows  uint64
	maxBytes uint64
	stmts    map[uint64]*clusterPrepared
	nextKey  uint64
	token    []byte
	// txnLost: the session was lost inside a transaction; the next
	// statement must begin or roll back one.
	txnLost atomic.Bool
}

func newClusterSession(c *Cluster, database string, read *ReadFrom) *ClusterSession {
	return &ClusterSession{cluster: c, database: database, read: read, stmts: map[uint64]*clusterPrepared{}}
}

// Node is the node the session runs on now ("" between a failure and the
// next call).
func (s *ClusterSession) Node() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cur == nil {
		return ""
	}
	return s.cur.addr
}

// InTransaction says whether the session was inside a transaction after
// its last answer.
func (s *ClusterSession) InTransaction() bool {
	s.mu.Lock()
	c := s.cur
	s.mu.Unlock()
	return c != nil && c.s.InTransaction()
}

// RywToken is the session's newest read-your-writes token, kept across a
// reopen.
func (s *ClusterSession) RywToken() []byte {
	s.mu.Lock()
	c, t := s.cur, s.token
	s.mu.Unlock()
	if c != nil {
		if ct := c.s.RywToken(); len(ct) > 0 {
			return ct
		}
	}
	return append([]byte(nil), t...)
}

// ReadAfter makes later reads see at least the writes token names, on
// whichever node serves the session.
func (s *ClusterSession) ReadAfter(token []byte) {
	if len(token) == 0 {
		return
	}
	s.mu.Lock()
	s.token = append([]byte(nil), token...)
	c := s.cur
	s.mu.Unlock()
	if c != nil {
		c.s.ReadAfter(token)
	}
}

// SetLimits sets the row and byte caps of later requests (0: the server's
// default).
func (s *ClusterSession) SetLimits(maxRows, maxBytes uint64) {
	s.mu.Lock()
	s.maxRows, s.maxBytes = maxRows, maxBytes
	c := s.cur
	s.mu.Unlock()
	if c != nil {
		c.s.MaxRows, c.s.MaxBytes = maxRows, maxBytes
	}
}

func (s *ClusterSession) live() *current {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cur != nil && !s.cur.s.Closed() {
		return s.cur
	}
	return nil
}

// current is the current session, opening one when there is none or it
// ended.
func (s *ClusterSession) current(ctx context.Context) (*current, error) {
	if c := s.live(); c != nil {
		return c, nil
	}
	s.opening.Lock()
	defer s.opening.Unlock()
	if c := s.live(); c != nil {
		return c, nil
	}
	var sess *Session
	var addr string
	var err error
	if s.read == nil {
		sess, addr, err = s.cluster.openLeader(ctx, s.database)
	} else {
		sess, addr, err = s.cluster.openReader(ctx, s.database, s.read)
	}
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	sess.MaxRows, sess.MaxBytes = s.maxRows, s.maxBytes
	if len(s.token) > 0 {
		sess.ReadAfter(s.token)
	}
	c := &current{s: sess, addr: addr, gen: s.gen.Add(1)}
	s.cur = c
	s.mu.Unlock()
	return c, nil
}

// dropCurrent forgets the current session of gen: the next call opens
// another.
func (s *ClusterSession) dropCurrent(gen uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cur == nil || s.cur.gen != gen {
		return
	}
	if t := s.cur.s.RywToken(); len(t) > 0 {
		s.token = t
	}
	old := s.cur.s
	s.cur = nil
	// Free the channel number on a socket that lives on.
	go old.Close(context.Background())
}

// checkLost drops a session whose socket or channel ended since its last
// call; one that was inside a transaction lost it.
func (s *ClusterSession) checkLost() {
	s.mu.Lock()
	c := s.cur
	s.mu.Unlock()
	if c != nil && c.s.Closed() {
		inTxn := c.s.InTransaction()
		s.dropCurrent(c.gen)
		if inTxn {
			s.txnLost.Store(true)
		}
	}
}

// restartsTransaction says whether sql begins or ends a transaction, or
// turns autocommit back on: what may follow a transaction lost with its
// session.
// ROLLBACK [WORK] TO [SAVEPOINT] x neither ends nor restarts a
// transaction, so it doesn't (review18 #4).
func restartsTransaction(sql string) bool {
	h := strings.ToLower(strings.TrimLeft(sql, " \t\r\n"))
	if rest, ok := strings.CutPrefix(h, "rollback"); ok {
		words := strings.FieldsFunc(rest, func(r rune) bool { return !(r >= 'a' && r <= 'z' || r == '_') })
		if len(words) > 0 && words[0] == "work" {
			words = words[1:]
		}
		return len(rest) == 0 || !isWordByte(rest[0]) && (len(words) == 0 || words[0] != "to")
	}
	if len(h) > 24 {
		h = h[:24]
	}
	for _, p := range []string{"begin", "start transaction", "set autocommit"} {
		if strings.HasPrefix(h, p) {
			return true
		}
	}
	return false
}

func isWordByte(b byte) bool {
	return b >= 'a' && b <= 'z' || b >= '0' && b <= '9' || b == '_'
}

// errTransactionLost is the error of a statement refused because the
// session's transaction was lost with its node (code 39502, retryable).
func errTransactionLost() *Error {
	return &Error{Code: 39502, Name: "ER_SPRIG_SESSION_MOVED", SQLState: "08S01", Retryable: true,
		Message: "the session's transaction was lost with its node: start it again (BEGIN) or ROLLBACK"}
}

// IsTransactionLost says whether err is the lost-transaction guard's
// refusal (the statement didn't run).
func IsTransactionLost(err error) bool {
	var t *txnLostError
	return errors.As(err, &t)
}

type txnLostError struct{ e *Error }

func (e *txnLostError) Error() string { return e.e.Error() }
func (e *txnLostError) Unwrap() error { return e.e }

type op struct {
	kind int // 1 query, 2 prepare, 3 execute, 4 close statement
	sql  string
	args []any
	key  uint64
}

func (s *ClusterSession) statement(ctx context.Context, c *current, key uint64) (*Statement, error) {
	s.mu.Lock()
	p := s.stmts[key]
	s.mu.Unlock()
	if p == nil {
		return nil, &configError{"a statement of another session"}
	}
	if p.on != nil && p.gen == c.gen {
		return p.on, nil
	}
	st, err := c.s.Prepare(ctx, p.sql)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	p.on, p.gen = st, c.gen
	s.mu.Unlock()
	return st, nil
}

func (s *ClusterSession) once(ctx context.Context, c *current, o *op) (Result, *Statement, error) {
	switch o.kind {
	case 1:
		r, err := c.s.Query(ctx, o.sql, o.args...)
		return r, nil, err
	case 2:
		st, err := c.s.Prepare(ctx, o.sql)
		return Result{}, st, err
	case 3:
		st, err := s.statement(ctx, c, o.key)
		if err != nil {
			return Result{}, nil, err
		}
		r, err := c.s.Execute(ctx, st, o.args...)
		return r, nil, err
	}
	return Result{}, nil, nil
}

// run runs o with SE2499's rules. A failure before the request left (no
// session could be opened, or its socket had already closed) comes back
// wrapped as not sent (NotSent).
func (s *ClusterSession) run(ctx context.Context, o *op) (Result, *Statement, *current, error) {
	s.checkLost()
	if s.txnLost.Load() {
		if o.kind == 1 && restartsTransaction(o.sql) {
			s.txnLost.Store(false)
		} else {
			return Result{}, nil, nil, &notSentError{&txnLostError{e: errTransactionLost()}}
		}
	}
	retries := 0
	for {
		c, err := s.current(ctx)
		if err != nil {
			return Result{}, nil, nil, &notSentError{err}
		}
		inTxn := c.s.InTransaction()
		r, st, err := s.once(ctx, c, o)
		if err == nil {
			if t := c.s.RywToken(); len(t) > 0 {
				s.mu.Lock()
				s.token = t
				s.mu.Unlock()
			}
			return r, st, c, nil
		}
		lost := sessionLostAfterSend(err) || c.s.Closed()
		if l := namedLeader(err); l != "" && s.read == nil {
			s.cluster.hint(l)
		}
		if lost {
			s.dropCurrent(c.gen)
			if inTxn {
				s.txnLost.Store(true)
				if NotSent(err) {
					return Result{}, nil, nil, &notSentError{&txnLostError{e: errTransactionLost()}}
				}
				return Result{}, nil, nil, err
			}
			// The socket had closed before the request left: it certainly
			// didn't run, so it runs on the reopened session (SE2500).
			if NotSent(err) && retries < s.cluster.opts.Retries {
				retries++
				continue
			}
		}
		// Run again only when the server answered that the request didn't
		// take effect and may run again.
		var e *Error
		retry := !inTxn && retries < s.cluster.opts.Retries && errors.As(err, &e) && e.Retryable && !isClosedErr(err)
		if !retry {
			return Result{}, nil, nil, err
		}
		retries++
		if e.RetryAfterMs > 0 {
			time.Sleep(time.Duration(e.RetryAfterMs) * time.Millisecond)
		}
	}
}

func isClosedErr(err error) bool {
	var c *ErrClosed
	return errors.As(err, &c)
}

// sessionLostAfterSend: an error a request got from its session that ends
// the session (its socket closed, or the server said the session moved).
func sessionLostAfterSend(err error) bool {
	if isClosedErr(err) {
		return true
	}
	var e *Error
	if errors.As(err, &e) {
		return e.Code == 39110 || e.Code == 39502
	}
	// A network error on the socket.
	var ne net.Error
	return errors.As(err, &ne)
}

// Query runs sql, with args bound to its ? markers when given: its (last)
// result.
func (s *ClusterSession) Query(ctx context.Context, sql string, args ...any) (Result, error) {
	r, _, _, err := s.run(ctx, &op{kind: 1, sql: sql, args: args})
	return r, err
}

// Prepare prepares sql.
func (s *ClusterSession) Prepare(ctx context.Context, sql string) (*ClusterStatement, error) {
	_, st, c, err := s.run(ctx, &op{kind: 2, sql: sql})
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	s.nextKey++
	key := s.nextKey
	s.stmts[key] = &clusterPrepared{sql: sql, gen: c.gen, on: st}
	s.mu.Unlock()
	return &ClusterStatement{key: key, Columns: st.Columns, Params: st.Params}, nil
}

// Execute runs a prepared statement with args.
func (s *ClusterSession) Execute(ctx context.Context, st *ClusterStatement, args ...any) (Result, error) {
	r, _, _, err := s.run(ctx, &op{kind: 3, key: st.key, args: args})
	return r, err
}

// CloseStatement drops a prepared statement.
func (s *ClusterSession) CloseStatement(ctx context.Context, st *ClusterStatement) error {
	s.mu.Lock()
	p := s.stmts[st.key]
	delete(s.stmts, st.key)
	s.mu.Unlock()
	if c := s.live(); p != nil && p.on != nil && c != nil && p.gen == c.gen {
		return c.s.CloseStatement(ctx, p.on)
	}
	return nil
}

// Ping is a round trip on the session's socket (opening the session again
// when it was lost).
func (s *ClusterSession) Ping(ctx context.Context) error {
	s.checkLost()
	c, err := s.current(ctx)
	if err != nil {
		return &notSentError{err}
	}
	return c.s.c.Ping(ctx)
}

// Close ends the session (an open transaction rolls back); its socket
// stays with the cluster.
func (s *ClusterSession) Close(ctx context.Context) error {
	s.mu.Lock()
	c := s.cur
	s.cur = nil
	s.mu.Unlock()
	if c != nil && !c.s.c.Closed() {
		return c.s.Close(ctx)
	}
	return nil
}

// ResetLostTransaction drops the lost-transaction guard: the caller has
// given up the transaction (a pool taking the connection back).
func (s *ClusterSession) ResetLostTransaction() { s.txnLost.Store(false) }
