package sprig

// The smart driver (SE2495-SE2499) against scripted native servers: seeds
// and redirects, the layout, the socket rule, failover, the retry rules,
// the lost-transaction guard and database/sql's ErrBadConn rule.

import (
	"bufio"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"
)

// mockNode is one scripted node: a BEARER login, layout answers, and SQL
// answered with Done (or an error) by text.
type mockNode struct {
	t    *testing.T
	ln   net.Listener
	addr string

	mu         sync.Mutex
	redirectTo string            // logins asking for redirects get 39502 naming this
	layout     *Layout           // the layout answer; nil: an error (an older server)
	errs       map[string]*Error // query text -> its error
	hangOn     string            // query text: the socket closes instead of an answer
	conns      []net.Conn
	logins     int
	redirected int
	hellos     []map[string]string
	sqls       []string
	prepared   map[uint32]bool
	nextStmt   uint32
	dead       bool

	// driverfix (review18) switches and counters.
	window         uint32        // Welcome's initial_window_bytes (0: not sent)
	maxChannels    uint32        // Welcome's max_channels (0: 64)
	slowOpen       time.Duration // an OpenChannel is answered this late
	frozen         bool          // answers nothing, keeps its sockets (SIGSTOP)
	refuseOpens    bool          // OpenChannel refused retryably, no leader named
	openLeaderSelf bool          // OpenChannel refused 39502 naming this node
	opens, closes  int
	pings, credits int
	stopped        chan struct{}

	// driverfix2 (review19) switches.
	readersFrozen  bool          // reader sockets (sprig_read_from) answer nothing
	loginDelay     time.Duration // every login's AuthOk this late
	loginDelayOnce time.Duration // the next login's AuthOk this late
	release        chan struct{} // HELD is answered once this closes
}

// lockedConn: the scripted node writes from more than one goroutine (a
// slow statement's answer beside the pings it answers meanwhile).
type lockedConn struct {
	net.Conn
	mu sync.Mutex
}

func (l *lockedConn) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.Conn.Write(p)
}

// freeze stops the node answering as SIGSTOP would: its sockets stay
// open, new TCP connections are accepted, nothing is answered.
func (n *mockNode) freeze() { n.set(func(n *mockNode) { n.frozen = true }) }

// stall blocks a serving goroutine of a frozen node until the node is
// killed; false when not frozen.
func (n *mockNode) stall() bool {
	n.mu.Lock()
	f := n.frozen
	n.mu.Unlock()
	if f {
		<-n.stopped
	}
	return f
}

func newMockNode(t *testing.T) *mockNode {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	n := &mockNode{t: t, ln: ln, addr: ln.Addr().String(), errs: map[string]*Error{}, prepared: map[uint32]bool{},
		stopped: make(chan struct{}), release: make(chan struct{})}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			n.mu.Lock()
			n.conns = append(n.conns, c)
			n.mu.Unlock()
			go n.serve(c)
		}
	}()
	t.Cleanup(n.kill)
	return n
}

// kill stops the node: its listener and every connection (as kill -9).
func (n *mockNode) kill() {
	n.mu.Lock()
	if !n.dead {
		close(n.stopped)
	}
	n.dead = true
	cs := n.conns
	n.conns = nil
	n.mu.Unlock()
	n.ln.Close()
	for _, c := range cs {
		c.Close()
	}
}

func (n *mockNode) set(f func(n *mockNode)) {
	n.mu.Lock()
	f(n)
	n.mu.Unlock()
}

func (n *mockNode) count(sql string) int {
	n.mu.Lock()
	defer n.mu.Unlock()
	k := 0
	for _, s := range n.sqls {
		if s == sql {
			k++
		}
	}
	return k
}

func writeFrame(w io.Writer, f frame) error {
	var h [12]byte
	h[0], h[1], h[2], h[3] = byte(len(f.body)), byte(len(f.body)>>8), byte(len(f.body)>>16), byte(len(f.body)>>24)
	h[4], h[5] = f.kind, f.flags
	h[6], h[7] = byte(f.channel), byte(f.channel>>8)
	h[8], h[9], h[10], h[11] = byte(f.request), byte(f.request>>8), byte(f.request>>16), byte(f.request>>24)
	if _, err := w.Write(append(h[:], f.body...)); err != nil {
		return err
	}
	return nil
}

func encodeTestError(e *Error) []byte {
	var w pbWriter
	w.uint(1, uint64(e.Code))
	w.str(2, e.Name)
	w.str(3, e.SQLState)
	w.str(4, e.Message)
	w.bool(5, e.Retryable)
	w.uint(6, uint64(e.RetryAfterMs))
	w.str(7, e.Leader)
	return w.b
}

func encodeTestLayout(l *Layout) []byte {
	var w pbWriter
	w.str(1, l.Node)
	for _, u := range l.Units {
		var x pbWriter
		x.uint(1, u.Unit)
		x.str(2, u.Leader)
		for _, v := range u.Voters {
			x.str(3, v)
		}
		for _, v := range u.Learners {
			x.str(4, v)
		}
		w.message(2, x.b)
	}
	return w.b
}

func (n *mockNode) serve(raw net.Conn) {
	defer raw.Close()
	var pre [8]byte
	if _, err := io.ReadFull(raw, pre[:]); err != nil {
		return
	}
	r := bufio.NewReader(raw)
	c := &lockedConn{Conn: raw}
	f, err := readFrame(r)
	if err != nil || f.kind != kHello || n.stall() {
		return
	}
	attrs := map[string]string{}
	fs, _ := pbFields(f.body)
	for _, x := range fs {
		if x.num == 6 {
			var k, v string
			kv, _ := pbFields(x.bytes)
			for _, y := range kv {
				if y.num == 1 {
					k = string(y.bytes)
				} else if y.num == 2 {
					v = string(y.bytes)
				}
			}
			attrs[k] = v
		}
	}
	n.mu.Lock()
	n.hellos = append(n.hellos, attrs)
	n.mu.Unlock()
	n.mu.Lock()
	maxCh, win := n.maxChannels, n.window
	n.mu.Unlock()
	if maxCh == 0 {
		maxCh = 64
	}
	var wl pbWriter
	wl.uint(1, 1)
	wl.uint(5, 7)
	wl.uint(7, uint64(maxCh))
	if win > 0 {
		wl.uint(9, uint64(win))
	}
	if writeFrame(c, frame{kind: kWelcome, request: f.request, body: wl.b}) != nil {
		return
	}
	if f, err = readFrame(r); err != nil || f.kind != kAuthStart {
		return
	}
	n.mu.Lock()
	to := n.redirectTo
	if to != "" && attrs["sprig_redirect"] == "1" {
		n.redirected++
		n.mu.Unlock()
		_ = writeFrame(c, frame{kind: kError, flags: flagLast, request: f.request,
			body: encodeTestError(&Error{Code: 39502, SQLState: "08S01", Message: "connect to " + to, Retryable: true, Leader: to})})
		return
	}
	n.logins++
	delay := n.loginDelay + n.loginDelayOnce
	n.loginDelayOnce = 0
	n.mu.Unlock()
	time.Sleep(delay)
	var ok pbWriter
	ok.str(2, "acme")
	ok.str(3, "app")
	if writeFrame(c, frame{kind: kAuthOk, request: f.request, body: ok.b}) != nil {
		return
	}
	inTxn := map[uint16]bool{}
	open := map[uint32]bool{}
	done := func(ch uint16, id uint32, stmt uint32) error {
		var d pbWriter
		d.uint(1, 1)
		d.uint(4, uint64(stmt))
		d.bool(8, inTxn[ch])
		return writeFrame(c, frame{kind: kDone, flags: flagLast, channel: ch, request: id, body: d.b})
	}
	for {
		f, err := readFrame(r)
		if err != nil || n.stall() {
			return
		}
		if attrs["sprig_read_from"] != "" {
			n.mu.Lock()
			rf := n.readersFrozen
			n.mu.Unlock()
			if rf {
				<-n.stopped
				return
			}
		}
		switch f.kind {
		case kPing:
			n.set(func(n *mockNode) { n.pings++ })
			_ = writeFrame(c, frame{kind: kPong, channel: f.channel, request: f.request, body: f.body})
		case kCredit:
			n.set(func(n *mockNode) { n.credits++ })
		case kGoaway:
			return
		case kRequest:
			fs, _ := pbFields(f.body)
			for _, x := range fs {
				switch x.num {
				case 1, 2: // open / close channel
					var ch uint32
					if cf, _ := pbFields(x.bytes); len(cf) > 0 && cf[0].num == 1 {
						ch = uint32(cf[0].u)
					}
					if x.num == 2 {
						delete(open, ch)
						n.set(func(n *mockNode) { n.closes++ })
						_ = done(0, f.request, 0)
						continue
					}
					n.mu.Lock()
					n.opens++
					slow, refuse, self := n.slowOpen, n.refuseOpens, n.openLeaderSelf
					n.mu.Unlock()
					time.Sleep(slow)
					var e *Error
					switch {
					case refuse:
						e = &Error{Code: 39788, Message: "not serving yet", Retryable: true}
					case self:
						e = &Error{Code: 39502, SQLState: "08S01", Message: "connect to " + n.addr, Retryable: true, Leader: n.addr}
					case open[ch]:
						// As the gateway (native/conn.rs): not retryable.
						e = &Error{Code: 39150, Message: fmt.Sprintf("channel %d is open already", ch)}
					}
					if e != nil {
						_ = writeFrame(c, frame{kind: kError, flags: flagLast, request: f.request, body: encodeTestError(e)})
						continue
					}
					open[ch] = true
					_ = done(0, f.request, 0)
				case 4: // layout
					n.mu.Lock()
					l := n.layout
					n.mu.Unlock()
					if l == nil {
						_ = writeFrame(c, frame{kind: kError, flags: flagLast, request: f.request,
							body: encodeTestError(&Error{Code: 1047, Message: "unknown request"})})
					} else {
						_ = writeFrame(c, frame{kind: kLayout, flags: flagLast, request: f.request, body: encodeTestLayout(l)})
					}
				case 3:
					if n.sql(c, f, x.bytes, inTxn, done) {
						return
					}
				}
			}
		}
	}
}

// sql answers one SqlRequest; true when the socket was closed.
func (n *mockNode) sql(c *lockedConn, f frame, body []byte, inTxn map[uint16]bool, done func(uint16, uint32, uint32) error) bool {
	fs, _ := pbFields(body)
	for _, x := range fs {
		switch x.num {
		case 1: // query
			q := string(x.bytes)
			n.mu.Lock()
			n.sqls = append(n.sqls, q)
			hang, e := n.hangOn == q, n.errs[q]
			n.mu.Unlock()
			if hang {
				c.Close()
				return true
			}
			switch q {
			case "HELD":
				go func(ch uint16, id uint32) {
					<-n.release
					var d pbWriter
					d.uint(1, 1)
					_ = writeFrame(c, frame{kind: kDone, flags: flagLast, channel: ch, request: id, body: d.b})
				}(f.channel, f.request)
				return false
			case "SLEEP 4":
				// Answered 4 s later; the node answers pings meanwhile.
				go func(ch uint16, id uint32) {
					time.Sleep(4 * time.Second)
					var d pbWriter
					d.uint(1, 1)
					_ = writeFrame(c, frame{kind: kDone, flags: flagLast, channel: ch, request: id, body: d.b})
				}(f.channel, f.request)
				return false
			case "SELECT small", "SELECT big":
				// Row batches of no columns, padded (the padding is read as
				// bytes of the result, which is what Credit counts).
				k, size := 1, 1
				if q == "SELECT big" {
					k, size = 10, 1000
				}
				for i := 0; i < k; i++ {
					_ = writeFrame(c, frame{kind: kRowBatch, channel: f.channel, request: f.request, body: make([]byte, size)})
				}
				_ = done(f.channel, f.request, 0)
				return false
			}
			if e != nil {
				_ = writeFrame(c, frame{kind: kError, flags: flagLast, channel: f.channel, request: f.request, body: encodeTestError(e)})
				return false
			}
			u := strings.ToUpper(q)
			switch {
			case strings.HasPrefix(u, "BEGIN") || strings.HasPrefix(u, "START TRANSACTION"):
				inTxn[f.channel] = true
			case strings.HasPrefix(u, "COMMIT") || strings.HasPrefix(u, "ROLLBACK"):
				inTxn[f.channel] = false
			}
			_ = done(f.channel, f.request, 0)
		case 2: // prepare
			n.mu.Lock()
			n.sqls = append(n.sqls, "PREPARE "+string(x.bytes))
			n.nextStmt++
			id := n.nextStmt
			n.prepared[id] = true
			n.mu.Unlock()
			_ = done(f.channel, f.request, id)
		case 3: // execute
			n.mu.Lock()
			n.sqls = append(n.sqls, "EXECUTE")
			known := n.prepared[uint32(x.u)]
			n.mu.Unlock()
			if !known {
				_ = writeFrame(c, frame{kind: kError, flags: flagLast, channel: f.channel, request: f.request,
					body: encodeTestError(&Error{Code: 1243, Message: "unknown prepared statement"})})
				return false
			}
			_ = done(f.channel, f.request, 0)
		case 4:
			_ = done(f.channel, f.request, 0)
		}
	}
	return false
}

func testCfg(seeds ...string) Config {
	return Config{Addr: strings.Join(seeds, ","), User: "acme", Token: "t", NoTLS: true, Timeout: 2 * time.Second}
}

func testOpts() ClusterOptions {
	o := DefaultClusterOptions()
	o.FailoverTimeout = 3 * time.Second
	return o
}

func placed(leader string, voters, learners []string) *Layout {
	return &Layout{Node: leader, Units: []UnitLayout{{Unit: 9, Leader: leader, Voters: voters, Learners: learners}}}
}

func TestDSNSeedsAndOptions(t *testing.T) {
	d, err := ParseDSNFull("sprig://acme.app:p%40ss@h1:1,h2,[::1]:3/shop?tls=off&readFrom=nearest&maxLagMs=250&maxSocketsPerNode=2&sessionsPerSocket=8&failoverTimeout=5s")
	if err != nil {
		t.Fatal(err)
	}
	if got := Seeds(d.Config.Addr); strings.Join(got, ",") != "h1:1,h2:54726,[::1]:3" {
		t.Fatalf("seeds %v", got)
	}
	if d.Config.User != "acme.app" || d.Config.Password != "p@ss" || d.Database != "shop" || !d.Config.NoTLS || !d.Smart {
		t.Fatalf("%+v", d)
	}
	if d.ReadFrom == nil || d.ReadFrom.Kind != "nearest" || d.ReadFrom.MaxLag != 250*time.Millisecond {
		t.Fatalf("readFrom %+v", d.ReadFrom)
	}
	if a := d.ReadFrom.attributes(); a["sprig_read_from"] != "nearest" || a["sprig_max_lag_ms"] != "250" {
		t.Fatalf("attributes %v", a)
	}
	if d.Options.MaxSocketsPerNode != 2 || d.Options.SessionsPerSocket != 8 || d.Options.FailoverTimeout != 5*time.Second {
		t.Fatalf("options %+v", d.Options)
	}
	p, err := ParseDSNFull("sprig://u:p@h1:1,h2:2/db?smart=off")
	if err != nil || p.Smart || p.Config.Addr != "h1:1" {
		t.Fatalf("smart=off %+v %v", p, err)
	}
	if _, err := ParseDSNFull("sprig://u:p@h1/db?readFrom=leaderish"); err == nil {
		t.Fatal("a bad readFrom passed")
	}
	if _, err := ParseDSNFull("mysql://u:p@h1/db"); err == nil {
		t.Fatal("another scheme passed")
	}
	o, err := ParseDSNFull("sprig://u:p@h1:1/db")
	if err != nil || o.Options != DefaultClusterOptions() || o.ReadFrom != nil {
		t.Fatalf("defaults %+v %v", o, err)
	}
}

func TestALayoutRequestIsAnsweredByKind128(t *testing.T) {
	n := newMockNode(t)
	n.set(func(n *mockNode) { n.layout = placed("a:1", []string{"a:1", "b:2"}, []string{"c:3"}) })
	c, err := Connect(context.Background(), testCfg(n.addr))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	l, err := c.Layout(context.Background())
	if err != nil || l == nil || l.Node != "a:1" || len(l.Units) != 1 || l.Units[0].Unit != 9 || l.Units[0].Leader != "a:1" ||
		strings.Join(l.Units[0].Voters, ",") != "a:1,b:2" || strings.Join(l.Units[0].Learners, ",") != "c:3" {
		t.Fatalf("layout %+v %v", l, err)
	}
	// An older server answers with an error: no layout, no failure.
	n.set(func(n *mockNode) { n.layout = nil })
	if l, err := c.Layout(context.Background()); l != nil || err != nil {
		t.Fatalf("older server: %+v %v", l, err)
	}
	if c.OpenSessions() != 0 {
		t.Fatal("sessions open")
	}
}

func TestALoginIsRedirectedToTheLeader(t *testing.T) {
	n1, n2 := newMockNode(t), newMockNode(t)
	n1.set(func(n *mockNode) { n.redirectTo = n2.addr })
	n2.set(func(n *mockNode) { n.layout = placed(n2.addr, []string{n1.addr, n2.addr}, nil) })
	cl, err := NewCluster(context.Background(), testCfg(n1.addr, n2.addr), testOpts())
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	if l := cl.Layout(); l.Leader != n2.addr || l.Relayed || !l.Placed {
		t.Fatalf("layout %+v", l)
	}
	s, err := cl.Session(context.Background(), "db")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Query(context.Background(), "SELECT 1"); err != nil || s.Node() != n2.addr {
		t.Fatalf("node %s %v", s.Node(), err)
	}
	if n1.logins != 0 || n1.redirected != 1 || n1.hellos[0]["sprig_redirect"] != "1" || n2.count("SELECT 1") != 1 {
		t.Fatalf("n1 logins %d redirected %d hello %v", n1.logins, n1.redirected, n1.hellos)
	}
}

func TestANodeThatCantBeReachedIsUsedThroughASeedThatRelays(t *testing.T) {
	n1 := newMockNode(t)
	dead := newMockNode(t)
	gone := dead.addr
	dead.kill()
	n1.set(func(n *mockNode) {
		n.redirectTo = gone
		// Relayed, the layout comes from the leader: its own name.
		n.layout = &Layout{Node: gone, Units: []UnitLayout{{Unit: 9, Leader: gone, Voters: []string{gone}}}}
	})
	cl, err := NewCluster(context.Background(), testCfg(n1.addr), testOpts())
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	if l := cl.Layout(); !l.Relayed || l.Leader != n1.addr {
		t.Fatalf("layout %+v", l)
	}
	s, err := cl.Session(context.Background(), "")
	if err != nil || s.Node() != n1.addr {
		t.Fatalf("session %v", err)
	}
	n1.mu.Lock()
	defer n1.mu.Unlock()
	relayed := 0
	for _, h := range n1.hellos {
		if h["sprig_redirect"] == "" {
			relayed++
		}
	}
	if relayed == 0 || n1.logins == 0 {
		t.Fatalf("no relayed login: %v", n1.hellos)
	}
}

func socketsAt(cl *Cluster, addr string) []int {
	var out []int
	for _, s := range cl.Sockets() {
		if s.Addr == addr && s.ReadFrom == "" {
			out = append(out, s.Sessions)
		}
	}
	return out
}

func openBurst(t *testing.T, cl *Cluster, n int) []*ClusterSession {
	t.Helper()
	out := make([]*ClusterSession, n)
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := range out {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			s, err := cl.Session(context.Background(), "")
			if err != nil {
				errs <- err
				return
			}
			out[i] = s
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	return out
}

func TestSessionsOpenedInABurstSpreadOverSockets(t *testing.T) {
	n := newMockNode(t)
	cl, err := NewCluster(context.Background(), testCfg(n.addr), testOpts())
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	openBurst(t, cl, 40)
	got := socketsAt(cl, n.addr)
	total, most := 0, 0
	for _, k := range got {
		total += k
		most = max(most, k)
	}
	if len(got) != 3 || total != 40 || most > 16 {
		t.Fatalf("16 sessions per socket: %v", got)
	}
	// Past the cap, a session joins the socket with the fewest.
	o := testOpts()
	o.MaxSocketsPerNode = 2
	cl2, err := NewCluster(context.Background(), testCfg(n.addr), o)
	if err != nil {
		t.Fatal(err)
	}
	defer cl2.Close()
	openBurst(t, cl2, 40)
	got = socketsAt(cl2, n.addr)
	if len(got) != 2 || got[0]+got[1] != 40 || got[0] > 21 || got[1] > 21 {
		t.Fatalf("cap 2: %v", got)
	}
}

// twoNodes: n1 leads, n2 redirects there; promote makes n2 the leader.
func twoNodes(t *testing.T) (n1, n2 *mockNode, promote func()) {
	n1, n2 = newMockNode(t), newMockNode(t)
	voters := []string{n1.addr, n2.addr}
	n1.set(func(n *mockNode) { n.layout = placed(n1.addr, voters, nil) })
	n2.set(func(n *mockNode) { n.redirectTo = n1.addr; n.layout = placed(n1.addr, voters, nil) })
	return n1, n2, func() {
		n1.kill()
		n2.set(func(n *mockNode) { n.redirectTo = ""; n.layout = placed(n2.addr, voters, nil) })
		time.Sleep(50 * time.Millisecond)
	}
}

func TestASessionReopensOnTheNewLeaderAndPreparesAgain(t *testing.T) {
	n1, n2, promote := twoNodes(t)
	ctx := context.Background()
	cl, err := NewCluster(ctx, testCfg(n2.addr, n1.addr), testOpts())
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	s, err := cl.Session(ctx, "db")
	if err != nil || s.Node() != n1.addr {
		t.Fatalf("on %s: %v", s.Node(), err)
	}
	st, err := s.Prepare(ctx, "UPDATE t SET v = 1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Execute(ctx, st); err != nil {
		t.Fatal(err)
	}
	s.ReadAfter([]byte{1, 2})
	promote()
	start := time.Now()
	if _, err := s.Execute(ctx, st); err != nil {
		t.Fatalf("after the failover: %v", err)
	}
	if s.Node() != n2.addr || cl.Layout().Leader != n2.addr {
		t.Fatalf("on %s, layout %+v", s.Node(), cl.Layout())
	}
	if n2.count("PREPARE UPDATE t SET v = 1") != 1 || n2.count("EXECUTE") != 1 {
		t.Fatalf("n2 saw %v", n2.sqls)
	}
	if !strings.Contains(string(s.RywToken()), "\x01\x02") {
		t.Fatalf("token %v", s.RywToken())
	}
	t.Logf("reopened after %v", time.Since(start))
}

func TestOnlyRetryableAnswersOutsideATransactionAreRunAgain(t *testing.T) {
	n := newMockNode(t)
	n.set(func(n *mockNode) {
		n.errs["SELECT busy"] = &Error{Code: 39788, Retryable: true}
		n.errs["SELECT bad"] = &Error{Code: 1064}
	})
	ctx := context.Background()
	cl, err := NewCluster(ctx, testCfg(n.addr), testOpts())
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	s, _ := cl.Session(ctx, "")
	var e *Error
	if _, err := s.Query(ctx, "SELECT busy"); !errors.As(err, &e) || e.Code != 39788 || n.count("SELECT busy") != 4 {
		t.Fatalf("retryable outside: %v, ran %d", err, n.count("SELECT busy"))
	}
	if _, err := s.Query(ctx, "SELECT bad"); err == nil || n.count("SELECT bad") != 1 {
		t.Fatalf("not retryable: %v, ran %d", err, n.count("SELECT bad"))
	}
	if _, err := s.Query(ctx, "BEGIN"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Query(ctx, "SELECT busy"); err == nil || n.count("SELECT busy") != 5 {
		t.Fatalf("inside a transaction: %v, ran %d", err, n.count("SELECT busy"))
	}
	if _, err := s.Query(ctx, "ROLLBACK"); err != nil {
		t.Fatal(err)
	}
	// A request whose socket broke while it waited: its error to the
	// caller, not run again, and not "not sent".
	n.set(func(n *mockNode) { n.hangOn = "UPDATE hang" })
	_, err = s.Query(ctx, "UPDATE hang")
	if err == nil || NotSent(err) || n.count("UPDATE hang") != 1 {
		t.Fatalf("broken socket: %v (not sent %v), ran %d", err, NotSent(err), n.count("UPDATE hang"))
	}
	if !isClosedErr(err) {
		t.Fatalf("broken socket error %T %v", err, err)
	}
	// The session goes on, on a new socket.
	if _, err := s.Query(ctx, "SELECT 1"); err != nil {
		t.Fatal(err)
	}
}

func TestALostTransactionRefusesStatementsUntilANewOne(t *testing.T) {
	n1, n2, promote := twoNodes(t)
	ctx := context.Background()
	cl, err := NewCluster(ctx, testCfg(n1.addr, n2.addr), testOpts())
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	s, _ := cl.Session(ctx, "")
	for _, q := range []string{"BEGIN", "UPDATE a"} {
		if _, err := s.Query(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	promote()
	_, err = s.Query(ctx, "UPDATE b")
	var e *Error
	if !IsTransactionLost(err) || !NotSent(err) || !errors.As(err, &e) || e.Code != 39502 {
		t.Fatalf("UPDATE b after the loss: %v", err)
	}
	if n2.count("UPDATE b") != 0 {
		t.Fatal("a statement of the lost transaction ran alone")
	}
	if _, err := s.Query(ctx, "COMMIT"); !IsTransactionLost(err) {
		t.Fatalf("COMMIT: %v", err)
	}
	if _, err := s.Query(ctx, "ROLLBACK"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Query(ctx, "UPDATE c"); err != nil || n2.count("UPDATE c") != 1 {
		t.Fatalf("after ROLLBACK: %v", err)
	}
}

func TestReaderSessionsReadOnACopy(t *testing.T) {
	n1, n2, n3 := newMockNode(t), newMockNode(t), newMockNode(t)
	l := placed(n1.addr, []string{n1.addr, n2.addr}, []string{n3.addr})
	for _, n := range []*mockNode{n1, n2, n3} {
		n.set(func(n *mockNode) { n.layout = l })
	}
	ctx := context.Background()
	cl, err := NewCluster(ctx, testCfg(n1.addr), testOpts())
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	nodes := map[string]int{}
	for i := 0; i < 4; i++ {
		r, err := cl.Reader(ctx, "", ReadFrom{Kind: "follower"})
		if err != nil {
			t.Fatal(err)
		}
		nodes[r.Node()]++
	}
	if nodes[n1.addr] != 0 || nodes[n2.addr]+nodes[n3.addr] != 4 {
		t.Fatalf("readers on %v", nodes)
	}
	n3.mu.Lock()
	defer n3.mu.Unlock()
	if len(n3.hellos) == 0 || n3.hellos[0]["sprig_read_from"] != "follower" {
		t.Fatalf("n3 hellos %v", n3.hellos)
	}
}

func TestErrBadConnOnlyWhenARequestWasCertainlyNotSent(t *testing.T) {
	p := &smartSession{}
	closed := &ErrClosed{}
	if err := p.err(&notSentError{closed}); err != driver.ErrBadConn {
		t.Fatalf("not sent: %v", err)
	}
	if err := p.err(closed); err == driver.ErrBadConn || err != closed {
		t.Fatalf("unknown outcome: %v", err)
	}
	lost := &notSentError{&txnLostError{e: errTransactionLost()}}
	if err := p.err(lost); err == driver.ErrBadConn || !IsTransactionLost(err) {
		t.Fatalf("lost transaction: %v", err)
	}
	refused := &Error{Code: 1045}
	if err := p.err(&notSentError{refused}); err != refused {
		t.Fatalf("a refused reopen: %v", err)
	}
}

func TestDatabaseSQLConnectionsAreChannelsOnAFewSockets(t *testing.T) {
	n1, n2, promote := twoNodes(t)
	k, err := (&Driver{}).OpenConnector("sprig://acme:x@" + n2.addr + "," + n1.addr + "/db?tls=off&failoverTimeout=3s")
	if err != nil {
		t.Fatal(err)
	}
	k.(*Connector).Config.Token = "t"
	db := sql.OpenDB(k)
	defer db.Close()
	db.SetMaxOpenConns(64)
	db.SetMaxIdleConns(64)
	ctx := context.Background()
	var wg sync.WaitGroup
	start := make(chan struct{})
	conns := make([]*sql.Conn, 64)
	for i := range conns {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			c, err := db.Conn(ctx)
			if err != nil {
				t.Error(err)
				return
			}
			if _, err := c.ExecContext(ctx, "UPDATE x"); err != nil {
				t.Error(err)
			}
			conns[i] = c
		}(i)
	}
	close(start)
	wg.Wait()
	cl := k.(*Connector).Cluster()
	got := socketsAt(cl, n1.addr)
	total := 0
	for _, x := range got {
		total += x
		if x > 16 {
			t.Fatalf("over 16 on a socket: %v", got)
		}
	}
	if len(got) != 4 || total != 64 || n1.count("UPDATE x") != 64 || n2.logins != 0 {
		t.Fatalf("sockets %v, ran %d, n2 logins %d", got, n1.count("UPDATE x"), n2.logins)
	}
	for _, c := range conns {
		c.Close()
	}
	// A broken socket's statement: its error, not run again by database/sql.
	n1.set(func(n *mockNode) { n.hangOn = "UPDATE once" })
	if _, err := db.ExecContext(ctx, "UPDATE once"); err == nil || errors.Is(err, driver.ErrBadConn) || n1.count("UPDATE once") != 1 {
		t.Fatalf("UPDATE once: %v, ran %d", err, n1.count("UPDATE once"))
	}
	// A transaction lost in a failover: Commit fails, the pool goes on.
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, "UPDATE in_tx"); err != nil {
		t.Fatal(err)
	}
	promote()
	if err := tx.Commit(); err == nil {
		t.Fatal("a lost transaction committed")
	}
	if _, err := db.ExecContext(ctx, "UPDATE after"); err != nil || n2.count("UPDATE after") != 1 {
		t.Fatalf("after the failover: %v", err)
	}
	if n2.count("COMMIT") != 0 {
		t.Fatal("the lost transaction's COMMIT ran on the new leader")
	}
}
