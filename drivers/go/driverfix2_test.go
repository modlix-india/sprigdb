package sprig

// review19 (driverfix2, 18 Dec 2026): M3 (an old silence stamped late), L6
// (a client stall taken for a silent server), L7 (a busy login abandons
// working sockets) and L8 (the cap after a dial back to the address asked
// for). Each test failed on the driver before the fix (the assertion that
// names the bug).

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

// oneNode is a node that leads a tenant alone, and a cluster on it.
func oneNode(t *testing.T, o ClusterOptions) (*mockNode, *Cluster) {
	t.Helper()
	n := newMockNode(t)
	n.set(func(m *mockNode) { m.layout = placed(n.addr, []string{n.addr}, nil) })
	cl, err := NewCluster(context.Background(), testCfg(n.addr), o)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cl.Close() })
	return n, cl
}

// inTransaction opens a leader session in a transaction (BEGIN; UPDATE a).
func inTransaction(t *testing.T, cl *Cluster) *ClusterSession {
	t.Helper()
	ctx := context.Background()
	s, err := cl.Session(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{"BEGIN", "UPDATE a"} {
		if _, err := s.Query(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	return s
}

// silentReader: a reader session on the only node (no copy, so the
// leader) whose socket the liveness check closes silent.
func silentReader(t *testing.T, n *mockNode, cl *Cluster) {
	t.Helper()
	ctx := context.Background()
	r, err := cl.Reader(ctx, "", ReadFrom{Kind: "follower"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Query(ctx, "SELECT 1"); err != nil {
		t.Fatal(err)
	}
	n.set(func(m *mockNode) { m.readersFrozen = true })
	t0 := time.Now()
	_, err = r.Query(ctx, "SELECT 1")
	if err == nil {
		t.Fatal("a frozen reader socket answered")
	}
	t.Logf("reader socket closed after %v: %v", time.Since(t0), err)
	n.set(func(m *mockNode) { m.readersFrozen = false })
}

// afterSilence opens a reader on the node and checks that the leader
// transaction is left alone.
func afterSilence(t *testing.T, cl *Cluster, s *ClusterSession, what string) {
	t.Helper()
	ctx := context.Background()
	t0 := time.Now()
	r, err := cl.Reader(ctx, "", ReadFrom{Kind: "follower"})
	if err != nil {
		t.Fatalf("a reader open %s: %v", what, err)
	}
	if _, err := r.Query(ctx, "SELECT 1"); err != nil {
		t.Fatal(err)
	}
	took := time.Since(t0)
	if _, err := s.Query(ctx, "UPDATE b"); err != nil {
		t.Fatalf("the leader's transaction after a reader open on its node %s: %v", what, err)
	}
	if _, err := s.Query(ctx, "COMMIT"); err != nil {
		t.Fatal(err)
	}
	if took > time.Second {
		t.Fatalf("the reader opened in %v", took)
	}
}

// M3: a reader socket that went silent long ago (its session never
// reopened there) doesn't make its node silent at the next reader open.
func TestASilenceLongPastDoesntMakeItsNodeSilentNow(t *testing.T) {
	n, cl := oneNode(t, testOpts())
	s := inTransaction(t, cl)
	silentReader(t, n, cl)
	time.Sleep(5500 * time.Millisecond) // past the 5 s a silent node is skipped
	afterSilence(t, cl, s, "5.5 s after an old silence")
}

// M3: a silence from before a login to the node (a refresh's) isn't
// stamped after it.
func TestASilenceBeforeALoginDoesntMakeItsNodeSilentAfterIt(t *testing.T) {
	n, cl := oneNode(t, testOpts())
	s := inTransaction(t, cl)
	silentReader(t, n, cl)
	time.Sleep(100 * time.Millisecond)
	if err := cl.RefreshLayout(context.Background()); err != nil {
		t.Fatal(err)
	}
	time.Sleep(200 * time.Millisecond)
	afterSilence(t, cl, s, "after a login there")
}

// L7: a login that times out on a busy node makes it silent for new dials
// only: its working socket (an open transaction) is kept, and a new
// session opens on it.
func TestASlowLoginDoesntAbandonTheNodesWorkingSockets(t *testing.T) {
	o := testOpts()
	o.FailoverTimeout = time.Second
	n, cl := oneNode(t, o)
	ctx := context.Background()
	s := inTransaction(t, cl)
	n.set(func(m *mockNode) { m.loginDelay = 3 * time.Second }) // testCfg's timeout: 2 s
	if _, err := cl.Reader(ctx, "", ReadFrom{Kind: "follower"}); err == nil {
		t.Fatal("a reader login past the connect timeout")
	}
	t0 := time.Now()
	s2, err := cl.Session(ctx, "")
	if err != nil {
		t.Fatalf("a new session on the busy node's open socket: %v", err)
	}
	if _, err := s2.Query(ctx, "SELECT 1"); err != nil {
		t.Fatal(err)
	}
	took := time.Since(t0)
	if _, err := s.Query(ctx, "UPDATE b"); err != nil {
		t.Fatalf("the open transaction after a login timed out on its node: %v", err)
	}
	if _, err := s.Query(ctx, "COMMIT"); err != nil {
		t.Fatal(err)
	}
	if took > 500*time.Millisecond {
		t.Fatalf("the session opened in %v", took)
	}
}

// stallNextCheck delays the next liveness check by d (a client stall: a
// pause, CPU throttling, a suspended VM) and runs then() as it ends; when
// the check ran is sent on the returned channel.
func stallNextCheck(d time.Duration, then func()) <-chan time.Time {
	var once sync.Once
	ran := make(chan time.Time, 1)
	h := func() {
		once.Do(func() {
			time.Sleep(d)
			then()
			ran <- time.Now()
		})
	}
	testWatchTick.Store(&h)
	return ran
}

// L6: a check that wakes 2.5 s late with a request waiting (the liveness
// timeout is 2 s) doesn't close a socket whose answer arrives 50 ms later;
// a frozen server is still closed, one tick later.
func TestAClientStallIsntTakenForASilentServer(t *testing.T) {
	n, cl := oneNode(t, testOpts())
	defer testWatchTick.Store(nil)
	ctx := context.Background()
	s, err := cl.Session(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Query(ctx, "SELECT 1"); err != nil {
		t.Fatal(err)
	}
	n.mu.Lock()
	logins := n.logins
	n.mu.Unlock()
	done := make(chan error, 1)
	go func() { _, err := s.Query(ctx, "HELD"); done <- err }()
	time.Sleep(100 * time.Millisecond)
	stallNextCheck(2500*time.Millisecond, func() {
		time.AfterFunc(50*time.Millisecond, func() { close(n.release) })
	})
	if err := <-done; err != nil {
		t.Fatalf("a request answered 50 ms after a 2.5 s client stall: %v", err)
	}
	n.mu.Lock()
	again := n.logins - logins
	n.mu.Unlock()
	if again != 0 {
		t.Fatalf("the socket was closed: %d logins again", again)
	}
	// A frozen server, the same stall: closed within two ticks (0.25 s
	// each) and 0.2 s of the late check.
	n.freeze()
	go func() { _, err := s.Query(ctx, "SELECT 1"); done <- err }()
	time.Sleep(100 * time.Millisecond)
	ran := stallNextCheck(2500*time.Millisecond, func() {})
	var at time.Time
	select {
	case at = <-ran:
	case <-time.After(4 * time.Second):
		t.Fatal("the liveness check didn't run")
	}
	select {
	case err := <-done:
		took := time.Since(at)
		t.Logf("frozen server closed %v after the stall: %v", took, err)
		if err == nil || took > 700*time.Millisecond {
			t.Fatalf("a frozen server closed %v after the stall: %v", took, err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("a frozen server not closed 3 s after the stall")
	}
}

// L8: a session's dial that lands on the address it was asked for checks
// the cap again: a refresh may have filled it meanwhile.
func TestADialBackToItsOwnAddressKeepsToTheCap(t *testing.T) {
	o := testOpts()
	o.MaxSocketsPerNode, o.SessionsPerSocket = 2, 1
	n, cl := oneNode(t, o)
	ctx := context.Background()
	if _, err := cl.Session(ctx, ""); err != nil { // the refresh's socket
		t.Fatal(err)
	}
	n.set(func(m *mockNode) { m.loginDelayOnce = 300 * time.Millisecond })
	errc := make(chan error, 1)
	go func() { _, err := cl.Session(ctx, ""); errc <- err }() // a new socket, its login held 300 ms
	time.Sleep(50 * time.Millisecond)
	if err := cl.RefreshLayout(ctx); err != nil { // its socket fills the cap meanwhile
		t.Fatal(err)
	}
	if err := <-errc; err != nil && !errors.Is(err, context.DeadlineExceeded) {
		t.Logf("second session: %v", err)
	}
	if socks := socketsAt(cl, n.addr); len(socks) > 2 {
		t.Fatalf("%d open sockets to the node, cap 2: %v", len(socks), socks)
	}
}
