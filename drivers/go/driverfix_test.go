package sprig

// review18 part B (driverfix, 18 Dec 2026): a cancelled open, socket
// liveness, ROLLBACK TO and the lost-transaction guard, open retries and
// the socket cap, Close of a cluster in use, "every channel open", zero
// ClusterOptions, and Credit at half the window. Each test failed on the
// driver before the fix (the assertion that names the bug).

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"
)

// #1: a session open cancelled while the server opens the channel must not
// leave that channel number free on the client and open on the server.
func TestACancelledOpenLeavesItsChannelUsable(t *testing.T) {
	n := newMockNode(t)
	n.set(func(n *mockNode) { n.slowOpen = 300 * time.Millisecond })
	c, err := Connect(context.Background(), testCfg(n.addr))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	_, err = c.Session(ctx, "")
	cancel()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("the cancelled open: %v", err)
	}
	n.set(func(n *mockNode) { n.slowOpen = 0 })
	for i := 0; i < 3; i++ {
		if _, err := c.Session(context.Background(), ""); err != nil {
			t.Fatalf("open %d after a cancelled open on the same socket: %v", i+1, err)
		}
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closes != 1 {
		t.Fatalf("the server saw %d CloseChannel for the cancelled open, want 1", n.closes)
	}
}

// #3: a leader that stops answering (SIGSTOP, a cut network with no
// reset) is noticed by the liveness check, and every session serves again
// on the new leader.
func TestSessionsLeaveAFrozenLeaderWithinTheLivenessTimeout(t *testing.T) {
	n1, n2, _ := twoNodes(t)
	cl, err := NewCluster(context.Background(), testCfg(n2.addr, n1.addr), testOpts())
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	var ss []*ClusterSession
	for i := 0; i < 8; i++ {
		s, err := cl.Session(context.Background(), "")
		if err != nil || s.Node() != n1.addr {
			t.Fatalf("session %d on %s: %v", i, s.Node(), err)
		}
		ss = append(ss, s)
	}
	n1.freeze()
	frozen := time.Now()
	go func() {
		time.Sleep(300 * time.Millisecond)
		voters := []string{n1.addr, n2.addr}
		n2.set(func(n *mockNode) { n.redirectTo = ""; n.layout = placed(n2.addr, voters, nil) })
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	took := make([]time.Duration, len(ss))
	for i, s := range ss {
		wg.Add(1)
		go func(i int, s *ClusterSession) {
			defer wg.Done()
			for ctx.Err() == nil {
				if _, err := s.Query(ctx, "SELECT 1"); err == nil {
					took[i] = time.Since(frozen)
					return
				}
				time.Sleep(10 * time.Millisecond)
			}
		}(i, s)
	}
	all := make(chan struct{})
	go func() { wg.Wait(); close(all) }()
	select {
	case <-all:
	case <-time.After(9 * time.Second):
		t.Fatalf("sessions still waiting on the frozen leader 9 s after the freeze (back: %v)", took)
	}
	for i, d := range took {
		if d == 0 || d > 3500*time.Millisecond {
			t.Fatalf("session %d not serving again within 3.5 s of the freeze (took %v; all %v)", i, d, took)
		}
		if ss[i].Node() != n2.addr {
			t.Fatalf("session %d on %s", i, ss[i].Node())
		}
	}
	t.Logf("back after %v", took)
}

// #3: the liveness check doesn't cut a long statement: the server answers
// its pings meanwhile.
func TestALongStatementIsNotCutByTheLivenessCheck(t *testing.T) {
	n := newMockNode(t)
	c, err := Connect(context.Background(), testCfg(n.addr))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	s, err := c.Session(context.Background(), "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Query(context.Background(), "SLEEP 4"); err != nil {
		t.Fatalf("a 4 s statement on a live node: %v", err)
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.pings == 0 {
		t.Fatal("no Ping while the statement ran: the liveness check wasn't reached")
	}
	t.Logf("pings during the statement: %d", n.pings)
}

// #4: ROLLBACK TO SAVEPOINT neither ends nor restarts a transaction, so it
// doesn't lift the lost-transaction guard.
func TestRollbackToASavepointKeepsTheLostTransactionGuard(t *testing.T) {
	n1, n2, promote := twoNodes(t)
	n2.set(func(n *mockNode) {
		n.errs["ROLLBACK TO SAVEPOINT a"] = &Error{Code: 1305, Message: "SAVEPOINT a does not exist"}
	})
	ctx := context.Background()
	cl, err := NewCluster(ctx, testCfg(n1.addr, n2.addr), testOpts())
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	s, _ := cl.Session(ctx, "")
	for _, q := range []string{"BEGIN", "SAVEPOINT a", "UPDATE a"} {
		if _, err := s.Query(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	promote()
	if _, err := s.Query(ctx, "UPDATE z"); !IsTransactionLost(err) {
		t.Fatalf("UPDATE z after the loss: %v", err)
	}
	if _, err := s.Query(ctx, "ROLLBACK TO SAVEPOINT a"); !IsTransactionLost(err) {
		t.Fatalf("ROLLBACK TO SAVEPOINT a after the loss: %v", err)
	}
	if _, err := s.Query(ctx, "UPDATE b"); !IsTransactionLost(err) || n2.count("UPDATE b") != 0 {
		t.Fatalf("UPDATE b of the lost transaction ran alone after ROLLBACK TO: %v (ran %d)", err, n2.count("UPDATE b"))
	}
	if _, err := s.Query(ctx, "ROLLBACK"); err != nil {
		t.Fatal(err)
	}
	for sql, want := range map[string]bool{"ROLLBACK": true, "rollback work": true, "ROLLBACK AND NO CHAIN": true,
		"rollback;": true, "ROLLBACK TO SAVEPOINT a": false, "rollback work to b": false, " Rollback\tTo x": false,
		"BEGIN": true, "SET autocommit = 1": true, "COMMIT": false} {
		if restartsTransaction(sql) != want {
			t.Errorf("restartsTransaction(%q) != %v", sql, want)
		}
	}
}

// #5: a leader that refuses opens retryably naming no leader (or naming
// itself) is tried again with a backoff, and refreshes don't pile up
// sockets past MaxSocketsPerNode.
func TestRefusedOpensBackOffAndKeepToTheSocketCap(t *testing.T) {
	for _, form := range []string{"no leader named", "itself named"} {
		n := newMockNode(t)
		n.set(func(m *mockNode) { m.layout = placed(n.addr, []string{n.addr}, nil) })
		o := testOpts()
		o.FailoverTimeout = time.Second
		cl, err := NewCluster(context.Background(), testCfg(n.addr), o)
		if err != nil {
			t.Fatal(err)
		}
		n.set(func(n *mockNode) {
			n.refuseOpens = form == "no leader named"
			n.openLeaderSelf = form == "itself named"
		})
		start := time.Now()
		if _, err := cl.Session(context.Background(), ""); err == nil {
			t.Fatalf("%s: a refused open succeeded", form)
		}
		n.mu.Lock()
		logins, opens := n.logins, n.opens
		n.mu.Unlock()
		socks := len(socketsAt(cl, n.addr))
		t.Logf("%s: %v, %d logins, %d opens, %d sockets", form, time.Since(start), logins, opens, socks)
		if logins > 15 || opens > 15 || socks > o.MaxSocketsPerNode {
			t.Errorf("%s: %d logins and %d opens in 1 s, %d sockets (cap %d)", form, logins, opens, socks, o.MaxSocketsPerNode)
		}
		cl.Close()
	}
}

// #6: Close stops a cluster in use: a session held across it fails, and
// no socket is made again.
func TestClosingAClusterStopsSessionsInUse(t *testing.T) {
	n := newMockNode(t)
	ctx := context.Background()
	cl, err := NewCluster(ctx, testCfg(n.addr), testOpts())
	if err != nil {
		t.Fatal(err)
	}
	s, err := cl.Session(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Query(ctx, "SELECT 1"); err != nil {
		t.Fatal(err)
	}
	cl.Close()
	n.mu.Lock()
	before := n.logins
	n.mu.Unlock()
	_, err = s.Query(ctx, "SELECT 1")
	time.Sleep(50 * time.Millisecond)
	n.mu.Lock()
	after := n.logins
	n.mu.Unlock()
	if err == nil || after != before || len(cl.Sockets()) != 0 {
		t.Fatalf("after Close: %v, logins %d -> %d, sockets %v", err, before, after, cl.Sockets())
	}
	if !strings.Contains(err.Error(), "closed") {
		t.Fatalf("after Close: %v", err)
	}
}

// smartgj 7: with every channel open, a new session is refused (a config
// error), not taken as a lost node that adds a socket past the cap.
func TestEveryChannelOpenIsRefusedNotAFailover(t *testing.T) {
	n := newMockNode(t)
	n.set(func(n *mockNode) { n.maxChannels = 2 })
	o := testOpts()
	o.MaxSocketsPerNode = 1
	cl, err := NewCluster(context.Background(), testCfg(n.addr), o)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	for i := 0; i < 2; i++ {
		if _, err := cl.Session(context.Background(), ""); err != nil {
			t.Fatal(err)
		}
	}
	n.mu.Lock()
	before := n.logins
	n.mu.Unlock()
	_, err = cl.Session(context.Background(), "")
	n.mu.Lock()
	after := n.logins
	n.mu.Unlock()
	if err == nil || after != before || len(socketsAt(cl, n.addr)) != 1 || cl.isSuspectAddr(n.addr) {
		t.Fatalf("a third session on 2 channels, cap 1: %v, logins %d -> %d, sockets %v", err, before, after, socketsAt(cl, n.addr))
	}
}

func (c *Cluster) isSuspectAddr(addr string) bool { return c.isSuspect(addr) }

// smartgj 8: ClusterOptions{} gets SE2499's defaults, retries included.
func TestZeroClusterOptionsGetTheDefaults(t *testing.T) {
	n := newMockNode(t)
	n.set(func(n *mockNode) { n.errs["SELECT busy"] = &Error{Code: 39788, Retryable: true} })
	cl, err := NewCluster(context.Background(), testCfg(n.addr), ClusterOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	s, err := cl.Session(context.Background(), "")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = s.Query(context.Background(), "SELECT busy")
	if k := n.count("SELECT busy"); k != 4 {
		t.Fatalf("a retryable answer ran %d times with ClusterOptions{}, want 4 (3 retries)", k)
	}
}

// Credit once half the window is read (SE2546), as Rust and Java.
func TestCreditOnceHalfTheWindowIsRead(t *testing.T) {
	n := newMockNode(t)
	n.set(func(n *mockNode) { n.window = 4096 })
	c, err := Connect(context.Background(), testCfg(n.addr))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	s, err := c.Session(context.Background(), "")
	if err != nil {
		t.Fatal(err)
	}
	credits := func() int {
		time.Sleep(50 * time.Millisecond)
		n.mu.Lock()
		defer n.mu.Unlock()
		return n.credits
	}
	if _, err := s.Query(context.Background(), "SELECT small"); err != nil {
		t.Fatal(err)
	}
	if k := credits(); k != 0 {
		t.Fatalf("a one-batch result sent %d Credit, want 0", k)
	}
	if _, err := s.Query(context.Background(), "SELECT big"); err != nil {
		t.Fatal(err)
	}
	if k := credits(); k != 3 {
		t.Fatalf("ten 1000-byte batches on a 4096-byte window sent %d Credit, want 3", k)
	}
}

// #3: when one socket to a frozen node closes silent, the node's other
// sockets close too: sessions on a socket that was idle at the freeze don't
// wait for their own liveness timeout (live D2 frozen round 2: 4.3 s).
func TestASilentNodesIdleSocketsCloseWithIt(t *testing.T) {
	n1, n2, _ := twoNodes(t)
	n1.set(func(n *mockNode) { n.maxChannels = 4 })
	cl, err := NewCluster(context.Background(), testCfg(n2.addr, n1.addr), testOpts())
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	var ss []*ClusterSession
	for i := 0; i < 8; i++ {
		s, err := cl.Session(context.Background(), "")
		if err != nil || s.Node() != n1.addr {
			t.Fatalf("session %d on %s: %v", i, s.Node(), err)
		}
		if _, err := s.Query(context.Background(), "SELECT 1"); err != nil {
			t.Fatal(err)
		}
		ss = append(ss, s)
	}
	if socks := cl.Sockets(); len(socks) != 2 {
		t.Fatalf("want 2 sockets of 4: %v", socks)
	}
	voters := []string{n1.addr, n2.addr}
	n2.set(func(n *mockNode) { n.redirectTo = ""; n.layout = placed(n2.addr, voters, nil) })
	n1.freeze()
	frozen := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	var mu sync.Mutex
	var seen time.Duration // when a busy session first found the node silent
	var wg sync.WaitGroup
	took := make([]time.Duration, len(ss))
	for i, s := range ss {
		wg.Add(1)
		go func(i int, s *ClusterSession) {
			defer wg.Done()
			// Sessions 4-7 (the second socket) stay idle until the node is found silent.
			for i >= 4 && ctx.Err() == nil {
				mu.Lock()
				d := seen
				mu.Unlock()
				if d > 0 {
					break
				}
				time.Sleep(5 * time.Millisecond)
			}
			for ctx.Err() == nil {
				if _, err := s.Query(ctx, "SELECT 1"); err == nil {
					took[i] = time.Since(frozen)
					return
				}
				mu.Lock()
				if seen == 0 {
					seen = time.Since(frozen)
				}
				mu.Unlock()
				time.Sleep(10 * time.Millisecond)
			}
		}(i, s)
	}
	wg.Wait()
	for i, d := range took {
		if d == 0 || d > seen+time.Second {
			t.Fatalf("session %d back after %v; the node was found silent after %v (all %v)", i, d, seen, took)
		}
	}
	t.Logf("silent after %v; back after %v", seen, took)
}
