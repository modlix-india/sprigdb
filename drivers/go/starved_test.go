package sprig

// SE2655 (review21 L7, fix21, 19 Dec 2026): the liveness check's grace for
// a late check is bounded.

import (
	"context"
	"testing"
	"time"
)

// A client late on every liveness check (each check waits 0.9 s first; a
// check is late past 0.25 s + 0.5 s) still closes a frozen server's
// socket: a late check passes over a close once per silence, and the next
// check closes. Before, every check was late and none closed. A live
// server under the same lateness is kept.
func TestAClientLateOnEveryCheckStillClosesAFrozenServer(t *testing.T) {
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
	h := func() { time.Sleep(900 * time.Millisecond) }
	testWatchTick.Store(&h)
	// A live server, a statement answered 4 s later: kept.
	done := make(chan error, 1)
	go func() { _, err := s.Query(ctx, "HELD"); done <- err }()
	time.AfterFunc(4*time.Second, func() { close(n.release) })
	if err := <-done; err != nil {
		t.Fatalf("a live server's statement under a client late on every check: %v", err)
	}
	n.mu.Lock()
	again := n.logins - logins
	n.mu.Unlock()
	if again != 0 {
		t.Fatalf("the live server's socket was closed: %d logins again", again)
	}
	// A frozen server: closed within the 2 s timeout and two late checks.
	n.freeze()
	t0 := time.Now()
	go func() { _, err := s.Query(ctx, "SELECT 1"); done <- err }()
	select {
	case err := <-done:
		took := time.Since(t0)
		t.Logf("frozen server closed %v after the request, the client late on every check: %v", took, err)
		if err == nil || took > 6*time.Second {
			t.Fatalf("a frozen server closed %v on under a client late on every check: %v", took, err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("a frozen server not closed 10 s on under a client late on every check")
	}
}
