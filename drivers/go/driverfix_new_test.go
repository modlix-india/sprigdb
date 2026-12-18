package sprig

// Options added by driverfix (review18): no fail-first, they didn't exist.

import (
	"testing"
	"time"
)

func TestDSNRetriesAndLivenessTimeout(t *testing.T) {
	d, err := ParseDSNFull("sprig://u:p@h1/db?retries=0&livenessTimeout=0")
	if err != nil {
		t.Fatal(err)
	}
	if d.Options.Retries >= 0 || d.Config.LivenessTimeout >= 0 {
		t.Fatalf("retries=0 / livenessTimeout=0 mean none / off: %+v %v", d.Options, d.Config.LivenessTimeout)
	}
	d, err = ParseDSNFull("sprig://u:p@h1/db?retries=5&livenessTimeout=750ms")
	if err != nil || d.Options.Retries != 5 || d.Config.LivenessTimeout != 750*time.Millisecond {
		t.Fatalf("%+v %v %v", d.Options, d.Config.LivenessTimeout, err)
	}
	for _, bad := range []string{"retries=-1", "retries=x", "livenessTimeout=-1s", "livenessTimeout=soon"} {
		if _, err := ParseDSNFull("sprig://u:p@h1/db?" + bad); err == nil {
			t.Errorf("%s passed", bad)
		}
	}
	if d, _ := ParseDSNFull("sprig://u:p@h1/db"); d.Config.LivenessTimeout != 0 || d.Options.Retries != 3 {
		t.Fatalf("defaults %+v %v", d.Options, d.Config.LivenessTimeout)
	}
}

// A liveness timeout below the default closes a silent socket sooner; off
// leaves it.
func TestLivenessTimeoutOffLeavesASilentSocket(t *testing.T) {
	n := newMockNode(t)
	cfg := testCfg(n.addr)
	cfg.LivenessTimeout = -1
	c, err := Connect(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	s, err := c.Session(t.Context(), "")
	if err != nil {
		t.Fatal(err)
	}
	n.freeze()
	done := make(chan error, 1)
	go func() { _, err := s.Query(t.Context(), "SELECT 1"); done <- err }()
	select {
	case err := <-done:
		t.Fatalf("liveness off, yet the query ended: %v", err)
	case <-time.After(2500 * time.Millisecond):
	}
	if c.Closed() || c.silentClosed() {
		t.Fatal("closed with the liveness check off")
	}
	cfg.LivenessTimeout = 400 * time.Millisecond
	n2 := newMockNode(t)
	cfg.Addr = n2.addr
	c2, err := Connect(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	s2, err := c2.Session(t.Context(), "")
	if err != nil {
		t.Fatal(err)
	}
	n2.freeze()
	start := time.Now()
	_, err = s2.Query(t.Context(), "SELECT 1")
	if err == nil || !c2.silentClosed() || time.Since(start) > time.Second {
		t.Fatalf("400 ms liveness: %v after %v (silent %v)", err, time.Since(start), c2.silentClosed())
	}
}
