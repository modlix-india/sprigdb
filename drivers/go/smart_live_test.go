package sprig

// The smart driver (SE2495) through database/sql on a three-node live
// stack (SPRIG_SMART_LIVE=1, with `stack.sh env` exported plus
// SPRIG_LIVE_PORT, SPRIG_LIVE_BIN and SPRIG_OPS_STACK, as
// crates/sprig-driver/tests/cluster_live.rs):
//
//   - D1: seeded with every node (a non-leader first), 16 connections run
//     50 x (INSERT + SELECT) each and no login or request crosses a
//     node-to-node hop; a readFrom=follower connection reads on a copy. The
//     control: smart=off through the same non-leader seed is forwarded.
//   - D2: 16 connections run bank transfers while the leader's gateway is
//     killed (kill -9), 3 times: every connection has the new leader's
//     answer to the BEGIN of a transfer begun after the kill within the
//     election + 0.3 s (the driver's share; SE2695), the balances add up, no
//     acknowledged transfer is missing. When every connection committed
//     again (the new leader's first commits) is printed, not bounded.
//   - D2 frozen (review18 #3): the same with the leader's gateway stopped
//     (SIGSTOP, `stack.sh pause`) instead of killed, so no reset reaches
//     the driver: every connection has an answer again within
//     max(election, the 2 s liveness timeout) + 0.6 s; the gateway is
//     continued after.

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const smartDB = "smartgj"

func liveVar(t *testing.T, name string) string {
	t.Helper()
	v := os.Getenv(name)
	if v == "" {
		t.Fatalf("%s is not set: run against a live stack", name)
	}
	return v
}

func smartLive(t *testing.T) {
	t.Helper()
	if os.Getenv("SPRIG_SMART_LIVE") != "1" {
		t.Skip("SPRIG_SMART_LIVE isn't 1")
	}
}

func gwNative(t *testing.T, n int) string {
	return liveVar(t, fmt.Sprintf("SPRIG_LIVE_GW%d_NATIVE", n))
}

func liveBase(t *testing.T) int {
	b, err := strconv.Atoi(liveVar(t, "SPRIG_LIVE_PORT"))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func liveDSN(t *testing.T, hosts []string, params string) string {
	u := url.UserPassword(liveVar(t, "SPRIG_LIVE_USER"), liveVar(t, "SPRIG_LIVE_PASSWORD")).String()
	return "sprig://" + u + "@" + strings.Join(hosts, ",") + "/" + smartDB + "?tls=off&timeout=5s" + params
}

// httpGet is a plain GET of path at addr: the body ("" when nothing
// answers).
func httpGet(addr, path string) string {
	c, err := net.DialTimeout("tcp", addr, 3*time.Second)
	if err != nil {
		return ""
	}
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(5 * time.Second))
	fmt.Fprintf(c, "GET %s HTTP/1.0\r\nHost: %s\r\n\r\n", path, addr)
	b, _ := io.ReadAll(c)
	_, body, _ := strings.Cut(string(b), "\r\n\r\n")
	return body
}

// metric sums metric on node n (/metrics at B+90+n) over the label sets
// holding every one of labels. A node that doesn't answer fails the test.
func metric(t *testing.T, n int, name string, labels ...string) float64 {
	addr := fmt.Sprintf("127.0.0.1:%d", liveBase(t)+90+n)
	var body string
	for i := 0; i < 20 && body == ""; i++ {
		if body = httpGet(addr, "/metrics"); body == "" {
			time.Sleep(500 * time.Millisecond)
		}
	}
	if body == "" {
		t.Fatalf("node %d's /metrics at %s doesn't answer", n, addr)
	}
	sum := 0.0
	for _, l := range strings.Split(body, "\n") {
		i := strings.LastIndex(l, " ")
		if i < 0 {
			continue
		}
		k := l[:i]
		if k != name && !strings.HasPrefix(k, name+"{") {
			continue
		}
		all := true
		for _, x := range labels {
			all = all && strings.Contains(k, x)
		}
		if all {
			v, _ := strconv.ParseFloat(l[i+1:], 64)
			sum += v
		}
	}
	return sum
}

func hopCounts(t *testing.T) (logins, conns float64) {
	for n := 1; n <= 3; n++ {
		logins += metric(t, n, "sprig_native_logins_total", `result="forwarded"`)
		conns += metric(t, n, "sprig_node_forwarded_connections_total", `protocol="native"`)
	}
	return
}

func gwOf(t *testing.T, addr string) int {
	for n := 1; n <= 3; n++ {
		if gwNative(t, n) == addr {
			return n
		}
	}
	t.Fatalf("%s is none of the 3 gateways", addr)
	return 0
}

func stackCmd(t *testing.T, args ...string) {
	out, err := exec.Command("bash", append([]string{liveVar(t, "SPRIG_OPS_STACK")}, args...)...).CombinedOutput()
	if err != nil {
		t.Fatalf("stack.sh %v: %v\n%s", args, err, out)
	}
}

// leaderOf is the unit's leader (a Raft id) as node n knows it, 0 when
// none or n doesn't answer.
func leaderOf(t *testing.T, n int, unit uint64) uint64 {
	body := httpGet(fmt.Sprintf("127.0.0.1:%d", liveBase(t)+100*n+1), "/admin/v1/engine/units")
	var v struct {
		Units []struct {
			Unit   uint64 `json:"unit"`
			Leader uint64 `json:"leader"`
		} `json:"units"`
	}
	if json.Unmarshal([]byte(body), &v) != nil {
		return 0
	}
	for _, u := range v.Units {
		if u.Unit == unit {
			return u.Leader
		}
	}
	return 0
}

// raftLeader is the gateway leading the unit as the nodes report it (its
// Raft id is its number), 0 when none answers.
func raftLeader(t *testing.T, unit uint64) int {
	for n := 1; n <= 3; n++ {
		if x := leaderOf(t, n, unit); x >= 1 && x <= 3 {
			return int(x)
		}
	}
	return 0
}

func tenantUnit(t *testing.T) uint64 {
	out, err := exec.Command(liveVar(t, "SPRIG_LIVE_BIN")+"/sprigctl", "--endpoint", liveVar(t, "SPRIG_LIVE_ADMIN"),
		"-o", "json", "tenant", "show", liveVar(t, "SPRIG_LIVE_TENANT")).Output()
	if err != nil {
		t.Fatal(err)
	}
	var v map[string]any
	if err := json.Unmarshal(out, &v); err != nil {
		t.Fatalf("tenant json %s: %v", out, err)
	}
	for _, k := range []string{"tenant_id", "id"} {
		if f, ok := v[k].(float64); ok {
			return uint64(f)
		}
	}
	t.Fatalf("no tenant id in %s", out)
	return 0
}

func allSeeds(t *testing.T) []string { return []string{gwNative(t, 1), gwNative(t, 2), gwNative(t, 3)} }

func smartSetup(t *testing.T, ddl ...string) string {
	t.Helper()
	ctx := context.Background()
	cfg := Config{Addr: strings.Join(allSeeds(t), ","), User: liveVar(t, "SPRIG_LIVE_USER"),
		Password: liveVar(t, "SPRIG_LIVE_PASSWORD"), NoTLS: true, Timeout: 5 * time.Second}
	cl, err := NewCluster(ctx, cfg, DefaultClusterOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	s, err := cl.Session(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range append([]string{"CREATE DATABASE IF NOT EXISTS " + smartDB}, ddl...) {
		if _, err := s.Query(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	t.Logf("layout %+v", cl.Layout())
	return cl.Layout().Leader
}

func rawCluster(t *testing.T, c *sql.Conn) *ClusterSession {
	var cs *ClusterSession
	if err := c.Raw(func(dc any) error {
		cs = dc.(interface{ ClusterSession() *ClusterSession }).ClusterSession()
		return nil
	}); err != nil || cs == nil {
		t.Fatalf("not a smart connection: %v", err)
	}
	return cs
}

func TestSmartD1NoRequestCrossesANodeToNodeHop(t *testing.T) {
	smartLive(t)
	ctx := context.Background()
	leader := smartSetup(t, "DROP TABLE IF EXISTS "+smartDB+".d1", "CREATE TABLE "+smartDB+".d1 (id BIGINT PRIMARY KEY, v VARCHAR(20))")
	l := gwOf(t, leader)
	other := 1
	for other == l {
		other++
	}

	// The control: today's driver (smart=off), one connection through a
	// node that doesn't lead.
	h0, f0 := hopCounts(t)
	old, err := sql.Open("sprig", liveDSN(t, []string{gwNative(t, other)}, "&smart=off&application=go-d1-control"))
	if err != nil {
		t.Fatal(err)
	}
	old.SetMaxOpenConns(1)
	for i := 0; i < 100; i++ {
		if _, err := old.Exec("INSERT INTO d1 VALUES (?, 'old')", int64(i)); err != nil {
			t.Fatal(err)
		}
	}
	old.Close()
	h1, f1 := hopCounts(t)
	fmt.Printf("D1 control (smart=off via gw%d, leader gw%d): logins forwarded %v -> %v, native connections forwarded %v -> %v\n", other, l, h0, h1, f0, f1)
	if h1-h0 < 1 {
		t.Fatal("the control's login wasn't handed on")
	}

	// The smart driver, seeded with the non-leader first.
	seeds := []string{gwNative(t, other)}
	for n := 1; n <= 3; n++ {
		if n != other {
			seeds = append(seeds, gwNative(t, n))
		}
	}
	h0, f0 = hopCounts(t)
	db, err := sql.Open("sprig", liveDSN(t, seeds, "&application=go-d1"))
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(16)
	var wg sync.WaitGroup
	nodes := make([]string, 16)
	for w := 0; w < 16; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			c, err := db.Conn(ctx)
			if err != nil {
				t.Error(err)
				return
			}
			defer c.Close()
			for i := 0; i < 50; i++ {
				id := int64(1000 + w*1000 + i)
				if _, err := c.ExecContext(ctx, "INSERT INTO d1 VALUES (?, 'new')", id); err != nil {
					t.Error(err)
					return
				}
				var v string
				if err := c.QueryRowContext(ctx, "SELECT v FROM d1 WHERE id = ?", id).Scan(&v); err != nil || v != "new" {
					t.Errorf("read %q %v", v, err)
					return
				}
			}
			nodes[w] = rawCluster(t, c).Node()
		}(w)
	}
	wg.Wait()
	for w, n := range nodes {
		if n != leader {
			t.Fatalf("connection %d ran on %s, the leader is %s", w, n, leader)
		}
	}
	// Follower reads: a reader connection on a copy reads a row written
	// just before, through its token.
	w, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.ExecContext(ctx, "INSERT INTO d1 VALUES (99999, 'fresh')"); err != nil {
		t.Fatal(err)
	}
	token := rawCluster(t, w).RywToken()
	w.Close()
	rdb, err := sql.Open("sprig", liveDSN(t, seeds, "&readFrom=follower&application=go-d1-reader"))
	if err != nil {
		t.Fatal(err)
	}
	r, err := rdb.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	rawCluster(t, r).ReadAfter(token)
	var v string
	if err := r.QueryRowContext(ctx, "SELECT v FROM d1 WHERE id = 99999").Scan(&v); err != nil || v != "fresh" {
		t.Fatalf("reader read %q %v", v, err)
	}
	rn := rawCluster(t, r).Node()
	t.Logf("reader connection on %s (leader %s)", rn, leader)
	if rn == leader {
		t.Fatal("the reader reads on the leader")
	}
	if _, err := r.ExecContext(ctx, "INSERT INTO d1 VALUES (99998, 'no')"); err == nil {
		t.Fatal("a reader connection wrote")
	}
	r.Close()
	t.Logf("sockets: %+v", sockStatus(db))
	rdb.Close()
	db.Close()
	h1, f1 = hopCounts(t)
	t.Logf("D1 smart driver (seeds %v): logins forwarded %v -> %v, native connections forwarded %v -> %v", seeds, h0, h1, f0, f1)
	if h1 != h0 || f1 != f0 {
		t.Fatal("D1: a hop")
	}
	fmt.Printf("D1 PASS: smart driver logins forwarded +%v, native connections forwarded +%v\n", h1-h0, f1-f0)
}

// sockStatus lists a smart sql.DB's sockets through a connection.
func sockStatus(db *sql.DB) []SocketStatus {
	c, err := db.Conn(context.Background())
	if err != nil {
		return nil
	}
	defer c.Close()
	var out []SocketStatus
	_ = c.Raw(func(dc any) error {
		if cs := dc.(interface{ ClusterSession() *ClusterSession }).ClusterSession(); cs != nil {
			out = cs.cluster.Sockets()
		}
		return nil
	})
	return out
}

type bankWorker struct {
	mu      sync.Mutex
	acked   []int64
	commits []time.Time
	starts  []time.Time // when each acknowledged transfer began
	// When each transfer whose BEGIN was answered began, and the answer.
	answers [][2]time.Time
	errs    []string
}

func transfer(ctx context.Context, c *sql.Conn, uid, a, b, x int64, answered *time.Time) error {
	lo, hi, dlo, dhi := a, b, -x, x
	if a > b {
		lo, hi, dlo, dhi = b, a, x, -x
	}
	tx, err := c.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	*answered = time.Now()
	for _, q := range []struct {
		sql  string
		args []any
	}{
		{"UPDATE bank SET bal = bal + ? WHERE id = ?", []any{dlo, lo}},
		{"UPDATE bank SET bal = bal + ? WHERE id = ?", []any{dhi, hi}},
		{"INSERT INTO ledger VALUES (?)", []any{uid}},
	} {
		if _, err := tx.ExecContext(ctx, q.sql, q.args...); err != nil {
			_ = tx.Rollback()
			return err
		}
	}
	return tx.Commit()
}

func bankLoop(ctx context.Context, c *sql.Conn, w int64, stop *atomic.Bool, rec *bankWorker) {
	seq := int64(0)
	r := uint64(0x9E3779B97F4A7C15) ^ uint64(w+1)
	for !stop.Load() {
		r ^= r << 13
		r ^= r >> 7
		r ^= r << 17
		a, b := int64(r%100)+1, int64((r>>20)%100)+1
		if a == b {
			continue
		}
		seq++
		uid := w*100_000_000 + seq
		began := time.Now()
		var answered time.Time
		err := transfer(ctx, c, uid, a, b, 1+int64(r%7), &answered)
		rec.mu.Lock()
		if !answered.IsZero() {
			rec.answers = append(rec.answers, [2]time.Time{began, answered})
		}
		if err == nil {
			rec.acked = append(rec.acked, uid)
			rec.commits = append(rec.commits, time.Now())
			rec.starts = append(rec.starts, began)
		} else if len(rec.errs) < 3 {
			rec.errs = append(rec.errs, fmt.Sprintf("%s %v", time.Now().Format("15:04:05.000"), err))
		}
		rec.mu.Unlock()
	}
}

func TestSmartD2ConnectionsServeAgainAfterALeaderKill(t *testing.T) { smartD2(t, false) }

// TestSmartD2Frozen: D2 with the leader's gateway frozen (SIGSTOP).
func TestSmartD2Frozen(t *testing.T) { smartD2(t, true) }

func smartD2(t *testing.T, frozen bool) {
	smartLive(t)
	how := "killed"
	if frozen {
		how = "froze"
	}
	ctx := context.Background()
	unit := tenantUnit(t)
	rows := make([]string, 100)
	for i := range rows {
		rows[i] = fmt.Sprintf("(%d, 1000)", i+1)
	}
	smartSetup(t, "DROP TABLE IF EXISTS "+smartDB+".bank", "DROP TABLE IF EXISTS "+smartDB+".ledger",
		"CREATE TABLE "+smartDB+".bank (id INT PRIMARY KEY, bal BIGINT NOT NULL)",
		"CREATE TABLE "+smartDB+".ledger (id BIGINT PRIMARY KEY)",
		"INSERT INTO "+smartDB+".bank VALUES "+strings.Join(rows, ","))
	db, err := sql.Open("sprig", liveDSN(t, allSeeds(t), "&application=go-d2"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(17)
	db.SetMaxIdleConns(17)
	var report []string
	for round := 1; round <= 3; round++ {
		// The 16 connections, all on one node: after a restart or a freeze
		// the node that came back may take its preferred leadership back
		// while they open (a leader move, not a failure), so they open
		// again then (as cluster_live.rs does; SE2695).
		conns := make([]*sql.Conn, 16)
		leader := ""
		for attempt := 1; ; attempt++ {
			leader = ""
			split := ""
			for i := range conns {
				if conns[i], err = db.Conn(ctx); err != nil {
					t.Fatal(err)
				}
				if _, err := conns[i].ExecContext(ctx, "SELECT 1"); err != nil {
					t.Fatal(err)
				}
				n := rawCluster(t, conns[i]).Node()
				if leader == "" {
					leader = n
				} else if n != leader {
					split = n
				}
			}
			if split == "" {
				break
			}
			t.Logf("round %d: connections opened on %s and %s (a leader move); again (%d)", round, leader, split, attempt)
			if attempt >= 10 {
				t.Fatalf("round %d: the leader kept moving", round)
			}
			for _, c := range conns {
				c.Close()
			}
			time.Sleep(2 * time.Second)
		}
		l := gwOf(t, leader)
		var stop atomic.Bool
		recs := make([]*bankWorker, 16)
		var wg sync.WaitGroup
		for i := range recs {
			recs[i] = &bankWorker{}
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				bankLoop(ctx, conns[i], int64(i+round*100), &stop, recs[i])
			}(i)
		}
		time.Sleep(3 * time.Second)
		// Kill the unit's leader now (it may have moved since the
		// connections opened: a restarted node takes its preferred
		// leadership back).
		if now := raftLeader(t, unit); now != 0 && now != l {
			t.Logf("round %d: the leader moved from gw%d to gw%d since the connections opened", round, l, now)
			l = now
		}
		if frozen {
			stackCmd(t, "pause", fmt.Sprintf("gw%d", l))
			// A failed round mustn't leave the gateway stopped.
			stack, gw := liveVar(t, "SPRIG_OPS_STACK"), fmt.Sprintf("gw%d", l)
			t.Cleanup(func() { _ = exec.Command("bash", stack, "cont", gw).Run() })
		} else {
			stackCmd(t, "kill", fmt.Sprintf("gw%d", l))
		}
		killed := time.Now()
		var elected time.Duration
		for time.Since(killed) < 10*time.Second && elected == 0 {
			for n := 1; n <= 3; n++ {
				if n == l {
					continue
				}
				if x := leaderOf(t, n, unit); x != 0 && x != uint64(l) && elected == 0 {
					elected = time.Since(killed)
				}
			}
			time.Sleep(20 * time.Millisecond)
		}
		// Today's driver's path: connect again to the same address.
		_, oldErr := Connect(ctx, Config{Addr: leader, User: liveVar(t, "SPRIG_LIVE_USER"), Password: liveVar(t, "SPRIG_LIVE_PASSWORD"), NoTLS: true, Timeout: 2 * time.Second})
		t.Logf("round %d: today's driver through the %s gateway's address: %v", round, how, oldErr)
		time.Sleep(8 * time.Second)
		stop.Store(true)
		wg.Wait()
		var back, answer time.Duration
		var acked []int64
		for i, r := range recs {
			took := time.Duration(1 << 62)
			// Back: the first transfer begun after the kill commits (an
			// answer already on its way at the kill doesn't count).
			for k, c := range r.commits {
				if r.starts[k].After(killed) {
					took = c.Sub(killed)
					break
				}
			}
			back = max(back, took)
			// Answered: the new leader answers the BEGIN of the first
			// transfer begun after the kill (SE2695).
			ans := time.Duration(1 << 62)
			for _, x := range r.answers {
				if x[0].After(killed) {
					ans = x[1].Sub(killed)
					break
				}
			}
			answer = max(answer, ans)
			acked = append(acked, r.acked...)
			t.Logf("round %d worker %d: %d commits, answered after %v, back after %v, first errors %v", round, i, len(r.acked), ans, took, r.errs)
		}
		// Killed: the driver's share is what follows the election until
		// every connection has the new leader's answer (SE2695). Frozen:
		// nothing tells the driver, so its share starts when the liveness
		// check may close the socket, or at the election if that is later.
		// The first commits after it are the server's (commit share), not
		// bounded.
		from, bound := elected, 300*time.Millisecond
		if frozen {
			from, bound = max(elected, DefaultLivenessTimeout), 600*time.Millisecond
		}
		share := max(answer-from, 0)
		line := fmt.Sprintf("D2 round %d: %s gw%d; new leader named after %v; every connection answered after %v (driver share %v), committing again after %v (commit share %v); %d acknowledged",
			round, how, l, elected, answer, share, back, back-from, len(acked))
		if frozen {
			line = "frozen " + line
		}
		t.Log(line)
		// Nothing acknowledged is lost, and the money adds up.
		var sum int64
		if err := db.QueryRowContext(ctx, "SELECT CAST(SUM(bal) AS SIGNED) FROM bank").Scan(&sum); err != nil || sum != 100_000 {
			t.Fatalf("round %d: the balances add up to %d (%v)", round, sum, err)
		}
		present := map[int64]bool{}
		for i := 0; i < len(acked); i += 500 {
			chunk := acked[i:min(i+500, len(acked))]
			ids := make([]string, len(chunk))
			for j, u := range chunk {
				ids[j] = strconv.FormatInt(u, 10)
			}
			rs, err := db.QueryContext(ctx, "SELECT id FROM ledger WHERE id IN ("+strings.Join(ids, ",")+")")
			if err != nil {
				t.Fatal(err)
			}
			for rs.Next() {
				var id int64
				_ = rs.Scan(&id)
				present[id] = true
			}
			rs.Close()
		}
		missing := 0
		for _, u := range acked {
			if !present[u] {
				missing++
			}
		}
		line += fmt.Sprintf(", %d missing", missing)
		fmt.Println(line)
		report = append(report, line)
		if missing != 0 {
			t.Fatalf("round %d: %d acknowledged writes lost", round, missing)
		}
		if elected == 0 {
			t.Fatalf("round %d: no new leader named within 10 s", round)
		}
		if share > bound {
			t.Errorf("round %d: D2 driver share %v over %v (%s)", round, share, bound, how)
		}
		for _, c := range conns {
			c.Close()
		}
		if frozen {
			stackCmd(t, "cont", fmt.Sprintf("gw%d", l))
		} else {
			stackCmd(t, "start", fmt.Sprintf("gw%d", l))
		}
		deadline := time.Now().Add(120 * time.Second)
		for leaderOf(t, l, unit) == 0 {
			if time.Now().After(deadline) {
				t.Fatalf("gw%d didn't rejoin", l)
			}
			time.Sleep(500 * time.Millisecond)
		}
		time.Sleep(5 * time.Second)
	}
	for _, l := range report {
		t.Log(l)
	}
}
