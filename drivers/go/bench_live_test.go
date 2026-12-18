package sprig

// A throughput run through database/sql, for the smart driver's A/B
// against smart=off (SPRIG_BENCH=1):
//
//	BENCH_DSN=sprig://... BENCH_WORKLOAD=point|update BENCH_THREADS=64 BENCH_SECONDS=20 BENCH_WARMUP=3
//	BENCH_SETUP=1 (instead: create natbench.bench with BENCH_ROWS rows)
//
// Each of BENCH_THREADS goroutines holds its own connection and prepared
// statement: point = SELECT v FROM bench WHERE id = ?, update = UPDATE
// bench SET n = n + 1 WHERE id = ? (autocommit), keys at random. Prints
// "BENCH ops_per_s=<n>".

import (
	"context"
	"database/sql"
	"fmt"
	"math/rand/v2"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func benchEnv(name string, dflt int) int {
	if v, err := strconv.Atoi(os.Getenv(name)); err == nil {
		return v
	}
	return dflt
}

func TestBench(t *testing.T) {
	if os.Getenv("SPRIG_BENCH") != "1" {
		t.Skip("SPRIG_BENCH isn't 1")
	}
	db, err := sql.Open("sprig", os.Getenv("BENCH_DSN"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	rows := benchEnv("BENCH_ROWS", 100000)
	if os.Getenv("BENCH_SETUP") == "1" {
		db.SetMaxOpenConns(1)
		for _, q := range []string{"CREATE DATABASE IF NOT EXISTS natbench", "DROP TABLE IF EXISTS natbench.bench",
			"CREATE TABLE natbench.bench (id BIGINT PRIMARY KEY, v VARCHAR(32) NOT NULL, n BIGINT NOT NULL)"} {
			if _, err := db.Exec(q); err != nil {
				t.Fatalf("%s: %v", q, err)
			}
		}
		for i := 0; i < rows; i += 1000 {
			vals := make([]string, 0, 1000)
			for k := i; k < min(i+1000, rows); k++ {
				vals = append(vals, fmt.Sprintf("(%d, 'v%d', 0)", k, k))
			}
			if _, err := db.Exec("INSERT INTO natbench.bench VALUES " + strings.Join(vals, ",")); err != nil {
				t.Fatal(err)
			}
		}
		fmt.Printf("BENCH setup %d rows\n", rows)
		c, err := db.Conn(ctx)
		if err == nil {
			_ = c.Raw(func(dc any) error {
				if cs := dc.(*sqlConn).ClusterSession(); cs != nil {
					fmt.Printf("BENCH leader=%s\n", cs.cluster.Layout().Leader)
				}
				return nil
			})
			c.Close()
		}
		return
	}
	threads := benchEnv("BENCH_THREADS", 64)
	secs := benchEnv("BENCH_SECONDS", 20)
	warm := benchEnv("BENCH_WARMUP", 3)
	q := "SELECT v FROM bench WHERE id = ?"
	if os.Getenv("BENCH_WORKLOAD") == "update" {
		q = "UPDATE bench SET n = n + 1 WHERE id = ?"
	}
	db.SetMaxOpenConns(threads)
	db.SetMaxIdleConns(threads)
	var counting atomic.Bool
	var stop atomic.Bool
	var ops atomic.Int64
	var wg sync.WaitGroup
	ready := make(chan struct{})
	var opened sync.WaitGroup
	for i := 0; i < threads; i++ {
		wg.Add(1)
		opened.Add(1)
		go func(i int) {
			defer wg.Done()
			c, err := db.Conn(ctx)
			if err != nil {
				t.Error(err)
				opened.Done()
				return
			}
			defer c.Close()
			st, err := c.PrepareContext(ctx, q)
			if err != nil {
				t.Error(err)
				opened.Done()
				return
			}
			defer st.Close()
			opened.Done()
			<-ready
			r := rand.New(rand.NewPCG(uint64(i), 7))
			var v string
			for !stop.Load() {
				k := r.IntN(rows)
				if q[0] == 'S' {
					err = st.QueryRowContext(ctx, k).Scan(&v)
				} else {
					_, err = st.ExecContext(ctx, k)
				}
				if err != nil {
					t.Error(err)
					return
				}
				if counting.Load() {
					ops.Add(1)
				}
			}
		}(i)
	}
	opened.Wait()
	close(ready)
	time.Sleep(time.Duration(warm) * time.Second)
	counting.Store(true)
	start := time.Now()
	time.Sleep(time.Duration(secs) * time.Second)
	n := ops.Load()
	el := time.Since(start)
	stop.Store(true)
	wg.Wait()
	fmt.Printf("BENCH ops_per_s=%.0f ops=%d threads=%d workload=%s\n", float64(n)/el.Seconds(), n, threads, os.Getenv("BENCH_WORKLOAD"))
}
