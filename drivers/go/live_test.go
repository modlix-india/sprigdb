package sprig

import (
	"database/sql"
	"net/url"
	"os"
	"testing"
)

// A smoke test against a live stack (SPRIG_LIVE_GW1_NATIVE, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD;
// SPRIG_LIVE_DSN_PARAMS is appended to the DSN, e.g. &smart=off).
func TestLive(t *testing.T) {
	addr := os.Getenv("SPRIG_LIVE_GW1_NATIVE")
	if addr == "" {
		t.Skip("no live stack")
	}
	dsn := "sprig://" + url.UserPassword(os.Getenv("SPRIG_LIVE_USER"), os.Getenv("SPRIG_LIVE_PASSWORD")).String() + "@" + addr + "/?tls=off&application=go-live" + os.Getenv("SPRIG_LIVE_DSN_PARAMS")
	db, err := sql.Open("sprig", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(4)
	must := func(_ sql.Result, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(db.Exec("CREATE DATABASE IF NOT EXISTS drv_go"))
	must(db.Exec("CREATE TABLE IF NOT EXISTS drv_go.t (id BIGINT PRIMARY KEY, v VARCHAR(20), d DECIMAL(10,2))"))
	must(db.Exec("DELETE FROM drv_go.t"))
	r, err := db.Exec("INSERT INTO drv_go.t VALUES (?, ?, ?)", int64(1), "a", "1.50")
	if err != nil {
		t.Fatal(err)
	}
	if n, _ := r.RowsAffected(); n != 1 {
		t.Fatalf("affected %d", n)
	}
	var v, d string
	if err := db.QueryRow("SELECT v, d FROM drv_go.t WHERE id = ?", 1).Scan(&v, &d); err != nil || v != "a" || d != "1.50" {
		t.Fatalf("read %q %q %v", v, d, err)
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec("INSERT INTO drv_go.t (id, v) VALUES (2, 'b')"); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	var n int64
	if err := db.QueryRow("SELECT COUNT(*) FROM drv_go.t").Scan(&n); err != nil || n != 1 {
		t.Fatalf("count %d %v", n, err)
	}
	st, err := db.Prepare("SELECT ? + 1")
	if err != nil {
		t.Fatal(err)
	}
	for i := int64(0); i < 20; i++ {
		var got int64
		if err := st.QueryRow(i).Scan(&got); err != nil || got != i+1 {
			t.Fatalf("prepared %d: %d %v", i, got, err)
		}
	}
	st.Close()
	if _, err := db.Exec("SELECT * FROM drv_go.no_such_table"); err == nil {
		t.Fatal("no error for a missing table")
	} else if e, ok := err.(*Error); !ok || e.Code != 1146 {
		t.Fatalf("error %v", err)
	}
	must(db.Exec("DROP DATABASE drv_go"))
}
