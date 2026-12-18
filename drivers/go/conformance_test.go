package sprig

// The conformance suite (drivers/conformance) for this driver: each
// recorded case runs against the replay server (SPRIG_CONFORMANCE_SERVER,
// the conformance_server example's binary), which checks the frames this
// driver sends; the results must equal the recorded ones.

import (
	"bufio"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"
)

type caseFile struct {
	Name  string `json:"name"`
	Login struct {
		User     string `json:"user"`
		Password string `json:"password"`
		// Redirect: the login asks for redirects (SE2497); the case's
		// first step is "login".
		Redirect bool `json:"redirect"`
	} `json:"login"`
	Steps   []map[string]any `json:"steps"`
	Results []any            `json:"results"`
	Frames  []any            `json:"frames"`
}

func param(p map[string]any) any {
	v, _ := p["value"].(string)
	switch p["type"] {
	case "null":
		return nil
	case "int":
		n, _ := strconv.ParseInt(v, 10, 64)
		return n
	case "uint":
		n, _ := strconv.ParseUint(v, 10, 64)
		return n
	case "f64":
		f, _ := strconv.ParseFloat(v, 64)
		return f
	case "text":
		return v
	case "bytes":
		b, _ := hex.DecodeString(strings.TrimPrefix(v, "0x"))
		return b
	}
	panic("no parameter type " + v)
}

func resultJSON(r Result) map[string]any {
	cols := make([]any, len(r.Columns))
	for i, c := range r.Columns {
		cols[i] = map[string]any{"name": c.Name, "type": c.Type.String(), "sql_type": c.SQLType}
	}
	rows := make([]any, len(r.Rows))
	for i, row := range r.Rows {
		vals := make([]any, len(row))
		for j, v := range row {
			vals[j] = Canonical(v, r.Columns[j])
		}
		rows[i] = vals
	}
	return map[string]any{
		"columns": cols, "rows": rows, "affected_rows": r.AffectedRows, "last_insert_id": r.LastInsertID,
		"warnings": r.Warnings, "in_transaction": r.InTransaction, "truncated": r.Truncated, "committed": r.CommitTs > 0,
	}
}

func errorJSON(err error) map[string]any {
	var e *Error
	if errors.As(err, &e) {
		m := map[string]any{"code": e.Code, "sqlstate": e.SQLState, "message": e.Message, "retryable": e.Retryable}
		if e.Leader != "" {
			m["leader"] = e.Leader
		}
		return map[string]any{"error": m}
	}
	var c *ErrClosed
	if errors.As(err, &c) && c.Reason != nil {
		return errorJSON(c.Reason)
	}
	return map[string]any{"error": map[string]any{"driver": err.Error()}}
}

func runSteps(ctx context.Context, c *Conn, steps []map[string]any) []any {
	sessions := map[string]*Session{}
	stmts := map[string]*Statement{}
	var out []any
	for _, s := range steps {
		name, _ := s["session"].(string)
		if name == "" {
			name = "a"
		}
		sqlText, _ := s["sql"].(string)
		stName, _ := s["statement"].(string)
		if stName == "" {
			stName = "s"
		}
		var args []any
		if ps, ok := s["params"].([]any); ok {
			for _, p := range ps {
				args = append(args, param(p.(map[string]any)))
			}
		}
		sess := sessions[name]
		var got any
		switch s["op"] {
		case "login":
			got = map[string]any{"ok": true}
		case "layout":
			l, err := c.Layout(ctx)
			switch {
			case err != nil:
				got = errorJSON(err)
			case l == nil:
				got = map[string]any{"layout": nil}
			default:
				units := []any{}
				for _, u := range l.Units {
					units = append(units, map[string]any{"unit": u.Unit, "leader": u.Leader,
						"voters": append([]string{}, u.Voters...), "learners": append([]string{}, u.Learners...)})
				}
				got = map[string]any{"layout": map[string]any{"node": l.Node, "units": units}}
			}
		case "open":
			db, _ := s["database"].(string)
			ns, err := c.Session(ctx, db)
			if err != nil {
				got = errorJSON(err)
			} else {
				sessions[name] = ns
				got = map[string]any{"ok": true}
			}
		case "close":
			delete(sessions, name)
			if err := sess.Close(ctx); err != nil {
				got = errorJSON(err)
			} else {
				got = map[string]any{"ok": true}
			}
		case "limits":
			n, _ := s["max_rows"].(float64)
			b, _ := s["max_bytes"].(float64)
			sess.MaxRows, sess.MaxBytes = uint64(n), uint64(b)
			got = map[string]any{"ok": true}
		case "query", "query_params":
			r, err := sess.Query(ctx, sqlText, args...)
			if err != nil {
				got = errorJSON(err)
			} else {
				got = resultJSON(r)
			}
		case "prepare":
			st, err := sess.Prepare(ctx, sqlText)
			if err != nil {
				got = errorJSON(err)
			} else {
				stmts[stName] = st
				names := make([]any, len(st.Columns))
				for i, col := range st.Columns {
					names[i] = col.Name
				}
				got = map[string]any{"params": len(st.Params), "columns": names}
			}
		case "execute":
			r, err := sess.Execute(ctx, stmts[stName], args...)
			if err != nil {
				got = errorJSON(err)
			} else {
				got = resultJSON(r)
			}
		case "close_statement":
			st := stmts[stName]
			delete(stmts, stName)
			if err := sess.CloseStatement(ctx, st); err != nil {
				got = errorJSON(err)
			} else {
				got = map[string]any{"ok": true}
			}
		default:
			panic("no step " + s["op"].(string))
		}
		out = append(out, got)
	}
	if len(sessions) != 0 {
		panic("a case closes its sessions")
	}
	return out
}

// normalize round-trips through JSON so numbers compare as the case's do.
func normalize(v any) any {
	b, _ := json.Marshal(v)
	var out any
	_ = json.Unmarshal(b, &out)
	return out
}

func TestConformance(t *testing.T) {
	server := os.Getenv("SPRIG_CONFORMANCE_SERVER")
	if server == "" {
		t.Skip("SPRIG_CONFORMANCE_SERVER isn't set")
	}
	files, _ := filepath.Glob("../conformance/cases/*.json")
	sort.Strings(files)
	ran := 0
	for _, f := range files {
		raw, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		var c caseFile
		if err := json.Unmarshal(raw, &c); err != nil {
			t.Fatal(err)
		}
		if len(c.Frames) == 0 {
			continue
		}
		ran++
		t.Run(c.Name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, server, f)
			stdout, _ := cmd.StdoutPipe()
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			sc := bufio.NewScanner(stdout)
			sc.Scan()
			addr, ok := strings.CutPrefix(sc.Text(), "listening ")
			if !ok {
				t.Fatalf("the replay server said %q", sc.Text())
			}
			cfg := Config{Addr: addr, User: c.Login.User, Password: c.Login.Password, NoTLS: true}
			if c.Login.Redirect {
				cfg.Attributes = map[string]string{"sprig_redirect": "1"}
			}
			var results []any
			conn, err := Connect(ctx, cfg)
			switch {
			case err != nil && c.Login.Redirect:
				// A refused login: the login step's result.
				results = []any{errorJSON(err)}
			case err != nil:
				t.Fatal(err)
			default:
				// No deadline on the steps: a deadline travels as Request.deadline_ms.
				results = runSteps(context.Background(), conn, c.Steps)
				conn.Close()
			}
			var rest []string
			for sc.Scan() {
				rest = append(rest, sc.Text())
			}
			if err := cmd.Wait(); err != nil {
				t.Fatalf("the replay server: %v\n%s", err, strings.Join(rest, "\n"))
			}
			if len(results) != len(c.Results) {
				t.Fatalf("%d results, the case has %d", len(results), len(c.Results))
			}
			for i := range results {
				if got := normalize(results[i]); !reflect.DeepEqual(got, c.Results[i]) {
					t.Errorf("step %d %v:\n got  %v\n want %v", i, c.Steps[i], got, c.Results[i])
				}
			}
		})
	}
	if ran == 0 {
		t.Fatal("no recorded cases")
	}
}
