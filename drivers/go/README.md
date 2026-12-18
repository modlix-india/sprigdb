# SprigDB driver for Go

A pure-Go `database/sql` driver for SprigDB's native protocol (port 54726): no cgo, no dependencies outside the standard library.

```go
import (
	"database/sql"
	_ "github.com/modlix-india/sprigdb/drivers/go"
)

db, err := sql.Open("sprig", "sprig://acme.app:secret@db.example.com:54726/shop")
var name string
err = db.QueryRow("SELECT name FROM customers WHERE id = ?", 42).Scan(&name)
```

- DSN: `sprig://user:password@host[:port][,host[:port]...][/database]`, with `tls=off|required` (default `required`), `ca=<PEM file>`, `server_name=`, `token=` (an API key or token; `user` then names the tenant), `application=`, `timeout=` (a duration).
- **The smart driver (default).** The hosts are seeds: the driver logs in through any that answers, asks where the tenant's data is served, and connects there itself (no hop between nodes). Each `database/sql` connection is a channel on one of a few sockets per node that the `sql.DB` keeps (16 connections per socket, at most 4 sockets per node), so a pool of 200 is 200 cheap channels. After a node failure or a leader move, a connection reopens on the new leader at its next call; a statement the server answered as retryable is run again outside a transaction; a statement whose socket broke while it waited returns its error (it may or may not have run); a transaction lost with its node refuses every statement until `ROLLBACK` (`sprig.IsTransactionLost`). `driver.ErrBadConn` only when a statement certainly wasn't sent. Variables set with `SET` and temporary tables don't survive a reopen, as with a MySQL reconnect.
  - `readFrom=follower|nearest` (and `maxLagMs=`): every connection of that `sql.DB` is a read-only reader on a copy of the tenant's data;
  - `maxSocketsPerNode=` (4), `sessionsPerSocket=` (16), `failoverTimeout=` (10s), `retries=` (3; 0: none);
  - `livenessTimeout=` (2s; 0: off): a socket that answers nothing, not even a ping, for this long while a statement waits is closed and the connections on it reopen elsewhere, so a frozen node or a network cut is left within it instead of after the kernel's TCP timeout (with or without `smart=off`); `Config.LivenessTimeout` in the protocol layer;
  - `smart=off`: one native connection with one session per `database/sql` connection, to the first host (the driver before SE2495).
- A connection given back inside a transaction is dropped, not reused.
- Values: `int64` (a UINT64 past it as text), `float64`, `time.Time` (UTC) for DATE and DATETIME, `string` for DECIMAL and TIME, `[]byte`, `nil`.
- The protocol layer (`Connect`, `Conn.Session`, `Conn.Layout`, `Session.Query`, `Prepare`, `Execute`, `RywToken`, `ReadAfter`) and the smart driver's (`NewCluster`, `Cluster.Session`, `Cluster.Reader`, `ClusterSession`) are usable directly; through `database/sql`, `sql.Conn.Raw` gives the connection's `ClusterSession()`.
- Errors from the server are `*sprig.Error` with `Code`, `SQLState`, `Retryable`, `RetryAfterMs` and `Leader`.

## Test

```sh
. /build/drivers-tools/env.sh          # see ../README.md
SPRIG_CONFORMANCE_SERVER=<path to the conformance_server example> go test ./...
```

Live checks against a `tools/live/stack.sh up 3` stack with `stack.sh env` exported: `TestLive` (the smoke; `SPRIG_LIVE_DSN_PARAMS=&smart=off` for the plain driver), `SPRIG_SMART_LIVE=1` for `TestSmartD1` and `TestSmartD2` (no hop between nodes; failover after `kill -9` of the leader), and `SPRIG_BENCH=1` for `TestBench` (throughput through `database/sql`).
