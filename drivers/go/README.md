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

- DSN: `sprig://user:password@host[:port][/database]`, with `tls=off|required` (default `required`), `ca=<PEM file>`, `server_name=`, `token=` (an API key or token; `user` then names the tenant), `application=`, `timeout=` (a duration).
- Each `database/sql` connection is one native connection with one session; `database/sql` pools them. A connection given back inside a transaction is dropped, not reused.
- Values: `int64` (a UINT64 past it as text), `float64`, `time.Time` (UTC) for DATE and DATETIME, `string` for DECIMAL and TIME, `[]byte`, `nil`.
- The protocol layer (`Connect`, `Conn.Session`, `Session.Query`, `Prepare`, `Execute`, `RywToken`, `ReadAfter`) is usable directly: several sessions on one connection.
- Errors from the server are `*sprig.Error` with `Code`, `SQLState`, `Retryable`, `RetryAfterMs` and `Leader`.

## Test

```sh
. /build/drivers-tools/env.sh          # see ../README.md
SPRIG_CONFORMANCE_SERVER=<path to the conformance_server example> go test ./...
```
