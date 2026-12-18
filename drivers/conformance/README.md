# Driver conformance suite

Every SprigDB driver runs these cases. A case is a short script of driver calls (open a session, run a query, prepare, execute, close), recorded once against a live SprigDB through the Rust driver: the frames each side sent, and what each call returned. A driver conforms when, given the recorded server answers, it sends the same requests and returns the same results.

The protocol itself is described in [the native protocol reference](../../docs/connect/native-protocol.md). Drivers are written from that page and from these cases only.

## Files

- `cases/*.json`: one case per file, run in name order.
- The replay server: `cargo run -p sprig-driver --example conformance_server -- cases/<case>.json [port]`. It prints `listening <address>`, serves one connection, then prints `PASS <case>`, or `MISMATCH ...` lines and `FAIL <case>`, and exits 0 or 1.
- The Rust driver's own run: `cargo test -p sprig-driver --test conformance`.
- Recording again, against a live stack with tenant `acme` and password `sprig-dev-app`: `cargo test -p sprig-driver --test conformance -- --ignored record`. Record only when the protocol or the server's answers change, and review the diff. `SPRIG_CONFORMANCE_RECORD=04-layout` records only the named cases: `04-layout` on a one-gateway stack, `05-redirect` on a three-gateway stack (recorded through the first gateway whose login is redirected).

## A case

```json
{
  "name": "02-statements",
  "about": "What it covers.",
  "login": {"user": "acme.app", "password": "sprig-dev-app"},
  "steps":   [{"op": "open", "session": "a"}, ...],
  "results": [{"ok": true}, ...],
  "frames":  [{"dir": ">", "kind": "Hello", "channel": 0, "request": 1, "last": false, "body": "0801..."}, ...]
}
```

- `login`: a password login (SCRAM-SHA-256) as `user`, with TLS off and no compression asked for. With `"redirect": true` the driver's `Hello` carries the attribute `sprig_redirect = 1` (the smart driver's login, SE2497), and the replay checks that it does.
- `steps[i]` and `results[i]`: a call and what it returned.
- `frames`: every frame in the order the recording saw it; the optional kind 128 is written `Layout`. `dir` is `>` for the client's frames and `<` for the server's. `body` is the frame body in hex: protobuf for control frames, row format v1 for `RowBatch`.

## Steps

Run the steps in order, waiting for each to finish. `session` names a session (a channel); `statement` names a prepared statement.

| `op` | The call | Result |
|---|---|---|
| `open` | Open a session, in `database` when given | `{"ok": true}` or an error |
| `close` | Close the session | `{"ok": true}` or an error |
| `limits` | Set the session's `max_rows` and `max_bytes` for its later requests (0: the server's default) | `{"ok": true}` |
| `query` | Run `sql` | a result or an error |
| `query_params` | Run `sql` with `params` bound to its `?` | a result or an error |
| `prepare` | Prepare `sql` as `statement` | `{"params": n, "columns": [names]}` or an error |
| `execute` | Run `statement` with `params` | a result or an error |
| `close_statement` | Drop `statement` | `{"ok": true}` or an error |
| `layout` | Ask where the tenant is served (a `layout` request on channel 0, answered by frame kind 128) | `{"layout": {"node": "...", "units": [{"unit": n, "leader": "...", "voters": [...], "learners": [...]}]}}`, or `{"layout": null}` when the server answers with an error |
| `login` | The login's outcome (first step of a `redirect` case) | `{"ok": true}`, or the refusal; a refused login has no other step |

A case closes every session it opened with `close` steps.

**Parameters** are `{"type": ..., "value": "..."}`, with the value as text: `int` (a signed 64-bit integer, sent as INT64), `uint` (UINT64), `f64` (FLOAT64), `text` (STRING), `bytes` (`0x` and hex; BYTES), `null` (no value; sent typed STRING).

**A result**:

```json
{"columns": [{"name": "v", "type": "String", "sql_type": "varchar"}],
 "rows": [["a"]],
 "affected_rows": 0, "last_insert_id": 0, "warnings": 0,
 "in_transaction": false, "truncated": false, "committed": false}
```

- `type` is the column's wire type, as the Rust driver names it (`Int64`, `UInt64`, `Decimal`, `String`, `Bytes`, `Date`, `DateTime`, `Time`, `Float64`, `Json`, ...);
- `committed` is whether `Done.commit_ts` was not 0.

**An error**: `{"error": {"code": 1064, "sqlstate": "42000", "message": "...", "retryable": false}}`, with `"leader": "host:port"` when the server named one (39110, 39502).

## Values

Each value in `rows` is `null` or a string:

| Wire type | Text |
|---|---|
| integers, YEAR | decimal digits, with `-` when negative; YEAR as 4 digits |
| FLOAT32, FLOAT64 | `f32:` or `f64:` and the IEEE 754 bits in hex (`f64:3fe0000000000000` for 0.5) |
| DECIMAL | digits with the column's `scale` after the point (`1.50`) |
| DATE | `YYYY-MM-DD` |
| DATETIME, TIMESTAMP | `YYYY-MM-DD HH:MM:SS`, then `.` and the column's `scale` digits of the fraction when `scale` > 0 |
| TIME | `[-]H:MM:SS` with hours from 00 up to 838 (days times 24 plus hours), then the fraction as for DATETIME |
| STRING, JSON | the text |
| BYTES, BIT, GEOMETRY, DOCUMENT | `0x` and hex |
| VECTOR | an array of `f32:` values |

## Replay

The replay server plays the server's frames and reads the driver's:

- Frame kinds must match in order. `Credit`, `Ping` and `Pong` are skipped on both sides, so a driver may credit and ping as it likes. A client `Goaway` at the end is optional.
- The driver picks its own request ids and channel numbers. The server maps the recorded ones to the driver's, in `open_channel` and `close_channel` bodies too.
- `Hello`: the driver must offer version 1. Codecs, driver name and attributes are free; the recorded `Welcome` chooses no compression.
- `AuthStart`: the same mechanism and login. The replay is a real SCRAM server for the case's password, with the recorded salt and iteration count, so a wrong proof fails.
- `Request`: the decoded message must equal the recorded one, apart from the channel mapping. That covers the SQL text, parameter types, scales and bytes, and `max_rows`, `max_bytes`, `deadline_ms` and `read`.
- Every other frame from the client must have the recorded body.
