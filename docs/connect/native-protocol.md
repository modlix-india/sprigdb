---
title: Native protocol reference
audience: [dba]
sidebar:
  order: 10
---

# Native protocol reference

This page is for people writing a driver or a tool for SprigDB's native protocol on port 54726. To use the port, see [SprigDB native protocol](native.md) and the drivers. This page describes version 1 of the protocol.

A connection carries frames in both directions. The client opens sessions, called channels, and sends SDSQL (SprigDB SQL) statements on them. The server answers with result headers, row batches and a closing frame.

## Bytes on the wire

With `listener.native.tls = required`, the default, the connection is TLS from its first byte, and ALPN offers `sprig/1`. With `off`, the same bytes run over plain TCP.

The client's first eight bytes are the preface: `SPRIG`, a NUL byte, the protocol family `0x01` and a reserved `0x00`. Anything else gets an error frame (39150) and the connection closes, so an HTTP or MySQL client that reaches 54726 fails at once.

After the preface, every byte in either direction belongs to a frame:

| Field | Size | Meaning |
|---|---|---|
| `length` | u32 | Body bytes on the wire, at most `max_frame_bytes` from `Welcome` (16 MiB by default) |
| `kind` | u8 | The frame kind (table below); 128–255 are optional kinds, which a receiver that doesn't know them skips |
| `flags` | u8 | Bit 0: the body is compressed. Bit 1: the last frame of a response. Other bits are errors |
| `channel` | u16 | 0 for the connection, 1 and up for sessions |
| `request` | u32 | Chosen by the client; the server's frames for a request carry its id |
| body | `length` bytes | A protobuf message (package `sprig.native.v1`), or rows for `RowBatch` |

All integers are little-endian. A compressed body is the uncompressed length (u32) followed by the codec's output: an LZ4 block or a Zstandard frame. Bodies under 1,024 bytes are never compressed. Compression starts with the first frame after `Welcome`, in both directions.

## Frame kinds

| Kind | Name | From | Channel | Body |
|---|---|---|---|---|
| 1 | `Hello` | client | 0 | Versions, codecs, driver |
| 2 | `Welcome` | server | 0 | The chosen version and codec, login mechanisms, limits |
| 3 | `AuthStart` | client | 0 | The first login message |
| 4 | `AuthChallenge` | server | 0 | A login challenge (SCRAM's server-first) |
| 5 | `AuthResponse` | client | 0 | The answer (SCRAM's client-final) |
| 6 | `AuthOk` | server | 0 | The login succeeded |
| 7 | `Request` | client | 0 or n | Open or close a channel (on 0), or a statement (on n) |
| 8 | `ResultHeader` | server | n | A result's columns (and a prepared statement's parameters) |
| 9 | `RowBatch` | server | n | Rows, in row format v1 |
| 10 | `Done` | server | 0 or n | A request finished |
| 11 | `Error` | server | 0 or n | A request failed |
| 12 | `Cancel` | client | n | Cancel the request the header names |
| 13 | `Credit` | client | n | More window for the request the header names |
| 14, 15 | `Ping`, `Pong` | either | any | An opaque value, echoed |
| 16 | `Goaway` | either | 0 | The connection is closing |
| 17 | `Event` | server | n | Reserved for change feeds |

## Starting a connection

```text
client                                               server
preface, Hello{min_version 1, max_version 1,
               compression ["lz4", "zstd"]}      ->
                                                 <-  Welcome{version, compression,
                                                       mechanisms, connection_id, limits}
AuthStart{mechanism, login, payload}             ->
                                                 <-  AuthChallenge{payload}     (SCRAM only)
AuthResponse{payload}                            ->  (SCRAM only)
                                                 <-  AuthOk{payload, tenant, user, host}
                                                     or Error, then the connection closes
```

- **`Hello`**: the lowest and highest versions the client speaks, and the codecs it accepts in order of preference. The server picks the first codec that `native.compression` allows, or none. `driver_name` and `driver_version` become each channel's connection attributes `_client_name` and `_client_version`, followed by `attributes` in name order, within `gateway.max_connect_attrs_bytes` in all. A session lists them in `performance_schema.session_connect_attrs`, as a MySQL client's attributes are on 3306. `SHOW PROCESSLIST` keeps MySQL's eight columns, so the driver doesn't show there.
- **`Welcome`**: `max_frame_bytes`, `max_channels`, `max_pipelined` and `initial_window_bytes` are the limits for this connection, from the `native.*` settings. `connection_id` names the connection.
- **Logins** (`mechanisms` lists the ones this connection may use):
  - **`SCRAM-SHA-256`**: `login` is `tenant.user` (or `user` on a tenant endpoint), and `payload` is the client-first-message. The server answers `AuthChallenge`, the client sends `AuthResponse`, and `AuthOk.payload` carries the server-final-message. Check its signature: it proves the server knows the account's verifier.
  - **`BEARER`**: `login` is `tenant` or `tenant.user`, and `payload` is an API key or an identity provider's token. It is offered over TLS, or from a loopback address. Over plain TCP from elsewhere it is refused with 3159.
  - **`EXTERNAL`**: the TLS client certificate. `login` names the account, or is empty to take the certificate's common name.
- The login must finish within the listener's handshake timeout, or the connection gets `Goaway` 1043.
- **On several nodes**, the node you reached may hand the connection to the node serving the tenant at `AuthStart`. The client sees nothing different: the same codec, connection id and limits apply.

## Channels

A channel is a session, with its own current database, variables, transaction and prepared statements.

| Request on channel 0 | Body | Answer on channel 0 |
|---|---|---|
| Open | `Request{open_channel{channel, database, space}}`. `channel` is chosen by the client, from 1 to `max_channels`, and not open. `database` works as `USE`, `space` as `USE SPACE` | `Done`, or `Error` (1049 unknown database, 1044 no privilege, 39150 a bad or busy channel number) |
| Close | `Request{close_channel{channel}}` | `Done`, once the channel's queued requests have run. Its open transaction rolls back |

The server may end a channel by itself with an `Error` frame on that channel with request 0:
- 1927 when the session was killed (`KILL`);
- the reason, when the session is closed for something that holds for the whole connection. A `Goaway` follows in that case.

## Statements

A statement is a `Request` on its channel, with an `SqlRequest`:

| `SqlRequest.op` | Meaning | Answer |
|---|---|---|
| `query` | Run SDSQL text; with `params`, bind its `?` markers | Per result: `ResultHeader` and `RowBatch` frames when it has rows, then `Done`. Multi-statement text gives one `Done` per statement, all but the last without the last flag |
| `prepare` | Prepare SDSQL text | `ResultHeader{columns, params}`, then `Done{statement_id}` |
| `execute` | Run a prepared statement by id, with `params` | As `query` |
| `close` | Drop a prepared statement | `Done` |

- **Parameters**: one row in row format v1 in `params`, typed by `param_types` (one `ColumnType` per `?`). `param_scales` gives each `DECIMAL` parameter's scale.
- **Limits** on any `Request`:
  - `max_rows` and `max_bytes` (0 for the server's default) end a result early with `Done{truncated}` and stop the statement (1317);
  - `deadline_ms` stops the statement with 3024.
- **Read options** (`read`) on any `Request`:
  - `ryw_token`: a read-your-writes token from a `Done`, on any channel or connection. The channel's session takes it as its own token before the statement runs, so its reads see at least those writes, also when a read runs on a copy (`SET sprig.read_from`, see [Read routing](../performance/read-routing.md)). The session keeps it for later requests. A token this server didn't issue fails the request with 39150.
  - `as_of` must be 0: reads at a past timestamp aren't served yet, and a request with one fails with 1235.
  - `route` is accepted and not used: a channel reads as its session does.
- `traceparent` is accepted and not used yet.
- **Order**: a channel answers its requests in the order they were sent. Up to `max_pipelined` may be in flight; more are refused one by one. Request ids must be unique among a channel's requests in flight (a reused id is 39150).
- **`Done`**:
  - `affected_rows`, `last_insert_id` and `warnings`;
  - `in_transaction` (the session is inside a transaction after the request);
  - `more_results`;
  - `truncated`;
  - `cancelled`;
  - `statement_id`, for a prepare;
  - `ryw_token`: the session's read-your-writes token after the request, empty while it has none. It is the session's last commit, or a later token it was given. Keep it as opaque bytes, and pass it in another request's `read.ryw_token` to read these writes there;
  - `commit_ts`: when the request committed (an autocommit write, or `COMMIT`), the commit's timestamp, which the token then carries. 0 otherwise, and also when the session's token was already past the commit's time (a token from another node's clock).

  Each channel has its own token. It is the same value as the session's `@sprig_read_token`.
- **`Error`**: `code` (MySQL's number where one exists, otherwise SprigDB's), `name`, `sqlstate`, `message` and `retryable`. See [Error codes](../reference/errors.md).
  - `retry_after_ms`: for a retryable error, how long to wait before trying again. 0 means at once.

    | Error | Wait |
    |---|---|
    | 39531, admission in steps after an outage | the delay its message names, else 1000 ms |
    | 39001, the tenant's connection limit | 1000 ms |
    | 39002, the admission queue timed out | 100 ms |
    | 39003, a memory budget is spent | 250 ms |
    | 39530, a fenced copy after a failover; 38702, the node's clock is off | 1000 ms |
    | 39788, no node took the login | 500 ms |
    | 1205 and 1213 (lock wait, deadlock), 39110 and the rest | 0 |

  - `leader`: for 39110 and 39502, `host:port` of the native listener on the node that leads the tenant's data now, when the server knows it. Empty otherwise. Connect there, or through any node.

## Flow control and cancelling

- Each request has a byte window that starts at `initial_window_bytes`. The server sends a `RowBatch` while some window is left: a batch may overdraw it, and the next batch then waits.
- `Credit{bytes}` on the request's channel and id widens the window. Send it as you read the rows; crediting each batch's body length when you have read it is enough.
- Credit counts uncompressed body bytes, and only for the request running on the channel.
- A batch ends at `native.batch_rows` rows or 1 MiB, whichever comes first.
- `Cancel` (an empty body) on the channel and id stops the request. A running statement is stopped as by `KILL QUERY`, and a queued one never runs. Either answers `Done{cancelled}`.

## Rows: format v1

A `RowBatch` body holds the row count as a varint (unsigned LEB128, at most 10 bytes), then the rows. Each row is:
1. a NULL bitmap of `ceil(columns / 8)` bytes, where bit `c` set means column `c` is NULL;
2. then the value of each non-NULL column, in column order.

The types come once, in the `ResultHeader` (`Column.type`), so rows carry no type bytes.

| `ColumnType` | Encoding |
|---|---|
| `INT8`–`INT64`, `UINT8`–`UINT64` (1–8) | 1, 2, 4 or 8 bytes |
| `FLOAT32`, `FLOAT64` (9, 10) | IEEE 754 |
| `DECIMAL` (11) | 1 byte: bit 7 the sign, bits 0–6 the length n (at most 28); then the unscaled magnitude, n bytes, little-endian, without high zero bytes. The scale is `Column.scale` |
| `DATE` (12) | year u16, month u8, day u8 |
| `TIME` (13) | negative u8, days u32, hour u8, minute u8, second u8, microseconds u32 |
| `DATETIME`, `TIMESTAMP` (14, 15) | a `DATE`, then hour, minute and second u8, microseconds u32 |
| `YEAR` (16) | u16 |
| `STRING`, `JSON` (17, 19) | varint length, then UTF-8 (JSON as text) |
| `BYTES`, `BIT` (18, 20) | varint length, then the bytes |
| `DOCUMENT` (21) | varint length, then one BSON document (a collection's documents) |
| `VECTOR` (22) | varint count, then f32 values |
| `GEOMETRY` (23) | varint length, then SRID u32 and WKB |

`Column` also gives `name`, `original_name`, `table`, `database`, `sql_type`, `scale`, `collation`, `nullable`, `primary_key` and `auto_increment`.

## Closing

- Either side may send `Goaway{reason, last_request}`, after which it sends no more requests.
- When the server sends it:
  - requests above `last_request` were not run;
  - running statements finish;
  - each channel closes at its next point outside a transaction;
  - the connection then closes.
- Reasons:
  - 39000: a drain or a stricter listener;
  - 39502: the tenant is served by another node now. The reason's `leader` names that node's native listener when it is known;
  - 4031: idle past `native.idle_timeout_seconds`;
  - 1043: the login timed out;
  - 39150: a protocol violation.
- Reconnect, through any node, for 39000 and 39502.

## Versions

- Messages change only by adding fields, and unknown fields are skipped.
- New frame kinds take 128–255 unless a new protocol version defines them.
- A client that sees a `Welcome.version` it didn't offer must close the connection.
- The protocol's messages are in `crates/sprig-proto-native/proto/sprig/native/v1/native.proto`. The Rust driver (`sprig-driver`) is the reference client.
