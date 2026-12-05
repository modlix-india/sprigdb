---
title: SprigDB native protocol
audience: [user, dba, operator]
sidebar:
  order: 9
---

# SprigDB native protocol

SprigDB has its own binary protocol on port 54726. One connection carries many sessions side by side, pipelined requests, row batches with flow control, and cancellation by request. It runs the same SQL, with the same accounts, privileges, row-level security and error numbers, as the MySQL protocol on 3306.

The listener is off by default and no public driver ships yet. Use 3306 for applications today. This page is for operators who turn the listener on, and for driver authors and testers.

## Enable the listener

| Setting | Type | Default | Meaning |
|---|---|---|---|
| `listener.native.enabled` | bool | `false` | Serve the native protocol |
| `listener.native.bind` | text | `0.0.0.0:54726` | Address and port |
| `listener.native.tls` | text | `required` | `required`, `optional` or `off` |
| `listener.native.cert` | text | `default` | Certificate bundle |
| `listener.native.client_cert` | text | `off` | Client certificates: `off`, `optional` or `required` (see [Client certificates](../security/tls.md#client-certificates)) |

```sh
sprigctl settings set listener.native.enabled true --scope global --reason "native protocol trial"
```

With TLS, the connection is TLS from its first byte, with ALPN `sprig/1`. If port 54726 is taken when the listener starts, the gateway tries again 5 times, a second apart, and then reports the error. Port 54726 is in the range Linux hands out for outgoing connections, so reserve it on the host (`sysctl -w net.ipv4.ip_local_reserved_ports=54726`) to keep it free.

Native-protocol settings, at the `dc` and `global` scopes. A connection takes them when it opens:

| Setting | Type | Default | Meaning |
|---|---|---|---|
| `native.max_frame_mb` | int | `16` | Largest frame body, both ways, 1 to 256 MiB |
| `native.max_channels` | int | `64` | Channels (sessions) one connection may have open |
| `native.max_pipelined` | int | `128` | Requests in flight per channel; more are refused one by one |
| `native.initial_window_kb` | int | `1024` | Bytes of a result sent before the client's first `Credit` |
| `native.batch_rows` | int | `500` | Rows per `RowBatch` frame; a batch also ends at 1 MiB |
| `native.compression` | text | `lz4,zstd` | Frame compression accepted: `lz4,zstd`, `lz4`, `zstd` or `none`; the client picks |
| `native.idle_timeout_seconds` | int | `28800` | A connection with nothing in flight closes after this long without a frame (4031) |

## How a connection runs

```text
client                                         server
TLS (ALPN sprig/1), unless listener.native.tls = off
preface "SPRIG\0" 01 00, Hello          ->
                                        <-     Welcome: version, codec, logins, limits
AuthStart (AuthChallenge/AuthResponse)  <->    AuthOk | Error, then close
Request{open_channel n} on 0            ->     Done | Error on 0
Request{sql} on n (pipelined)           ->     ResultHeader, RowBatch*, Done | Error
Credit, Cancel on n; Ping               ->     more rows; Done{cancelled}; Pong
Request{close_channel n} on 0           ->     Done on 0
```

Every frame has a 12-byte header (length, kind, flags, channel, request id) and a protobuf body. Row batches use a compact binary row format. `Welcome` states the server's limits, which come from the settings above.

## Logins

`Welcome` lists the login mechanisms the connection may use:

| Mechanism | Offered | What it checks |
|---|---|---|
| `SCRAM-SHA-256` | always | The account's password, as on MongoDB's port; the password never crosses the wire |
| `BEARER` | over TLS, or from a loopback address | An API key or an identity provider's token, as on HTTP |
| `EXTERNAL` | over TLS with a verified client certificate | The certificate, for an account created `REQUIRE X509`, `SUBJECT` or `ISSUER` |

The login name names the tenant: `acme.app` is user `app` of tenant `acme`. Every login runs the same checks as on the other ports: host patterns, locked accounts, failed-login throttling, `REQUIRE SSL`, and residency. See [Accounts and logins](../security/accounts-and-logins.md).

## Channels are sessions

A channel is a gateway session, with its own current database, variables, transaction and prepared statements. Open one on channel 0 with `open_channel`, naming a database if you like. A connection can hold up to `native.max_channels` channels, and their statements run side by side.

- `SHOW PROCESSLIST` lists each channel as a session with protocol `native`.
- `KILL QUERY id` stops a channel's running statement. `KILL id` ends the channel (1927), and the rest of the connection carries on.
- A drain, or a listener made stricter, sends `Goaway` (39000). Running statements finish, and each channel closes at its next point outside a transaction.

## Requests and results

On a channel, requests answer in the order they were sent, and up to `native.max_pipelined` may be in flight. A request is one of:

- a query, with or without parameters;
- a prepare, which answers with the statement's columns and parameters and an id;
- an execute of that id, with parameters;
- a close of that id.

Results stream as `RowBatch` frames, then a `Done` with the affected rows, last insert id and warnings. Each request has a byte window, `native.initial_window_kb` at first, which the client widens with `Credit`. Rows wait at the server while the window is full, so a slow reader doesn't fill the gateway's memory.

A request may set a deadline, a row cap or a byte cap:

- past the deadline the statement stops with 3024;
- at a cap the result ends with `Done{truncated}`, and the statement stops (1317).

`Cancel` stops a running request, which answers `Done{cancelled}`. A cancelled request that hadn't started answers the same way at once.

## Errors you may see

Errors carry the same numbers and SQLSTATEs as on 3306, plus a name and whether a retry may help.

| Code | When |
|---|---|
| 39150 `ER_SPRIG_NATIVE_PROTOCOL` | A protocol violation: a bad preface or frame, an unknown request, a request id reused while in flight. A violation on channel 0 ends the connection with `Goaway` |
| 1045 | A refused login |
| 3159 | `BEARER` over plain TCP from a non-loopback address |
| 1043 | The login didn't finish within the listener's handshake timeout |
| 4031 | The connection was idle past `native.idle_timeout_seconds` |
| 39000 | The gateway is draining; reconnect |
| 1927 | The channel's session was killed |
| 1317 | The statement was cancelled, killed, or stopped at a cap |
| 3024 | The request's deadline passed |
| 1243, 1210 | An unknown statement id, or the wrong number of parameters |

## Monitoring

The `sprig_native_*` metrics count connections, channels, logins (by mechanism and result), requests (by operation and result), bytes and `Goaway` reasons. See the [metrics reference](../reference/metrics.md).

## Related

- [Connect to SprigDB](overview.md)
- [MySQL and MariaDB](mysql-and-mariadb.md)
- [Accounts and logins](../security/accounts-and-logins.md)
- [Row-level security](../security/row-level-security.md)
- [TLS](../security/tls.md)
- [Monitoring](../operate/monitoring.md)
