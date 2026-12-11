---
title: MySQL and MariaDB
audience: [user, dba]
sidebar:
  order: 2
---

# MySQL and MariaDB

SprigDB speaks the MySQL client protocol on two ports. Port 3306 behaves as MySQL 8.4 and port 3307 behaves as MariaDB. Use whichever matches the driver and SQL dialect your application already has: the data is the same, only the persona differs.

## The two personas

| | 3306 (`mysql` listener) | 3307 (`mariadb` listener) |
|---|---|---|
| Greeting version | `gateway.mysql_server_version`, default `8.4.8-SprigDB` | `gateway.mariadb_server_version`, default `11.8.3-MariaDB-SprigDB` |
| Default collation in the greeting | `utf8mb4_0900_ai_ci` (255) | `utf8mb4_general_ci` (45) |
| Longest user name (the part after the tenant) | 32 characters | 80 characters |
| Compression | zlib and zstd | zlib |
| Query attributes (`CLIENT_QUERY_ATTRIBUTES`) | yes | no |
| `COM_STMT_BULK_EXECUTE` and extended metadata | no | yes |
| SQL dialect and error numbers | MySQL 8.4's | MariaDB's |

Both personas read and write the same data in SprigDB's own storage engine; the persona decides only how statements are parsed and how answers look. On 3306 SprigDB answers in MySQL 8.4's words, for example `ONLY_FULL_GROUP_BY` semantics, `information_schema` columns that MySQL tools read, and MySQL error numbers such as 3118 where MariaDB would send 4151. See [SQL overview](../sql/overview.md) for the statement-level differences.

## Enable the listeners

Both listeners are on by default and require TLS.

| Setting | Type | Default | Meaning |
|---|---|---|---|
| `listener.mysql.enabled` | bool | `true` | Serve the 3306 persona |
| `listener.mysql.bind` | text | `0.0.0.0:3306` | Address and port |
| `listener.mysql.tls` | text | `required` | `required`, `optional` or `off` |
| `listener.mysql.cert` | text | `default` | Certificate bundle |
| `listener.mariadb.enabled` | bool | `true` | Serve the 3307 persona |
| `listener.mariadb.bind` | text | `0.0.0.0:3307` | Address and port |
| `listener.mariadb.tls` | text | `required` | `required`, `optional` or `off` |
| `listener.mariadb.cert` | text | `default` | Certificate bundle |
| `listener.mysql.client_cert`, `listener.mariadb.client_cert` | text | `off` | Client certificates: `off`, `optional` or `required`, checked against `tls.bundles.default.client_ca_path`. Needed for accounts with `REQUIRE X509`, `SUBJECT` or `ISSUER`; see [Client certificates](../security/tls.md#client-certificates) |

Listener settings take the `dc` and `global` scopes. An operator changes them with `sprigctl`; the listener rebinds without a restart:

```sh
sprigctl settings set listener.mariadb.tls optional --scope dc:mum1 --reason "legacy reporting client"
```

When a listener becomes stricter (TLS turned on, or the listener disabled), sessions that no longer qualify get `listener.drain_seconds` (default 600) to finish, then receive error 39004 `ER_SPRIG_LISTENER_RETIRED` at their next command.

Other connection-phase settings:

| Setting | Default | Meaning |
|---|---|---|
| `gateway.handshake_timeout_ms` | `10000` | Longest time for the PROXY header, TLS handshake and login together |
| `gateway.compression` | `zlib,zstd` | Compression algorithms offered |
| `gateway.max_allowed_packet_bytes` | `67108864` (64 MiB) | Largest logical packet, the value of `@@max_allowed_packet` |
| `gateway.max_connect_attrs_bytes` | `65536` | Connection attributes kept per session |
| `gateway.max_connections` | `20000` | Client connections per gateway |
| `limits.tenant_connections` | `2000` | Client connections per tenant per gateway |
| `tls.min_version` | `1.2` | Lowest TLS version accepted |

## Log in

The user name names the tenant: `acme.app` is user `app` of tenant `acme`. The gateway splits the name at the first dot. Tenant names are lower case, so `ACME.app` names no tenant, while the user part is case-sensitive, as in MySQL. A whole login name can be up to 255 characters.

```sh
mysql -h db.example.com -P 3306 -u acme.app -p --ssl-mode=VERIFY_IDENTITY --ssl-ca=ca.pem shop
```

```sh
mariadb -h db.example.com -P 3307 -u acme.app -p --ssl --ssl-ca=ca.pem shop
```

If the operator has set up tenant endpoints (`listener.tenant_sni_suffixes`), you can instead connect over TLS to `acme.<suffix>` and log in as plain `app`; your client must send the host name as the TLS server name (SNI). See [Tenant endpoints by server name](../security/tls.md#tenant-endpoints-by-server-name).

The database in the connection (`shop` above, or `CONNECT_WITH_DB` from a driver) runs as `USE shop` after the login. Database names are the tenant's own: two tenants can each have a `shop`, and neither can see the other's.

The same user and password work on every SprigDB protocol. See [Connect to SprigDB](overview.md#one-user-every-protocol).

An account with the `token` login method can also log in with a token from the tenant's identity provider: send the token as the password, over TLS, with the default plugin or `mysql_clear_password`. The token's claims are then available to row-level security policies through `SPRIG_CLAIM`. See [Logins with identity provider tokens](../security/external-tokens.md#mysql-and-mariadb).

### Authentication plugins

| Plugin | Supported | Notes |
|---|---|---|
| `caching_sha2_password` | yes | The default on both personas, announced in the greeting. Works without TLS: see below |
| `mysql_native_password` | when the tenant allows it | Off unless `auth.mysql_native_password` is `true`, as MySQL 8.4 loads it only with `--mysql-native-password=ON` |
| `sha256_password` | yes, on accounts created with it on 3306 | The password at every login: over TLS, or encrypted with the server's RSA key without TLS |
| `mysql_clear_password` | over TLS only | Refused with 3159 without TLS |
| `client_ed25519`, `parsec` | no | `CREATE USER ... IDENTIFIED VIA ed25519` gets 1524, as on a MariaDB server without the plugin installed |
| `auth_gssapi_client`, `authentication_ldap_*` | no | |

When a client starts with another plugin, the gateway sends an authentication switch request to the plugin the account uses. MariaDB clients that start with `mysql_native_password` switch to `caching_sha2_password` this way; MariaDB Connector/J, Connector/C and the `mariadb` command-line client all handle it.

`CREATE USER` and `ALTER USER` take `IDENTIFIED WITH plugin BY 'password'` (MySQL) and `IDENTIFIED VIA plugin USING PASSWORD('password')` (MariaDB) and set the account's plugin. A plugin SprigDB doesn't have, `mysql_native_password` in a tenant where `auth.mysql_native_password` is off, and `sha256_password` on 3307 get the error both servers give for a plugin they haven't loaded:

```text
ERROR 1524 (HY000): Plugin 'mysql_native_password' is not loaded
```

`ALTER USER ... IDENTIFIED BY` without a plugin keeps the account's plugin, as in MySQL. `SHOW CREATE USER` shows it.

### Authentication without TLS

Both servers' rules apply, and SprigDB answers each case as MySQL 8.4 and MariaDB 11.8 do.

`caching_sha2_password` has two paths. The **fast path** checks a scramble against a cache of recent successful logins, and works with or without TLS. The **full path** needs the password itself: over TLS the client sends it, and without TLS it encrypts it with the server's RSA public key (RSA-OAEP).

The full path runs at an account's first login on a gateway, after a password change, after `FLUSH PRIVILEGES`, after the gateway restarts, and when an entry is older than 24 hours. Without TLS, what happens depends on the client:

| Client | Cold login without TLS |
|---|---|
| `mariadb` command-line client, MariaDB Connector/C | Asks for the key by itself and logs in |
| `mysql` command-line client 8.x, libmysqlclient (sysbench, Python's `mysqlclient`) | Logs in with `--get-server-public-key` (`MYSQL_OPT_GET_SERVER_PUBLIC_KEY`) or `--server-public-key-path`. Without either, the client refuses on its own side: `ERROR 2061 (HY000): Authentication plugin 'caching_sha2_password' reported error: Authentication requires secure connection.` |
| MySQL Connector/J | Logs in with `allowPublicKeyRetrieval=true`. Without it: "Public Key Retrieval is not allowed" |
| MariaDB Connector/J | Logs in with `allowPublicKeyRetrieval=true` |

Once one login of the account has succeeded on the gateway (with TLS, or with the key), later logins take the fast path, so even clients without a key option log in. A wrong password never fills the cache. On a cluster, the gateway that leads the tenant checks its logins, so the cache that counts is the leader's: after the tenant's leadership moves, the next login of each account takes the full path again.

To pin a client to the key (`--server-public-key-path`), read it from `SHOW STATUS LIKE 'Caching_sha2_password_rsa_public_key'` (`Rsa_public_key` shows the same key, which `sha256_password` uses).

**The RSA key.** By default each gateway uses its own 2048-bit key, generated at its first start and kept in its engine directory, as MySQL keeps `private_key.pem` and `public_key.pem` in its data directory: `keys/private_key.pem` (mode 0600, never logged) and `keys/public_key.pem`. It survives restarts. Clients that ask for the key work with any gateway. A pinned client works only with the gateway whose key it holds, so for pinned clients give every gateway of a DC the same key file:

| Setting | Default | Meaning |
|---|---|---|
| `tls.caching_sha2_rsa_key` | empty | A PEM RSA private key file (PKCS#1 or unencrypted PKCS#8, 2048 bits or more), the same on every gateway of a DC; read again when it changes. Empty: each gateway's own key |
| `tls.caching_sha2_auto_generate_rsa_keys` | `true` | MySQL's `caching_sha2_password_auto_generate_rsa_keys`. Off, with no key file: no RSA key, so a full authentication without TLS is refused |

Without a key (the file can't be read, or generation is off), a full authentication without TLS fails with 1045 and this hint:

```text
ERROR 1045 (28000): Access denied for user 'acme.app'@'203.0.113.7' (using password: YES); a full authentication without TLS needs the server's RSA public key: connect with TLS, or let the client request the key (--get-server-public-key; allowPublicKeyRetrieval=true in Connector/J)
```

`mysql_native_password` needs no key: its scramble works without TLS. Turn it on for a tenant whose clients can do neither TLS nor the key exchange, and create their users with it:

```sh
sprigctl settings set auth.mysql_native_password true --scope tenant:acme --reason "plaintext reporting tool"
```

```sql
CREATE USER 'report' IDENTIFIED WITH mysql_native_password BY 's3cret-Passw0rd';
```

The listeners require TLS by default (`listener.mysql.tls`, `listener.mariadb.tls`), so all of this matters only where an operator has set them to `optional` or `off`. With `optional`, libmysqlclient uses TLS when it's offered even with sysbench's `--mysql-ssl=off`.

### What a login checks

The checks run in MySQL's order, after the password exchange has finished:

| Situation | Error (3306) | Error (3307) |
|---|---|---|
| Account temporarily locked after failed logins (`auth.failed_login_attempts`, `auth.password_lock_minutes`) | 3955 | 4150 |
| Wrong password, unknown user or unknown tenant (one message for all three) | 1045 | 1045 |
| Tenant or a parent tenant suspended | 39303 `ER_SPRIG_TENANT_SUSPENDED` | 39303 |
| `ACCOUNT LOCK` | 3118 | 4151 |
| No TLS, but `auth.require_tls` is on or the account has `REQUIRE SSL` | 1045 | 1045 |
| Password expired and the client can't handle expired passwords | 1862 | 1862 |
| Too many failed logins from one address (`auth.ip_failures_per_minute`, default 30) | 39300 `ER_SPRIG_LOGIN_RATE_LIMITED`, before the greeting | 39300 |
| Account directory or catalog unreachable, or login hashing busy for over 2 s | 39301 `ER_SPRIG_AUTH_UNAVAILABLE`; retry | 39301 |

A client that sets `CLIENT_CAN_HANDLE_EXPIRED_PASSWORDS` (the `mysql` client does) logs in with an expired password in sandbox mode, and every statement other than a password change fails until the user runs `ALTER USER ... IDENTIFIED BY` or `SET PASSWORD`.

After `auth.delay_after_failures` (default 3) failures in a row for one account and address, further failures are delayed, starting at `auth.failure_delay_ms` (1 s) and doubling up to `auth.failure_delay_max_ms` (10 s).

## TLS

| `listener.<name>.tls` | Client without TLS | Client with TLS |
|---|---|---|
| `required` (default) | 3159, "Connections using insecure transport are prohibited while --require_secure_transport=ON." (SQLSTATE `HY000` on 3306, `08004` on 3307) | accepted |
| `optional` | accepted | accepted |
| `off` | accepted | TLS isn't offered; a client that sends a TLS request anyway gets 1043 |

Certificates come from the bundle the listener's `cert` setting names; the `default` bundle is configured with `tls.bundles.default.cert_path` and `tls.bundles.default.key_path`, and the files are reloaded when they change. See [TLS](../security/tls.md).

Clients that don't support MySQL 4.1 authentication get 1251.

## What works

### Protocol commands

| Command | Support | Notes |
|---|---|---|
| `COM_QUERY` | yes | Text protocol, multi-statements when the client asks for them |
| `COM_STMT_PREPARE`, `EXECUTE`, `CLOSE`, `RESET` | yes | Server-side prepared statements |
| `COM_STMT_SEND_LONG_DATA` | yes | Buffered up to `gateway.long_data_max_bytes` (64 MiB) per statement; more fails with 39011 |
| `COM_STMT_FETCH` | not verified on the engine | Server-side cursors. The gateway relays fetches to a MariaDB backend; on storage-engine tables cursors haven't been verified yet |
| `COM_STMT_BULK_EXECUTE` | 3307 only | MariaDB's array binding |
| `COM_INIT_DB` | yes | As `USE` |
| `COM_PING` | yes | Answered by the gateway |
| `COM_CHANGE_USER` | yes | Logs in again; the session starts fresh |
| `COM_RESET_CONNECTION` | yes | Resets session state and prepared statements |
| `COM_SET_OPTION` | yes | Turns multi-statements on or off |
| `COM_FIELD_LIST` | yes | |
| `COM_STATISTICS`, `COM_PROCESS_INFO`, `COM_PROCESS_KILL` | yes | From the gateway's own session list |
| `COM_CREATE_DB`, `COM_DROP_DB` | yes | As `CREATE DATABASE` and `DROP DATABASE` |
| `COM_REFRESH`, `COM_SHUTDOWN`, `COM_DEBUG` | no | 1227 |
| `COM_BINLOG_DUMP`, `COM_BINLOG_DUMP_GTID`, `COM_REGISTER_SLAVE` | no | 1227: SprigDB isn't a replication source. Use the [change feed](../concepts/change-feed.md) |
| Anything else | no | 1047 |

### Session features

| Feature | Support | Notes |
|---|---|---|
| Prepared statements | yes | Up to `gateway.max_prepared_per_session` (1024) per session; the gateway plans them itself |
| `PREPARE`, `EXECUTE`, `EXECUTE IMMEDIATE`, `DEALLOCATE PREPARE` | yes | SQL-level prepared statements, held by the gateway; an unknown name fails with 1243. See [SQL-level prepared statements](../sql/overview.md#sql-level-prepared-statements) |
| Multi-statements | yes | Needs `CLIENT_MULTI_STATEMENTS` or `COM_SET_OPTION`. Without it, two statements in one query fail with 1064. An error stops the remaining statements |
| Multiple result sets, stored procedures with `CALL` | yes | |
| `LOAD DATA LOCAL INFILE` | yes | Needs the client's local-files option and `sql.local_infile` (default `true`). Otherwise 3948 on 3306, 4166 on 3307. Into a sharded table the rows become routed inserts |
| Transactions: `BEGIN`, `START TRANSACTION`, `COMMIT`, `ROLLBACK`, `SAVEPOINT`, `SET TRANSACTION` | yes | The four isolation levels, with InnoDB-style row and gap locks. See [SQL overview](../sql/overview.md) |
| `XA` from the client | yes | A branch's data must belong to one tenant's unit |
| Temporary tables, `GET_LOCK()` | yes | Kept by the session on its gateway |
| `LOCK TABLES` | no | Fails with 39960 `ER_SPRIG_NOT_ON_ENGINE`; use a transaction (`START TRANSACTION`, or `mysqldump --single-transaction`) |
| `SET NAMES`, character sets and collations | yes | |
| Spatial columns and `ST_` functions | yes | Each port as its server: MySQL's errors, axis order and ellipsoid on 3306, MariaDB's planar answers and `NULL`s on 3307. `SPATIAL INDEX` fails with 39960; see [Geospatial](../data-models/geospatial.md) |
| `USE` | yes | |
| `KILL [CONNECTION \| QUERY] id` | yes | Ids are the gateway's connection ids. You can kill your own user's sessions, and with `CONNECTION_ADMIN` any session of your tenant; another user's session otherwise fails with 1095. A killed statement returns 1317. |
| `SHOW [FULL] PROCESSLIST` | yes | Your own user's sessions on this gateway |
| Compression | yes | zlib on both; zstd on 3306 |
| Query attributes | 3306 | |
| Session state tracking, `CLIENT_DEPRECATE_EOF` | yes | |
| Connection attributes | yes | Kept up to `gateway.max_connect_attrs_bytes`; never used to pick a tenant |
| Binary log replication, `SHOW BINARY LOGS`, `SHOW MASTER STATUS`, `SHOW REPLICA STATUS`, `SHOW ENGINE` other than `SHOW ENGINE INNODB STATUS` | no | 1227 |
| `SHOW ENGINE INNODB STATUS` | yes | Your tenant's last deadlocks (this node's and across nodes); see [SHOW statements](../sql/information-schema.md) |

### Session variables

The gateway keeps these session variables itself, so they behave as on a single server:

```text
both ports   autocommit, sql_mode, time_zone, character_set_client,
             character_set_connection, character_set_results, collation_connection,
             transaction_isolation, transaction_read_only, foreign_key_checks,
             unique_checks, sql_select_limit, group_concat_max_len,
             div_precision_increment, default_week_format, sql_auto_is_null,
             sql_safe_updates, sql_big_selects, sql_quote_show_create, sql_notes,
             sql_warnings, auto_increment_increment, auto_increment_offset,
             big_tables, default_storage_engine, innodb_lock_wait_timeout,
             block_encryption_mode
3306 only    max_execution_time, cte_max_recursion_depth
3307 only    max_statement_time, max_recursive_iterations, tx_isolation, tx_read_only,
             innodb_snapshot_isolation
```

Each port keeps its own server's names. Reading or setting a variable only the other port's server has fails with 1193 (`Unknown system variable`), as on that port's server, and `SHOW VARIABLES` doesn't list it. On 3306, as on MySQL 8.4, there is no `max_statement_time`: use `max_execution_time` (milliseconds). `tx_isolation` and `tx_read_only` (removed in MySQL 8.0) fail with 1193 there; use `transaction_isolation` and `transaction_read_only`. On 3307, `max_execution_time` and `cte_max_recursion_depth` fail with 1193.

A value may be another variable or an expression: `SET sql_select_limit = @@session.sql_select_limit` and `SET auto_increment_increment = @v` work on both ports.

`optimizer_switch` and `lc_time_names` aren't kept: reading or setting them fails with 39960. `default_tmp_storage_engine` reads as the server's default, but setting it fails with 39960. On 3307, so does `character_set_collations`; 3306 has no such variable (1193).

User variables (`SET @v = ...`) and `LAST_INSERT_ID()` follow the session too.

The gateway owns `wait_timeout`, `interactive_timeout`, `net_read_timeout`, `net_write_timeout`, `lock_wait_timeout` and the `session_track_*` variables. You may set them, and `SELECT` shows your value. `@@version`, `@@version_comment`, `@@protocol_version`, `@@max_allowed_packet` and `@@hostname` come from the persona.

`SET GLOBAL` never changes the server for other tenants. With `SYSTEM_VARIABLES_ADMIN`, `SET GLOBAL` of `sql_mode`, `time_zone`, `transaction_isolation`, `max_execution_time` (3306) or `wait_timeout` sets the tenant's default for new sessions; any other variable fails with 1227. See [SET GLOBAL sets the tenant's defaults](../sql/overview.md#set-global-sets-the-tenants-defaults).

On 3306 a `REPEATABLE READ` update never fails with 1020, as in MySQL, which has no `innodb_snapshot_isolation`. On 3307 the variable starts `ON`, as in MariaDB 11.8, and you may turn it off.

### sql_mode

Each port takes its server's names: 3306 MySQL 8.4's, 3307 MariaDB 11.8's. A name the port's server doesn't know fails with 1231, as on that server.

- The combination modes set their members as the server does: `ANSI` and `TRADITIONAL` on both ports; `DB2` and `POSTGRESQL` on 3307, where `SELECT @@sql_mode` lists the combination's own name beside its members, as MariaDB does.
- The members change statements as on the servers: `PIPES_AS_CONCAT` makes `||` concatenate (otherwise `||` is `OR`), `REAL_AS_FLOAT` makes `REAL` columns `FLOAT`, `ANSI_QUOTES` reads `"x"` as a name, `ONLY_FULL_GROUP_BY` (MySQL's default on 3306) checks grouping with each server's rules (MySQL's, which accept a column that depends on the grouped key, on 3306; MariaDB's, which don't and leave `ORDER BY` unchecked, on 3307), and the strict, zero-date and fractional-seconds modes apply to writes. `ANSI_QUOTES`, `ANSI` and 3307's `NO_KEY_OPTIONS`, `NO_TABLE_OPTIONS` and `NO_FIELD_OPTIONS` change `SHOW CREATE TABLE` as on the servers.
- These modes fail with 39960, and nothing is set: `ORACLE`, `MSSQL` and `MAXDB` (3307), `HIGH_NOT_PRECEDENCE` and the `MYSQL323` / `MYSQL40` modes that set it, `PAD_CHAR_TO_FULL_LENGTH`, `EMPTY_STRING_IS_NULL` and `SIMULTANEOUS_ASSIGNMENT`. `CAST(x AS REAL)` under `REAL_AS_FLOAT` fails with 39960 too.
- On 3306, `NO_AUTO_CREATE_USER` and `TIME_ROUND_FRACTIONAL` are accepted and change nothing, so a dump that sets them restores. Where leaving a mode out would make the servers lenient (`NO_ENGINE_SUBSTITUTION`, `NO_DIR_IN_CREATE`, and on 3307 `NO_AUTO_CREATE_USER` and `IGNORE_BAD_TABLE_OPTIONS`), SprigDB gives the error in every mode.

## Drivers known to work

SprigDB's connector test matrix runs these clients against both ports, with and without TLS. Each client runs connect, data types, prepared statements, transactions, multi-statements, duplicate keys, `LAST_INSERT_ID`, large rows, packets over 16 MiB, compression, `LOAD DATA LOCAL INFILE`, `CALL`, change user, reset connection, re-preparing in a pool and lock waits.

| Client | Version tested |
|---|---|
| MySQL Connector/J | 9.7 (`useServerPrepStmts=true`) |
| MariaDB Connector/J | 3.5 |
| go-sql-driver/mysql | 1.9 |
| mysql2 (Node.js) | 3.x |
| PyMySQL | 1.2 |
| mysqlclient (Python, libmariadb) | 2.3 |
| PHP mysqlnd: PDO_MySQL and mysqli | PHP 8.4 |
| `mysql` and `mysqldump` | 8.4 |
| `mariadb` and `mariadb-dump` | 11.8 |
| SQLAlchemy over PyMySQL and mysqlclient | 2.0 |
| Hibernate with Spring Data JPA | 6.6 |
| Prisma ORM | 6.19 |
| sysbench and sysbench-tpcc | 1.0.20 |

The checks a client can't do (PyMySQL has no server-side prepared statements, go-sql-driver has no change-user call) are skipped, not failed.

### Examples

Java, with MySQL Connector/J:

```java
String url = "jdbc:mysql://db.example.com:3306/shop?sslMode=VERIFY_IDENTITY&useServerPrepStmts=true";
try (Connection c = DriverManager.getConnection(url, "acme.app", System.getenv("DB_PASSWORD"));
     PreparedStatement ps = c.prepareStatement("SELECT id, status FROM orders WHERE customer_id = ?")) {
    ps.setLong(1, 42);
    try (ResultSet rs = ps.executeQuery()) {
        while (rs.next()) System.out.println(rs.getLong(1) + " " + rs.getString(2));
    }
}
```

Go:

```go
dsn := "acme.app:" + os.Getenv("DB_PASSWORD") + "@tcp(db.example.com:3306)/shop?tls=true&parseTime=true"
db, err := sql.Open("mysql", dsn)
```

Python, with PyMySQL:

```python
import pymysql

conn = pymysql.connect(host="db.example.com", port=3306, user="acme.app",
                       password=os.environ["DB_PASSWORD"], database="shop",
                       ssl={"ca": "ca.pem"})
with conn.cursor() as cur:
    cur.execute("SELECT COUNT(*) FROM orders WHERE status = %s", ("paid",))
    print(cur.fetchone())
```

Node.js, with mysql2:

```js
const mysql = require('mysql2/promise');
const conn = await mysql.createConnection({
  host: 'db.example.com', port: 3306, user: 'acme.app',
  password: process.env.DB_PASSWORD, database: 'shop',
  ssl: { ca: fs.readFileSync('ca.pem') },
});
const [rows] = await conn.execute('SELECT * FROM orders WHERE id = ?', [1]);
```

## Behaviour to know about

- **Connection ids are the gateway's.** `CONNECTION_ID()`, `SHOW PROCESSLIST` and `KILL` use them.
- **Reads go to the node that leads the tenant's data**, unless the client asks to read from copies. See [Read routing](../performance/read-routing.md).
- **Tell SprigDB where the client runs.** Set the connection attribute `sprig_dc` to a data-centre id, or run `SET @sprig_dc = 'fra1'`. SprigDB counts the tenant's traffic per client data centre (see [Data centres](../operate/data-centres.md)). The variable is the gateway's own; an id that isn't registered answers OK with warning 39503 `ER_SPRIG_UNKNOWN_DC` and is ignored.
- **Large statements** of `gateway.large_statement_bytes` (128 KiB) or more run on a separate thread, so they don't hold up other sessions.
- **A gateway that drains** (for an upgrade or a shutdown) answers the next command with 39000 and closes the connection. Reconnect; another gateway takes the session.
- **`ZEROFILL` columns** pad their value with zeros to the column's display width, as both servers do: in results, `CONCAT`, `CAST(... AS CHAR)` and `GROUP_CONCAT`, but not through `MAX`, `IFNULL` or a `UNION`. The column is `UNSIGNED`. MySQL's deprecation warning 1681 isn't sent.
- **`YEAR(2)` on 3307** keeps the full year and shows its last two digits, as MariaDB does; arithmetic reads the two digits and `ORDER BY` the full year. 3306 refuses it with 1818, as MySQL does.
- **`ENUM` and `SET` columns** group and sort by the member's number (a `SET` by its bits), as both servers do. In number contexts (`e + 0`, `CAST(e AS SIGNED)`, `AS UNSIGNED`, `AS DECIMAL`, `AS DOUBLE`, `SUM`, `ABS`, ...) they give that number; `CAST(e AS CHAR)`, `AS BINARY`, string functions, `MIN` and `MAX` use the member text.

### Character sets and collations

The storage engine holds these character sets, in columns, literals, `CONVERT(... USING ...)`, `CAST(... AS CHAR CHARACTER SET ...)`, keys and every string function:

| Character set | Collations | Default on 3306 | Default on 3307 |
|---|---|---|---|
| `utf8mb4`, `utf8mb3` | `_bin`, `_general_ci`, `_unicode_ci`, `_unicode_520_ci`, the UCA 4.0.0 language collations (`_swedish_ci`, `_german2_ci`, ...), MySQL's `_0900_ai_ci`, `_0900_as_ci`, `_0900_as_cs`, `_0900_bin`, MariaDB's `_uca1400_*` | `utf8mb4_0900_ai_ci` | `utf8mb4_uca1400_ai_ci` |
| `utf16` | the same as `utf8mb4` but MySQL's `_0900` ones | `utf16_general_ci` | `utf16_uca1400_ai_ci` |
| `utf16le` | `utf16le_general_ci`, `utf16le_bin` | `utf16le_general_ci` | `utf16le_general_ci` |
| `latin1` | `latin1_swedish_ci`, `latin1_general_ci`, `latin1_general_cs`, `latin1_bin` | `latin1_swedish_ci` | `latin1_swedish_ci` |
| `latin7` | `latin7_general_ci`, `latin7_general_cs`, `latin7_estonian_cs`, `latin7_bin` | `latin7_general_ci` | `latin7_general_ci` |
| `koi8r` | `koi8r_general_ci`, `koi8r_bin` | `koi8r_general_ci` | `koi8r_general_ci` |
| `sjis`, `cp932`, `eucjpms` | `<set>_japanese_ci`, `<set>_bin` | `<set>_japanese_ci` | `<set>_japanese_ci` |
| `ascii` | `ascii_general_ci`, `ascii_bin` | `ascii_general_ci` | `ascii_general_ci` |
| `binary` | `binary` | | |

On 3307 each collation but `binary` and MySQL's `_0900` ones also has its `NO PAD` twin (`latin7_nopad_bin`, `sjis_japanese_nopad_ci`, ...). Sorting, comparison, `LIKE`, `WEIGHT_STRING`, upper and lower case and the conversion tables follow both servers' answers, character by character. A character a column's set lacks becomes `?` with warning 1366 (an error in strict mode). Mixing two sets that neither takes in fails with 1267 (1270 for three operands), as on the servers; on 3306 `utf8mb4` takes in `utf16`, on 3307 the mix fails.

A client may use `koi8r`, `latin7`, `sjis`, `cp932` or `eucjpms` as well as `utf8mb4`, `utf8mb3`, `latin1`, `ascii` and `binary` (`SET NAMES`, `SET character_set_results`). `utf16` can't be a client's set, as on the servers.

Other character sets (`big5`, `gbk`, `ujis`, `utf32`, ...) and the collations not listed here fail with 39960 `ER_SPRIG_NOT_ON_ENGINE` (1273 for a collation the servers don't have either).

Bytes that are no character of their set, written with an introducer (`_sjis X'8240'`) or converted (`CONVERT(X'82' USING sjis)`), become `?`: the servers keep such bytes in a query. Both refuse them in a column.

### Functional indexes and column dependencies on 3306

On 3306, an unnamed functional index is named as MySQL names it: `functional_index`, then `functional_index_2` and so on. The name shows in `SHOW INDEX`, `SHOW CREATE TABLE` and `information_schema.STATISTICS`, and `DROP INDEX` takes it:

```sql test
CREATE TABLE codes (id INT PRIMARY KEY, code VARCHAR(20),
  INDEX ((CAST(code AS SIGNED))), INDEX ((UPPER(code))));
SELECT INDEX_NAME FROM information_schema.STATISTICS
  WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'codes' ORDER BY INDEX_NAME;
```

```text output
INDEX_NAME
functional_index
functional_index_2
PRIMARY
```

A condition written over the indexed expression uses the index, as on MySQL: `WHERE LOWER(email) = 'b@x'` reads `functional_index` rather than the table. The same holds for an indexed generated column (stored or virtual) on either port, when the column holds the expression's values unchanged (a column of the same type, or a wider one).

A value the index's expression can't convert fails as on MySQL, with 3751 (or 3752 for a value out of range), naming the index:

```sql test-error
-- 3751: Data truncated for functional index 'functional_index' at row 1
INSERT INTO codes (id, code) VALUES (1, 'abc');
```

Renaming or dropping a column that a `CHECK` constraint or another column's default expression uses fails, as on MySQL, with 3959 or 3766. On 3307, MariaDB's own behaviour applies: a rename changes the definitions too, and a drop fails with 1054. A check that uses only the dropped column is dropped with it on both ports.

```sql test-error
-- 3959: Check constraint 'ranges_chk_1' uses column 'lo', hence column cannot be dropped or renamed.
CREATE TABLE ranges (id INT PRIMARY KEY, lo INT, hi INT, CHECK (lo <= hi));
ALTER TABLE ranges RENAME COLUMN lo TO low;
```

## Errors you may see

| Code | Name | When | What to do |
|---|---|---|---|
| 1040 | `ER_CON_COUNT_ERROR` | The gateway has `gateway.max_connections` connections | Retry, or add gateways |
| 1043 | `ER_HANDSHAKE_ERROR` | TLS requested on a listener with TLS `off` | Connect without TLS, or change the listener |
| 1045 | `ER_ACCESS_DENIED_ERROR` | Wrong credentials, or a full authentication without TLS on a gateway without an RSA key | Check the login name `tenant.user`; use TLS |
| 1047 | `ER_UNKNOWN_COM_ERROR` | An unsupported protocol command | |
| 1227 | `ER_SPECIFIC_ACCESS_DENIED_ERROR` | Replication or server-administration commands; `SET GLOBAL` without `SYSTEM_VARIABLES_ADMIN`, or of a variable a tenant can't set | |
| 1243 | `ER_UNKNOWN_STMT_HANDLER` | `EXECUTE` or `DEALLOCATE PREPARE` of a name the session hasn't prepared | `PREPARE` it first |
| 1251 | `ER_NOT_SUPPORTED_AUTH_MODE` | A client without 4.1 authentication | Upgrade the client |
| 1317 | `ER_QUERY_INTERRUPTED` | `KILL QUERY` stopped the statement | |
| 1524 | `ER_PLUGIN_IS_NOT_LOADED` | `IDENTIFIED WITH` or `VIA` a plugin SprigDB doesn't have, `mysql_native_password` while the tenant's `auth.mysql_native_password` is off, or `sha256_password` on 3307 | Use `caching_sha2_password`, or turn on `auth.mysql_native_password` |
| 3159 | `ER_SECURE_TRANSPORT_REQUIRED` | No TLS on a listener that requires it | Enable TLS in the client |
| 3948 / 4166 | Local files disabled | `LOAD DATA LOCAL` without the client option, or with `sql.local_infile` off | Enable local files in the client |
| 39000 | `ER_SPRIG_GATEWAY_DRAINING` | The gateway is shutting down | Reconnect |
| 39001 | `ER_SPRIG_TENANT_CONNECTION_LIMIT` | The tenant has `limits.tenant_connections` connections on this gateway | Close idle connections or raise the limit |
| 39004 | `ER_SPRIG_LISTENER_RETIRED` | The listener was disabled or made stricter | Reconnect with the new requirements |
| 39011 | `ER_SPRIG_LONG_DATA_LIMIT` | More than `gateway.long_data_max_bytes` of long data for one statement | Send smaller values |
| 39110 | `ER_SPRIG_SHARD_MOVED` | The write reached a node that no longer leads the tenant's data | Retry |
| 39300 | `ER_SPRIG_LOGIN_RATE_LIMITED` | Too many failed logins from your address | Wait `auth.ip_block_seconds` (300 s) |
| 39301 | `ER_SPRIG_AUTH_UNAVAILABLE` | Logins can't be checked right now | Retry |
| 39303 | `ER_SPRIG_TENANT_SUSPENDED` | The tenant is suspended | Ask the tenant's administrator |
| 39306 | `ER_SPRIG_SESSION_REVOKED` | Your account was dropped or locked while connected | |
| 39441 | `ER_SPRIG_COMMIT_OUTCOME_UNKNOWN` | The `COMMIT`'s outcome is unknown, and the connection closes | Check whether the transaction applied before retrying |
| 39502 | `ER_SPRIG_SESSION_MOVED` | The node stopped serving the tenant and closed the session at a safe point | Reconnect through any node |
| 39960 | `ER_SPRIG_NOT_ON_ENGINE` | The storage engine can't run that kind of statement yet; the message names it | Rewrite the statement |

The full list is in [Error codes](../reference/errors.md). Some drivers show 39xxx numbers as negative; add 65536.

## Related

- [Connect to SprigDB](overview.md)
- [SQL overview](../sql/overview.md)
- [Accounts and logins](../security/accounts-and-logins.md)
- [TLS](../security/tls.md)
- [Connection problems](../troubleshooting/connections.md)
