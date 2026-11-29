---
title: Quick start
audience: [user, dba, operator]
sidebar:
  order: 1
---

# Quick start

This guide runs SprigDB on your own machine, then connects to it with an ordinary MySQL client. It takes about ten minutes, most of it the first build.

SprigDB stores its data in its own storage engine, on the node's local disk. There is no other database to install. The only other moving part is etcd, which holds the control plane.

## What you need

- **Rust.** `rust-toolchain.toml` pins the version, and rustup installs it on first use.
- **protoc and libclang.** The build needs them (on Debian or Ubuntu: `protobuf-compiler` and `libclang-dev`).
- **Docker**, to run etcd in a container.
- `curl`, `jq` and `openssl`.
- A **MySQL or MariaDB client**: `mysql`, `mariadb`, or any GUI that speaks the MySQL protocol.

## 1. Build SprigDB

```sh
cargo build -p sprigdb -p sprigctl
```

This builds the server, `target/debug/sprigdb`, and the admin tool, `target/debug/sprigctl`.

## 2. Make development certificates

The local stack reads a server certificate from `deploy/compose/gateway-certs/`. If that folder has no `server.pem` yet, make a CA and a certificate for `localhost` and `127.0.0.1` once:

```sh
cd deploy/compose/gateway-certs
openssl req -x509 -newkey rsa:2048 -nodes -days 3650 -subj "/CN=SprigDB dev CA" \
  -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign,cRLSign" \
  -keyout ca-key.pem -out ca.pem
openssl req -newkey rsa:2048 -nodes -subj "/CN=localhost" -keyout server-key.pem -out server.csr
printf 'subjectAltName=DNS:localhost,IP:127.0.0.1\nextendedKeyUsage=serverAuth\n' > server.ext
openssl x509 -req -in server.csr -CA ca.pem -CAkey ca-key.pem -CAcreateserial \
  -days 825 -extfile server.ext -out server.pem
rm -f server.csr server.ext ca.srl
cd -
```

These certificates are for local development only.

## 3. Start a node

```sh
tools/live/stack.sh up 1
```

This starts etcd in a container, a controller, and one gateway. The gateway is the SprigDB node: it runs every protocol and keeps its data in its own engine directory under `target/live-stack/`. `stack.sh status` shows what is running, and `stack.sh down` stops it all.

`tools/live/stack.sh up 3` starts three gateways instead. Each tenant's data is then copied to all three over Raft, and a node can stop without losing data.

## 4. Create a tenant

```sh
tools/live/stack.sh tenant acme
```

This creates the tenant `acme` and its user `app`, with the password `sprig-live-app`. A login names its tenant: `acme.app` is user `app` of tenant `acme`.

## 5. Connect

The stack's ports are on 127.0.0.1, from a base of 45000. The first gateway listens as MySQL 8.4 on port 45106 and as MariaDB on 45107. `tools/live/stack.sh env acme` prints every address.

```sh
mysql -h 127.0.0.1 -P 45106 -u acme.app -psprig-live-app \
      --ssl-mode=VERIFY_IDENTITY --ssl-ca=deploy/compose/gateway-certs/ca.pem
```

```sql
CREATE DATABASE shop;
USE shop;
CREATE TABLE orders (id INT PRIMARY KEY, status VARCHAR(20), total DECIMAL(10,2));
INSERT INTO orders VALUES (1, 'paid', 42.50), (2, 'open', 18.00);
SELECT status, COUNT(*), SUM(total) FROM orders GROUP BY status;
```

From here on, it's a database. Tenants are isolated from each other: a second tenant's users see none of `acme`'s databases.

The same node also speaks Redis on 45109, MongoDB on 45104, Kafka on 45102, AMQP on 45105, Bolt on 45100 and HTTP on 45101. See [Connect to SprigDB](../connect/overview.md).

The password `sprig-live-app` is for local development only. Never reuse it.

## 6. Look around in Studio and `sprig`

**Studio** is SprigDB's browser workspace. The gateway serves it on its HTTP listener when Studio was built (`pnpm build` in `studio/`) before the server. Open <http://127.0.0.1:45101/studio> and sign in as `acme.app`.

**`sprig`** is the terminal shell: a full-screen interface, or a scriptable command line.

```sh
cargo run -p sprig-shell --bin sprig -- --url http://127.0.0.1:45101 -u acme.app login
cargo run -p sprig-shell --bin sprig
```

Press `Ctrl-K` in either for the command palette.

## 7. Stop

```sh
tools/live/stack.sh down      # stop the processes and etcd
tools/live/stack.sh purge     # also delete target/live-stack and its data
```

## Where next

- [Your first tenant](first-tenant.md): administrators, users, grants and settings.
- [Settings](../reference/settings.md): what you can tune, at which scope.
- [Error codes](../reference/errors.md): what an error means and what to do.
- [Developing SprigDB](../operate/development.md): the other environments, running a single role, and the tests.
