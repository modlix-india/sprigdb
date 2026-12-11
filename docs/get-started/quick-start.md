---
title: Quick start
audience: [user, dba, operator]
sidebar:
  order: 1
---

# Quick start

This guide runs one SprigDB node on your machine and connects to it with the clients you already have: `mysql`, `mongosh`, `redis-cli` and a Kafka client. From a container image or a tarball it takes a few minutes, with nothing else to install.

SprigDB is not ready for production. One node has no copies of its data; use it to try SprigDB, not to keep data you need.

## Start a node

### From the container image

On any machine with Docker:

```sh
docker run --name sprigdb -v sprigdb-data:/var/lib/sprigdb \
  -p 127.0.0.1:3306:3306 -p 127.0.0.1:3307:3307 -p 127.0.0.1:27017:27017 \
  -p 127.0.0.1:6379:6379 -p 127.0.0.1:9092:9092 -p 127.0.0.1:8080:8080 \
  sprigdb:quickstart
```

Add `-p 127.0.0.1:5672:5672 -p 127.0.0.1:7687:7687` for AMQP and Bolt. Add `-d` to run it in the background; `docker logs sprigdb` then shows what it printed.

The `127.0.0.1:` in each `-p` keeps the ports on your own machine. Keep it: inside the container the node listens on every address, and because Docker's port forwarding makes your own browser look like another host, the image lets Studio take passwords over plain HTTP.

### From the tarball

On Linux with glibc 2.36 or newer (Debian 12, Ubuntu 23.04 or later). Each tarball is for one architecture, arm64 or x86-64; `build.sh` makes the one for the machine it runs on:

```sh
tar xzf sprigdb-0.0.1-linux-arm64.tar.gz
cd sprigdb-0.0.1-linux-arm64
./bin/sprigdb-quickstart
```

The client ports listen on 127.0.0.1 only. `SPRIGDB_QS_BIND=0.0.0.0` opens them to the network, and `SPRIGDB_QS_PORTS=mysql=13306,redis=16379` moves ports that are already taken. `./bin/sprigdb-quickstart --help` lists every option.

### Where the image and the tarball come from

They aren't published yet. Build both on a Linux machine with Docker, from the repository root:

```sh
deploy/quickstart/build.sh
```

It compiles SprigDB in a Debian 12 container, then writes `target/quickstart/sprigdb-<version>-linux-<arch>.tar.gz` and the image `sprigdb:quickstart`. The image and the tarball hold the same files: `sprigdb`, `sprigctl`, etcd, and the `sprigdb-quickstart` script.

### What starts

`sprigdb-quickstart` starts four processes, all on this machine: etcd, which holds the control plane's state; a controller; one SprigDB node, which runs every protocol and keeps the data in its own storage engine; and a worker, for sinks and schedules. On the first start it creates the tenant `demo` with the user `demo.app` and a random password, then prints how to connect:

```text
  SprigDB is running: one node, ready in 6 s. Not for production.

  Tenant demo, user demo.app, password 3f9c2a...
  (kept in /var/lib/sprigdb/quickstart/password)

  MySQL 8.4    mysql -h 127.0.0.1 -P 3306 -u demo.app -p'3f9c2a...'
  ...
```

A login names its tenant: `demo.app` is user `app` of tenant `demo`. Set `SPRIGDB_QS_PASSWORD` on the first start to choose the password instead. The data, logs and password stay in the data directory (`/var/lib/sprigdb` in the image, `./sprigdb-data` for the tarball), and the next start picks them up.

The node encrypts its data. For a quick start it keeps its key-encryption key in the data directory (`kek.key`) and logs a warning; anything beyond a trial should keep the key elsewhere, as [Encryption at rest](../security/encryption-at-rest.md) explains. With the image, for example: make a key once with `openssl rand -hex 32 > sprigdb-kek`, then add `-v "$PWD/sprigdb-kek:/run/secrets/sprigdb-kek:ro" -e SPRIGDB_KEK_FILE=/run/secrets/sprigdb-kek` to `docker run` on a new data volume.

## Connect

Use the password the node printed. The ports are the usual ones for each protocol.

**MySQL or MariaDB.** Port 3306 answers as MySQL 8.4, port 3307 as MariaDB 11.8:

```sh
mysql -h 127.0.0.1 -P 3306 -u demo.app -p'<password>'
```

```sql
CREATE DATABASE shop;
USE shop;
CREATE TABLE orders (id INT PRIMARY KEY, status VARCHAR(20), total DECIMAL(10,2));
INSERT INTO orders VALUES (1, 'paid', 42.50), (2, 'open', 18.00);
SELECT status, COUNT(*), SUM(total) FROM orders GROUP BY status;
```

**MongoDB:**

```sh
mongosh "mongodb://demo.app:<password>@127.0.0.1:27017/shop?authSource=admin"
```

```js
db.events.insertOne({ type: "order.paid", order: 1 })
db.events.find()
```

**Redis:**

```sh
redis-cli -h 127.0.0.1 -p 6379 --user demo.app --pass '<password>'
```

```text
SET greeting hello
GET greeting
```

**Every model from SQL.** On the SQL ports the same data reads, and writes, as tables. The Redis keys are tables of the database `redis` (made at the tenant's first Redis login), the collection is a table with a JSON `doc` column, and the `CALL sprig.kv_*` procedures run Redis commands:

```sql
SELECT k, CAST(v AS CHAR) FROM redis.db0;
CALL sprig.kv_set('redis.db0', 'greeting', 'hi');
SELECT JSON_VALUE(doc, '$.type') FROM shop.events;
INSERT INTO shop.events (doc) VALUES ('{"type": "order.open", "order": 2}');
```

Graphs, streams and queues work the same way. See [SDSQL for each model](../connect/native.md#sdsql-for-each-model) and [Cross-model queries](../data-models/cross-model-queries.md).

**Kafka.** A topic is a stream, named `<database>.<stream>`, and isn't created by producing to it. Create one in SQL first:

```sql
CREATE STREAM shop.order_events PARTITIONS 1;
```

Then produce and consume with any Kafka client, logging in with SASL as `demo.app`. With `kcat`:

```sh
echo '{"type":"order.paid"}' | kcat -b 127.0.0.1:9092 -X security.protocol=SASL_PLAINTEXT \
  -X sasl.mechanisms=SCRAM-SHA-256 -X sasl.username=demo.app -X sasl.password='<password>' \
  -P -t shop.order_events
kcat -b 127.0.0.1:9092 -X security.protocol=SASL_PLAINTEXT \
  -X sasl.mechanisms=SCRAM-SHA-256 -X sasl.username=demo.app -X sasl.password='<password>' \
  -C -t shop.order_events -o beginning -e
```

With Kafka's own scripts, put the login in a properties file:

```properties
security.protocol=SASL_PLAINTEXT
sasl.mechanism=SCRAM-SHA-256
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="demo.app" password="<password>";
```

```sh
kafka-console-producer.sh --bootstrap-server 127.0.0.1:9092 --producer.config client.properties --topic shop.order_events
```

Kafka clients connect to the address the node advertises, 127.0.0.1 by default. If your client reaches the node by another name, start it with `SPRIGDB_QS_ADVERTISE=<that name>`.

The same node also speaks AMQP on 5672 and Bolt on 7687, with the same login. See [Connect to SprigDB](../connect/overview.md) for every protocol, and for drivers in your language, [Connect from code](connect-from-code.md).

SprigDB's own protocol, on port 54726 (for `sprig --protocol native` and SprigDB's drivers), is off by default, and the quick start leaves it off. See [Native protocol](../connect/native.md) to turn it on.

TLS is optional on the SQL, MongoDB, Redis and Bolt ports, with a development certificate the node made for itself. These quick-start defaults are for trying SprigDB on your own machine only.

## Look around in Studio and `sprig`

**Studio** is SprigDB's browser workspace. The node serves it on its HTTP port when the build included it (`pnpm build` in `studio/` before the build): open <http://127.0.0.1:8080/studio> and sign in as `demo.app`.

**`sprig`** is the terminal shell, a full-screen interface or a scriptable command line:

```sh
cargo run -p sprig-shell --bin sprig -- --url http://127.0.0.1:8080 -u demo.app login
cargo run -p sprig-shell --bin sprig
```

**`sprigctl`**, the admin tool, is in the image and the tarball. In the container: `docker exec sprigdb sprigctl tenant list`.

## Stop, start again, remove

- Stop with Ctrl-C, or `docker stop sprigdb`. Every process stops cleanly and the data stays.
- Start again with `docker start -a sprigdb`, or `./bin/sprigdb-quickstart`.
- Remove everything with `docker rm sprigdb && docker volume rm sprigdb-data`, or by deleting `./sprigdb-data`.

## Run from source

Developers can build SprigDB and run it with the live stack script instead. It uses other ports (from 45000), so it can run beside the quick-start node, and it can start three nodes that replicate each tenant over Raft. This is the stack the [first tenant](first-tenant.md) walk-through and the [Studio tour](studio-tour.md) use.

### What you need

- **Rust.** `rust-toolchain.toml` pins the version, and rustup installs it on first use.
- **protoc and libclang.** The build needs them (on Debian or Ubuntu: `protobuf-compiler` and `libclang-dev`).
- **Docker**, to run etcd in a container.
- `curl`, `jq` and `openssl`.
- A **MySQL or MariaDB client**: `mysql`, `mariadb`, or any GUI that speaks the MySQL protocol.

### 1. Build SprigDB

```sh
cargo build -p sprigdb -p sprigctl
```

This builds the server, `target/debug/sprigdb`, and the admin tool, `target/debug/sprigctl`.

### 2. Make development certificates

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

### 3. Start a node

```sh
tools/live/stack.sh up 1
```

This starts etcd in a container, a controller, and one gateway. The gateway is the SprigDB node: it runs every protocol and keeps its data in its own engine directory under `target/live-stack/`. `stack.sh status` shows what is running, and `stack.sh down` stops it all.

`tools/live/stack.sh up 3` starts three gateways instead. Each tenant's data is then copied to all three over Raft, and a node can stop without losing data.

### 4. Create a tenant

```sh
tools/live/stack.sh tenant acme
```

This creates the tenant `acme` and its user `app`, with the password `sprig-live-app`. A login names its tenant: `acme.app` is user `app` of tenant `acme`.

### 5. Connect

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

The same node also speaks Redis on 45109, MongoDB on 45104, Kafka on 45102, AMQP on 45105, Bolt on 45100, HTTP on 45101 and the native protocol on 45110 (the stack turns it on; a node's default is off). See [Connect to SprigDB](../connect/overview.md).

The password `sprig-live-app` is for local development only. Never reuse it.

### 6. Look around in Studio and `sprig`

**Studio** is SprigDB's browser workspace. The gateway serves it on its HTTP listener when Studio was built (`pnpm build` in `studio/`) before the server. Open <http://127.0.0.1:45101/studio> and sign in as `acme.app`.

**`sprig`** is the terminal shell: a full-screen interface, or a scriptable command line.

```sh
cargo run -p sprig-shell --bin sprig -- --url http://127.0.0.1:45101 -u acme.app login
cargo run -p sprig-shell --bin sprig
```

Press `Ctrl-K` in either for the command palette.

### 7. Stop

```sh
tools/live/stack.sh down      # stop the processes and etcd
tools/live/stack.sh purge     # also delete target/live-stack and its data
```

## Where next

- [Your first tenant](first-tenant.md): administrators, users, grants and settings.
- [Settings](../reference/settings.md): what you can tune, at which scope.
- [Error codes](../reference/errors.md): what an error means and what to do.
- [Developing SprigDB](../operate/development.md): the other environments, running a single role, and the tests.
