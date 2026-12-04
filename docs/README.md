---
title: SprigDB documentation
audience: [user, dba, operator]
---

# SprigDB documentation

SprigDB is a multi-tenant database with its own storage engine. Applications connect to it as they would to MySQL 8.4, MariaDB, MongoDB, Redis, Kafka, RabbitMQ or a graph database, and every protocol reads and writes the same data. SprigDB replicates each tenant's data over Raft, places it on its nodes, and creates indexes from the queries it sees.

These pages document the release they ship with. The same pages are:
- browsable on the website;
- downloadable as a PDF;
- searchable inside Studio and by SprigDB's assistants, through the docs index that every release loads.

## Who each page is for

Every page's front matter names its audience:

| Audience | Who |
|---|---|
| `user` | People writing applications and queries against SprigDB |
| `dba` | People who look after a tenant's data: schema, indexes, access, performance |
| `operator` | People who run SprigDB itself: clusters, data centres, upgrades, failover |

## Layout

| Folder | What |
|---|---|
| `concepts/` | How SprigDB works |
| `get-started/` | Running it and connecting for the first time |
| `connect/` | Each protocol: MySQL and MariaDB, MongoDB, Redis, Bolt, Kafka, AMQP, REST and gRPC |
| `sql/` | The statements SprigDB adds, and MySQL compatibility |
| `data-models/` | Documents, key-value, vectors, search, graphs, geospatial, streams, queues, sinks, logic, inheritance |
| `performance/` | Automatic indexing, plans, workload, sharding advice |
| `security/` | Accounts, grants, row-level security, TLS, API keys, residency |
| `operate/` | Deploying, nodes and clusters, data centres, failover, backups, upgrades, monitoring |
| `tools/` | Studio, `sprig`, `sprigctl`, searching the docs and the AI assistants |
| `troubleshooting/` | By symptom |
| `reference/` | Settings, error codes, metrics, the REST API and the command-line tools, **generated from the code**. Never edit these by hand |
| `errors-what-to-do.toml` | What each error code means and what to do about it; merged into `reference/errors.md` |
| `metrics-help.toml` | One-line descriptions of metrics; merged into `reference/metrics.md` |

## Keeping the reference current

```sh
SPRIG_DOCS_REGEN=1 cargo test -p sprigdb --test docs_settings   # settings, from the server binary
cargo run -p sprig-docs-gen                         # errors, metrics, API
cargo run -p sprig-docs-gen -- --sprigctl target/debug/sprigctl --sprig target/debug/sprig
cargo run -p sprig-docs-gen -- --check              # CI: fails if a page is stale
```

Two tests fail when the pages fall behind the code:
- `settings_reference_is_current` (in `sprigdb`) covers settings;
- `docs_reference_is_current` (in `sprig-docs-gen`) covers error codes, metrics and API routes.

## Tested examples

Examples marked ```` ```sql test ```` (with ```` ```text output ```` for the expected result, and ```` ```sql test-error ```` for statements that must fail) run against a real gateway:

```sh
tools/live/stack.sh up && tools/live/stack.sh tenant acme
SPRIG_PORT=45106 SPRIG_USER=acme.app SPRIG_PASSWORD=sprig-live-app docs/tests/run-examples.py   # every page; or name pages
```

The runner logs in to the engine-only stack of the [Quick start](get-started/quick-start.md) with those variables (without them, it tries `127.0.0.1:13306` as `acme.app`, the address of the development stack that went with the MariaDB backend).


The docs pack is these pages cut into chunks, each with its exact identifiers (error codes, error names, SQLSTATEs, setting keys) and an embedding from a small local model, BAAI/bge-small-en-v1.5. It lets Studio, the assistants and users search the docs offline. Building it twice from the same pages and model gives the same bytes.

```sh
scripts/fetch-embed-model.sh            # the model, pinned and checked, into target/models/
cargo run --release -p sprig-docs-gen --no-default-features --bin docs-pack -- \
    --model target/models/bge-small-en-v1.5 [--version 0.9.0] [--check-repro] [--write-hash]
cargo run --release -p sprig-docs-gen --no-default-features --bin docs-pack -- \
    eval --model target/models/bge-small-en-v1.5
```

The pack goes to `target/docs/sprig-docs-<version>.pack`; the tool prints its chunk count, size and SHA-256.

`docs/pack.sha256` names the pack these pages build: the SHA-256 of its contents without the embeddings, the model's digest, and the SHA-256 of the last pack built from these exact pages (empty when none was). The `sprigdb` binary compiles it in and checks the pack it serves against it (see [Docs search](tools/docs-search.md)). After any change under `docs/`, refresh it and check it in:

```sh
cargo run -p sprig-docs-gen --no-default-features --bin docs-pack -- hash
```

It needs no model and takes a few seconds. A test (`the_checked_in_pack_hash_is_current` in `sprig-docs-gen`) fails while the file is stale. `--write-hash` on a pack build also records that pack's SHA-256. `docs-pack verify --no-model` does the test's check from the command line, and `docs-pack verify --model <dir>` builds the pack and also says whether its bytes are the recorded ones.

A node checks a pack's contents and model, not only its bytes, because the pack is reproducible on one machine but not across machines: a build on another CPU or operating system rounds a few embedding values differently (between this laptop and the Linux build VM, 4,967 of about a million values differed by one step of half precision). At build time, `SPRIG_DOCS_PACK_SHA256=<hex>` sets the recorded pack SHA-256 (for a release that builds its pack elsewhere), and `none` compiles nothing in.

## Building the website and the PDF

```sh
cd site && pnpm install && pnpm build   # the website, into site/dist (copies docs/ first)
docs/pdf/build-pdf.sh                   # the PDF, into docs/pdf/build/SprigDB-Docs.pdf
```

The PDF needs pandoc 3.9 and typst 0.15. Links between pages, and to headings, point at the website, because heading names repeat across the book. The Pages workflow builds both and publishes the PDF beside the website.
