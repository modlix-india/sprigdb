# SprigDB drivers

Drivers for SprigDB's native protocol on port 54726, one folder per language. They live outside the server's Cargo workspace: building the server never builds them, and their dependencies never reach the server's `Cargo.lock`.

| Folder | Language | Interface | How it reaches the protocol | State |
|---|---|---|---|---|
| `../crates/sprig-driver` | Rust | `Connection`, `Session`, `Pool` | the core implementation | ships |
| `typescript/` | TypeScript, Node.js | a promise API like `mysql2`'s | the Rust core through napi-rs | conformance 5/5, the smart driver (SE2495), live smoke |
| `python/` | Python | DB-API 2.0 | the Rust core through PyO3, built with maturin | conformance 5/5, the smart driver (SE2495), live smoke |
| `java/` | Java | JDBC 4.2 | its own implementation of the protocol | conformance 5/5, the smart driver (SE2495), live smoke |
| `go/` | Go | `database/sql` | its own implementation of the protocol | conformance 5/5, the smart driver (SE2495), live smoke |
| `conformance/` | any | recorded cases every driver runs | | 5 cases |

None is published to a package registry yet; build them from here.

- **One protocol reference.** Every driver is written from [the native protocol reference](../docs/connect/native-protocol.md) and the [conformance cases](conformance/README.md) only.
- **TypeScript and Python** depend on `crates/sprig-driver` by path, each with its own `Cargo.toml` and `Cargo.lock`.
- **Java and Go** implement the frames, the protobuf messages and row format v1 themselves, so their users need no native library.

## Toolchains

Driver builds run on build VM 1 only, with toolchains installed under `/build` for the build user, not system-wide. Each is recorded here when it is installed: the version, where it lives and the commands used.

| Toolchain | For | Version | Where |
|---|---|---|---|
| Rust (the repository's `rust-toolchain.toml`) | Rust, TypeScript, Python | as the server | the VM's shared toolchain |
| Node.js and npm | TypeScript (napi-rs's CLI comes from `typescript/package.json`) | Node v26.15.0, npm 11.21.3 | `/build/drivers-tools/node` |
| Python venv with maturin | Python | Python 3.12.3 (the VM's), maturin 1.16.0 | `/build/drivers-tools/py` |
| Eclipse Temurin JDK | Java | 25.0.5.1 LTS | `/build/drivers-tools/jdk` |
| Apache Maven | Java | 3.9.16 | `/build/drivers-tools/maven` |
| Go | Go | go1.27.5 | `/build/drivers-tools/go` |

Installed on 10 Dec 2026 with [`install-toolchains.sh`](install-toolchains.sh) (`bash install-toolchains.sh /build/drivers-tools`): it downloads each release archive for the machine's CPU from its project's site and unpacks it under the given folder, and makes a Python venv with maturin from PyPI. It writes `env.sh` there, which puts the tools on `PATH` and keeps the Go module and npm caches in the same folder. Source it before a driver build: `. /build/drivers-tools/env.sh`.

Approved dependencies (Kiran, 10 Dec 2026): napi-rs for `typescript/` only; PyO3 and maturin for `python/` only; a JDK and Maven for `java/`; a Go toolchain for `go/`. Anything else new needs approval first.
