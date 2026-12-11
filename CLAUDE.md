# SprigDB: read this first

SprigDB is a converged, multi-model database written in Rust. Its own storage engine speaks MySQL 8.4 (3306), MariaDB 11.8 (3307), MongoDB, Redis, AMQP, Kafka, Bolt and its own native protocol (54726, SDSQL). It is built in staged alphas: single node, N1 (copies and failover), N2 (big tenants and sharding), N3 (several data centres), then 1.0.

## Before you start any work, read

1. `../sprigdb-plan/learnings.md`: one-line lessons from past mistakes. Don't repeat them.
2. `../sprigdb-plan/IMPOSSIBLE.md`: work that was tried and didn't meet its gate. Check it before you start on any of those areas.
3. Your own brief (`target/delegate/<name>/` or the lead's prompt), then `target/delegate/RULES.md` for landing rules.

The live state of the run (agents, crons, OCI windows) is in `target/lead-handoff.md`. It is a log, not a rule book: lessons belong in learnings.md.

## Where things are

- Code is in this repo: `crates/` (the server workspace), `drivers/` (outside the workspace, so driver dependencies never enter the server build), `studio/`, `docs/` (user docs, checked by `docs-gen --check` and `docs/pack.sha256`), `deploy/`, `tools/`.
- Design is in `../sprigdb-plan`: `hld/`, `lld/chapters/` (follow `lld/WRITING-GUIDE.md`), `decisions/` (one file per area, numbered decisions with a Response line for Kiran), `reports/`.
- Release gates ("done when") are in LLD chapter 48 (`48-release-plan.md`) and chapter 61 (`61-multi-node.md`).

## Hard rules (Kiran's)

- Never run a git command that writes: no commit, push, add, stash, reset, checkout, branch or worktree. Kiran reviews and commits everything. Read-only git is fine.
- Use nothing from Modlix except KIRun. Never copy, translate or port MariaDB source code: the engine is clean-room, from prose specs (SE70).
- Never publish claude.ai artifacts or Claude Docs for SprigDB. Reports and pages go in `../sprigdb-plan/reports/`.
- Don't implement a new idea or add a dependency, toolchain or download without asking Kiran. Decide everything else yourself and record it as a decision with what he could choose instead.
- Never cut or park scope to meet a date.
- Never touch Kiran's own Docker containers or Modlix dev/stage hosts.

## How a piece of work is done

1. **Write "done when" before code.** Give pass/fail items with numbers: the gate it serves (LLD 48/61), the measuring method (what to compare against, client transport, threads, number of A/B pairs with a base-vs-base control), and the machine. If the gate doesn't say how it is measured, write the method down and flag it for Kiran before running, not after.
2. **Tests first.** Write the tests or the differential script that prove the done-when items, and check they fail on the current code. Then build until they pass. A bug fix starts with a test that fails on the old code. A failing sim seed becomes a stored regression.
3. **Build on the build VMs** with `target/remote-build.sh run <agent> <tree> -- '<cmd>'`. Use `target/heavy-lock.sh` only for macOS-only steps.
4. **Gate the exact tree you land**: fmt, `cargo clippy --all-targets -- -D warnings` on touched crates, unit and live tests, sims at their stated seed count, and docs regeneration when docs or metrics changed.
5. **Land** per `target/delegate/RULES.md`: base check, removed-lines review, regenerate generated files on current shared, then grep for markers after landing.
6. **Report**: cause, fix, before/after numbers against the done-when items, tests, decision numbers, what's left, and a "Docs impact" section. Build agents don't edit the HLD or LLD books; doc-sync does.

## Keep the two lists current

- **learnings.md:** when Kiran or the lead corrects, undoes or reruns your work, or you find you broke a rule that cost time, add one line: date, what went wrong, the rule now. Keep it to one line; if a lesson replaces an older one, edit that line instead.
- **IMPOSSIBLE.md:** when you stop without meeting a done-when item after a real attempt, add a row: the gate, the best result, the cause if known, the type (real limit, inherited limit or verification gap) and what to try next. Remove the row when a later run passes, and cite that run.
