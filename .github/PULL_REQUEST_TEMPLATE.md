<!--
Thanks for contributing to Protrus! Keep the title in Conventional Commits form,
e.g. `fix(gate): keep the serving revision when a candidate fails verification`.
PRs are squash-merged, so the title becomes the commit subject on `main`.
Delete any section that does not apply.
-->

## What & why

<!-- What does this change do, and what problem does it solve? Link the issue. -->

## Type of change

- [ ] `fix` — bug fix (no new API)
- [ ] `feat` — new capability (lifecycle, gates, isolation, worker/OCI, MCP, debug, data access)
- [ ] `perf` — performance, no observable behaviour change
- [ ] `docs` — documentation only
- [ ] `refactor` / `chore` / `test` / `ci` — no behaviour change

## Invariants (see CONTRIBUTING.md)

- [ ] **Protean parity** — every changed HTTP / MCP / config / error surface was checked against the
      Java Protean contract; any deliberate difference is recorded as `non-parity` in `docs/design/`
      (reason, user impact, migration, verification).
- [ ] **No gate bypass** — nothing deploys or launches an artifact without the signature and
      promotion gates; worker and OCI launches still re-verify.
- [ ] **Revision fencing** — a failed candidate never replaces the serving revision.
- [ ] **Capability boundary** — a module gets only what it was granted; no secret reaches argv,
      environment, container labels or logs.
- [ ] **No leftovers** — workers, containers, sockets and Docker test fixtures are cleaned up.

## Verification

```bash
cargo test --workspace
# OCI / Docker paths, when touched:
cargo test -p protrus-host --test mcp_scenarios -- --ignored
cargo test -p protrus-host --test async_host_composition -- --ignored
```

- [ ] `cargo test --workspace` passes (Docker-backed tests ran, or say why not)
- [ ] No new `cargo clippy --workspace --all-targets` warnings
- [ ] Docs updated if behaviour or configuration changed (`README.md`, `docs/guide/`, `docs/design/`)

## Related

<!-- Closes #123 -->
