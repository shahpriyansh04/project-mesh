# Project Mesh

A small service mesh in Go. Read `docs/PRD.md` (what), `docs/AGENT_TASKS.md` (contracts of agent tasks), `docs/ARCHITECTURE.md` (contracts and package boundaries) and `docs/STANDARDS.md` (code rules) before changing code.

- `make check` runs formatting, lint and race tests. It must pass before a commit.
- `make build` builds `bin/mesh`; `make web` rebuilds the embedded dashboard; `make proto` regenerates `internal/gen`.
- Contracts live in `internal/core`, `proto/` and `docs/CONTROL_API.md`. Change them deliberately, with every user of them.
