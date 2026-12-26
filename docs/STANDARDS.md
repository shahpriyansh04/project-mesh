# Code standards

These rules apply to every change. CI enforces what a tool can check; review covers the rest.

## Go

- `make check` must pass: `gofmt`, `goimports`, `go vet`, `golangci-lint`, `go test -race`.
- Each package has one job and a package comment that states it. Packages depend on the interfaces in `internal/core`, not on each other's internals. The allowed imports are listed in [ARCHITECTURE.md](ARCHITECTURE.md).
- Export only what another package uses. Document every exported name.
- Pass dependencies through a constructor (`New(Options)` or `New(deps...)`). No global mutable state and no `init` side effects beyond registration tables.
- `context.Context` is the first parameter of anything that blocks. Never store it in a struct.
- Wrap errors with `%w` and say what was being done. Match with `errors.Is`. Handle or return an error, never both log and return it. Ignore one only as `_ =` with a reason.
- Every goroutine has an owner that can stop it and wait for it. Long-lived components have `Run(ctx) error`, or `Start` and `Close`. `Close` returns after all goroutines have ended.
- Never hold a mutex across I/O, a channel send that can block, or a callback.
- Log with `log/slog`, using key-value pairs. Never log bodies, header values, idempotency keys, tokens or keys.
- Comments explain why. Do not narrate the code or its history.
- `//nolint` names the linter and gives a reason.
- Code runs on macOS, Windows and Linux: use `path/filepath` for files, no Unix-only signals or permissions logic.
- Functions stay under a cyclomatic complexity of 20.

## Tests

- Test behavior through the package's API. Use tables where cases share a shape.
- No fixed sleeps to wait for something: poll with a deadline, or inject a clock (`testing/synctest` is available).
- Listen on port 0, write to `t.TempDir()`, and never depend on test order.
- A test that finds a bug stays as a regression test. Never skip or weaken a test to make it pass.

## TypeScript

- `strict` mode, no `any`, no unchecked non-null assertions. ESLint and `tsc` pass without warnings.
- Function components and hooks. One API client module owns all network calls and types.
- Accessible by default: labels, keyboard use, visible focus, and no meaning carried by color alone.

## Other languages

- Python: standard library, type hints, 4 spaces. Node: standard library, ES modules. Java: JDK only, one source file.

## Git

- Commit messages: imperative subject of at most 72 characters, prefixed with the package (`raft: persist the vote before replying`). The body says why.
- One concern per commit. Never commit generated output other than `internal/gen` and `internal/control/dist`.
- After editing `proto/`, run `make proto` and commit the result.
