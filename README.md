# grape-core

Composable Go agent SDK on [tRPC-Agent-Go](https://github.com/trpc-group/trpc-agent-go).

```go
import (
    "github.com/lookerjin/grape-core/agent"
    "github.com/lookerjin/grape-core/config"
    trpcruntime "github.com/lookerjin/grape-core/runtime/trpc"
)
```

The module path is `github.com/lookerjin/grape-core`. The `go` line is `1.27.0`. `runtime/trpc` uses SQLite through `github.com/mattn/go-sqlite3`, so builds need cgo and a C compiler. This module is not cgo-free.

```bash
go build ./...
go vet ./...
go test ./...
```

```bash
go run ./examples/basic
go run ./examples/coding
go run ./examples/research
go run ./examples/extensions ./path/to/plugin
```

Research reads two local latency reports through a custom tool, loads a comparison skill and prints the measured change. It always uses an offline model. Coding edits a disposable fixture, runs its Go test and delegates the result to a reviewer. Its default command uses the managed sandbox. For the scripted fixture only, explicitly set `GRAPE_FIXTURE_HOST_TEST=1` to run that test on the host with isolation `none`. The example exits nonzero if verification fails.

Basic and Coding use a mock model unless `GRAPE_REAL_MODEL=1`. A real call also needs `MODEL_API_KEY` and, for a non-default endpoint, `MODEL_BASE_URL`. Keys stay in the environment named by `model.api_key_env`.

## Data directory

- Linux, macOS, and Windows: `~/.grape-core` (`os.UserHomeDir()` + `filepath.Join()`)

Sessions, plugin installs, memory notes, and the optional journal live under that directory unless config paths override them.

## Safety

`workspace_write` with `sandbox.mode: managed` runs commands through the tRPC OS sandbox after a preflight. Failure returns `agent.ErrSandboxUnavailable` and does not fall back to a host shell. `danger_full_access` is explicit and reports isolation `none`.

Linux bubblewrap was exercised here. Writes outside the workspace grant are denied, and restricted networking cannot reach a host loopback listener. Existing sensitive directories (such as `~/.ssh` and the grape-core data directory) are masked with `WithNoAccessPaths` and listed in `Capabilities.SensitivePathsMasked`. Ordinary host files stay readable, so `FilesystemIsolation` is false. macOS Seatbelt was not executed here. Windows managed sandbox is unsupported. See [docs/sandbox.md](docs/sandbox.md).

Memory and evolution are off by default. Goal mode is per request (`agent.ModeGoal`) and uses the tRPC goal extension with `goal.max_iterations` as the retry budget. Tool calls are authorized by the tRPC per-run permission policy. Shell hooks run through the sandbox executor only after `hooks.allow` lists the plugin hook key, or the embedder passes them in `Options.Hooks`. Stdio MCP does not use that policy for process launch: it starts on the host with isolation `none`, and only when that server is granted `trust: host`. On Unix the process gets a minimal environment via `env -i`; on Windows a temporary adapter scrubs non-allowlisted host environment variables snapshotted at launch to empty values before `CreateProcessW` (because upstream `trpc-mcp-go@v0.0.21` re-reads `os.Environ()` at start, this does not guarantee absolute isolation against concurrent host `os.Setenv` mutations until upstream adds `CleanEnv`). A URL without `transport` is treated as HTTP (`sse` or `streamable`), not stdio. Workspace file tools reject absolute symlinks even when the target stays inside the workspace.

## Docs

- [docs/architecture.md](docs/architecture.md)
- [docs/api.md](docs/api.md)
- [docs/plugins.md](docs/plugins.md)
- [docs/sandbox.md](docs/sandbox.md)
- [docs/design-spec.md](docs/design-spec.md)
