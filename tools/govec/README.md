# `client-rust` `govec` Differential Vector Generator

Generates ground-truth differential JSONL vectors from the pinned `client-go` v2 baseline (`c3b50791b9fb02f3a880508867d804a37da98e01`, as pinned by TiDB v8.5.8) for replay inside Rust unit tests (`cargo test --lib --no-default-features`).

## Domains

| File | `client-go` source | Rust replay test |
|---|---|---|
| `tests/vectors/client_go_v2/backoff.jsonl` (115 vectors) | `config/retry/{config,backoff}.go` (`Backoffer`, `newBackoffFn`, `isSleepExcluded`, `Fork`, `longestSleepCfg`) | `src/backoff.rs::tests::govec_replay_backoff_vectors` |
| `tests/vectors/client_go_v2/region_error.jsonl` (22 vectors) | `internal/locate/region_request.go:1789-2107` (`RegionRequestSender.onRegionError`) | `src/request/plan.rs::test::govec_replay_region_error_vectors` |

## Regenerating

```bash
CLIENT_GO_DIR=/path/to/client-go ./tools/govec/generate.sh
```

`generate.sh` verifies that `CLIENT_GO_DIR` is checked out at `c3b50791b9fb02f3a880508867d804a37da98e01`, runs the Go generator against that local checkout via a temporary `-modfile` (reusing `client-go`'s `go.sum`), and rewrites `tests/vectors/client_go_v2/*.jsonl`. Rust CI replays the committed JSONL files directly without requiring a Go toolchain.
