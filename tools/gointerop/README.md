# `client-go` ↔ `client-rust` Live Wire-Interop Helper (`dulao5/client-rust#43`)

Small Go program built against the pinned `client-go` v2 baseline (`v2.0.8-0.20260803075849-c3b50791b9fb`, as pinned by TiDB v8.5.8) used by `tests/go_interop_tests.rs` to produce real `client-go` leftover locks (crashed 2PC, committed-primary/uncommitted-secondary 2PC, full & partial crashed async-commit, crashed pessimistic locks, 1PC commits) and verify cross-client recovery in both directions against a live API V2 3-TiKV cluster.

## Building / Running

`tests/go_interop_tests.rs` compiles this helper once per test process (reusing a local `CLIENT_GO_DIR` checkout at `c3b50791b9fb02f3a880508867d804a37da98e01` via a temporary `-modfile` when present, or the committed `go.mod` / `go.sum` directly in CI).
