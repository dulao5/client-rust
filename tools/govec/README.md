# `client-rust` `govec` Differential Vector Generator

Generates ground-truth differential JSONL vectors from the pinned `client-go` v2 baseline (`c3b50791b9fb02f3a880508867d804a37da98e01`, as pinned by TiDB v8.5.8) for replay inside Rust unit tests (`cargo test --lib --no-default-features`).

## Domains

| File | `client-go` source | Rust replay test |
|---|---|---|
| `tests/vectors/client_go_v2/backoff.jsonl` (165 vectors) | `config/retry/{config,backoff}.go` (`Backoffer`, `newBackoffFn`, `isSleepExcluded`, `Fork`, `longestSleepCfg`) | `src/backoff.rs::test::govec_replay_backoff_vectors` |
| `tests/vectors/client_go_v2/region_error.jsonl` (22 vectors) | `internal/locate/region_request.go:1789-2107` (`RegionRequestSender.onRegionError`) | `src/request/plan.rs::test::govec_replay_region_error_vectors`, `src/transaction/copr_sender.rs::tests::govec_replay_cop_sender_region_error_vectors` |
| `tests/vectors/client_go_v2/key_encoding.jsonl` (102 vectors) | `util/codec/bytes.go`, `internal/apicodec/codec_v2.go` (`EncodeBytes`, `DecodeBytes`, `NewCodecV2`, `EncodeKey`, `EncodeRange`, `EncodeRegionRange`) | `src/kv/codec.rs::test::govec_replay_memcomparable_key_vectors`, `src/request/keyspace.rs::tests::govec_replay_keyspace_encoding_vectors` |
| `tests/vectors/client_go_v2/oracle.jsonl` (31 vectors) | `oracle/oracle.go`, `oracle/oracles/pd.go` (`ComposeTS`, `ExtractPhysical`, `ExtractLogical`, `ValidateReadTS`, `GetStaleTimestamp`) | `src/pd/low_resolution_ts.rs::tests::govec_replay_oracle_vectors` |
| `tests/vectors/client_go_v2/replica_selector.jsonl` (34 vectors) | `internal/locate/replica_selector.go`, `internal/locate/store_cache.go` (`ReplicaSelectMixedStrategy`, `calculateScore`, `IsLabelsMatch`, `onNotLeader`, `onReadReqConfigurableTimeout`, `onRegionNotFound`, `onFlashbackInProgress`, `onDataIsNotReady`; stale reads: `nextForReplicaReadMixed` with `isStaleRead` after `tikvrpc.Request.EnableStaleWithMixedReplicaRead` / `DisableStaleReadMeetLock`) | `src/request/replica.rs::tests::govec_replay_replica_selector_vectors` |
| `tests/vectors/client_go_v2/send_sequence.jsonl` (53 vectors) | `internal/locate/region_request.go` (`sendReqState.next`, `onSendFail`, `onRegionError`), `internal/locate/replica_selector.go`: one `SendReqCtx` that gets a row of different replies, with every attempt, wait and cache effect. A case holds all the traces client-go can take (it picks among equal replicas at random) | `src/transaction/copr_sender/tests/send_sequence.rs::govec_replay_send_sequence_vectors` |
| `tests/vectors/client_go_v2/lock_resolver.jsonl` (25 vectors) | `txnkv/txnlock/lock_resolver.go` (`ResolveLocksWithOpts`, `getTxnStatusFromLock`, `resolveAsyncCommitLock`, `checkAllSecondaries`, `resolveLock`, `resolvePessimisticLock`) | `src/transaction/lock.rs::tests::govec_replay_lock_resolver_vectors` |

## Regenerating & Checking

```bash
CLIENT_GO_DIR=/path/to/client-go ./tools/govec/generate.sh
CLIENT_GO_DIR=/path/to/client-go ./tools/govec/generate.sh --check
```

`generate.sh` verifies that `CLIENT_GO_DIR` is checked out at `c3b50791b9fb02f3a880508867d804a37da98e01`, runs the Go generator against that local checkout via a temporary `-modfile` (reusing `client-go`'s `go.sum`), and rewrites `tests/vectors/client_go_v2/*.jsonl` deterministically (`--check` regenerates into a temp directory and diffs byte-for-byte). Rust CI replays the committed JSONL files directly without requiring a Go toolchain.
