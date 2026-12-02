# Oracle, TSO & Key/Keyspace Encoding Parity Spec (`dulao5/client-rust#43`)

Baseline: `client-go` `c3b50791b9fb02f3a880508867d804a37da98e01` (TiDB v8.5.8).

---

## 1. TSO Composition & Oracle (`src/timestamp.rs`, `src/pd/low_resolution_ts.rs`, `src/pd/safe_ts.rs`)

Mirrors `client-go/oracle/oracle.go` and `client-go/oracle/oracles/pd.go`.

### 1.1 TSO Bit Layout (`oracle/oracle.go:90-120`, `src/timestamp.rs`)

- **Shift & mask**: `PHYSICAL_SHIFT_BITS = 18`, `LOGICAL_MASK = (1 << 18) - 1` (`0x3_ffff`).
- `Timestamp::version()` computes `((physical as u64) << 18).wrapping_add(logical as u64)` (matching `oracle.ComposeTS(physical, logical)`).
- `Timestamp::from_version(v)` extracts `physical` (`v >> 18`) and `logical` (`v & 0x3_ffff`), matching `oracle.ExtractPhysical` / `oracle.ExtractLogical` for all valid PD-issued timestamps (`< i64::MAX`).
- `u64::MAX` (`MaxTS`) round-trips losslessly through `Timestamp::from_version(u64::MAX).version() == u64::MAX`.

### 1.2 `LowResolutionTs`, `ValidateReadTS` & `GetStaleTimestamp` (`oracle/oracles/pd.go:281-333, 607-714`, `src/pd/low_resolution_ts.rs`)

- **Monotonic cache (`set_last_ts`)**: records `(Timestamp, Instant::now())` only when `ts.version() > last.version()`, so out-of-order responses never regress the cached TSO.
- **Freshness window (`low_resolution_ts`)**: returns `Some(ts)` if `arrival.elapsed() < MAX_AGE` (`2 s`), else `None` (0 PD RPCs).
- **Opt-in periodic refresh**: disabled by default (`0` background PD RPCs); `set_update_interval` rejects `Duration::ZERO` (`"updateInterval must be > 0"`) and clamps positive intervals to `[10 ms, 60_000 ms]`.
- **`validate_read_ts(read_ts, is_stale_read)` (`pd.go:667-714`)**:
  1. `i64::MAX as u64 <= read_ts < u64::MAX` → `Err(Error::ReadTsOutOfRange { read_ts })` (0 PD RPCs).
  2. `read_ts == u64::MAX`: returns `Err(Error::LatestStaleRead)` when `is_stale_read == true`, else `Ok(())` (0 PD RPCs).
  3. `cached.version() >= read_ts` → `Ok(())` (0 PD RPCs).
  4. Otherwise issues a singleflight PD `GetTimestamp` RPC (`singleflight_fetch`, detached on the Tokio runtime so a single canceled waiter does not cancel sibling waiters), updates `last_ts`, and returns `Err(Error::FutureTsRead { read_ts, current_ts })` iff `read_ts > current_ts`.
- **`stale_ts(prev_seconds)` / `cached_stale_ts(prev_seconds)` (`pd.go:607-632`)**:
  - Rejects `physical_ms < 0 || (physical_ms as u64) / 1000 <= prev_seconds` with `"invalid prevSecond <prev_seconds>"`.
  - Computes `stale_ms = physical_ms + arrival.elapsed().as_millis() - prev_seconds * 1000`, validates `0 <= stale_ms <= (i64::MAX >> 18)`, and returns `(stale_ms as u64) << 18`.
  - `stale_ts` uses 0 PD RPCs when warm and 1 singleflight PD RPC on cold start.

### 1.3 `SafeTsCache` (`tikv/kv.go:755-820`, `src/pd/safe_ts.rs`)

- Tracks per-store `safe_ts` monotonically non-decreasing; rejects `u64::MAX` responses; preserves prior cached value on transient store RPC errors; opt-in background refresh starts/stops cleanly with 0 RPCs when disabled.

---

## 2. Key & API V2 Keyspace Encoding (`src/kv/codec.rs`, `src/request/keyspace.rs`)

Mirrors `client-go/util/codec/bytes.go` and `client-go/internal/apicodec/codec_v2.go`.

- **Memcomparable bytes (`util/codec/bytes.go:69`, `src/kv/codec.rs`)**:
  - Encodes in 8-byte groups with marker byte `0xff - pad` (`ENC_GROUP_SIZE = 8`, `ENC_MARKER = 0xff`), zero-padded to 8 bytes on the final group; strictly rejects truncated groups, invalid markers (`pad > 8`), and non-zero padding bytes.
- **API V2 keyspace prefixes (`internal/apicodec/codec_v2.go:63-92`, `src/request/keyspace.rs`)**:
  - `KeyMode::Txn` uses prefix byte `b'x'` (`0x78`); `KeyMode::Raw` uses `b'r'` (`0x72`), followed by the 3-byte big-endian `keyspace_id` (`0..=0x00ff_ffff`).
  - Open-ended upper range bound (`..` / `start..`) uses `keyspace_end_prefix(keyspace_id, mode) = (u32::from_be_bytes(prefix) + 1).to_be_bytes()`, matching `codec_v2.go:88-89` (`binary.BigEndian.PutUint32(endKey, prefixVal + 1)`). Carrying across the full 4-byte prefix ensures `maxKeyspaceID = 0x00ff_ffff` produces `[b'y', 0, 0, 0]` / `[b's', 0, 0, 0]` rather than wrapping back to keyspace `0`.
  - Region key/range encoding applies memcomparable `encode_bytes` on top of the API V2 prefixed key/range (`EncodeRegionKey` / `EncodeRegionRange`).

---

## 3. Differential `govec` Vectors (`tests/vectors/client_go_v2/`)

- `tests/vectors/client_go_v2/key_encoding.jsonl` (**102 vectors**, byte-for-byte deterministic via `./tools/govec/generate.sh --check`):
  - 13 `memcomparable_bytes` + 5 `memcomparable_decode_err` vectors replayed in `src/kv/codec.rs::test::govec_replay_memcomparable_key_vectors`.
  - 36 `keyspace_key` + 48 `keyspace_range` vectors across `ModeTxn`/`ModeRaw` and `keyspace_id ∈ {0, 1, 255, 0xDEAD, 0x00fffffe, 0x00ffffff}` (including `EncodeRegionKey` / `EncodeRegionRange`), replayed in `src/request/keyspace.rs::tests::govec_replay_keyspace_encoding_vectors`.
- `tests/vectors/client_go_v2/oracle.jsonl` (**31 vectors**, byte-for-byte deterministic via `./tools/govec/generate.sh --check`):
  - 8 `tso_compose` vectors, 17 `validate_read_ts` vectors (exact result classification + PD RPC count), and 6 `stale_ts` vectors, replayed in `src/pd/low_resolution_ts.rs::tests::govec_replay_oracle_vectors`.

---

## 4. Known Differences

1. **`Timestamp::from_version` on `version >= i64::MAX`**: `client-go`'s `oracle.ExtractPhysical(ts uint64)` performs an unsigned right shift (`int64(ts >> 18)`), yielding `(1 << 46) - 1` for `u64::MAX`, whereas `client-rust` shifts `(version as i64) >> 18` (`-1` for `u64::MAX`) and round-trips via `wrapping_add`. For all PD-issued timestamps (`< i64::MAX`), both are identical.
2. **Release-branch `ValidateReadTSForTidbSnapshot` gate**: `client-go` skips validation when `!isStaleRead` unless `ValidateReadTSForTidbSnapshot{}` is set in `ctx` (`pd.go:674-677`); `client-rust`'s `LowResolutionTs::validate_read_ts` always runs full validation when invoked (callers decide whether to call it).
3. **Adaptive `LowResolutionTs` refresh interval shrinking**: `client-go` dynamically shrinks `lastTSUpdateInterval` when stale reads request very small staleness (`pd.go:414-460, 696`); `client-rust` keeps the configured `update_interval` fixed until updated via `set_update_interval`.
4. **Global `TxnScope` only**: `client-rust` currently tracks only the global TSO scope (`suffix_bits = 0`), not per-DC local `TxnScope` maps (`pd.go:297`).

---

## 5. Traceability Matrix

| Reference | Location | `client-rust` location | Fidelity | Notes |
|---|---|---|---|---|
| `oracle.ComposeTS` / `ExtractPhysical` / `ExtractLogical` | `oracle/oracle.go:97-110` | `src/timestamp.rs` `TimestampExt` | L2 | Verified by 8 `tso_compose` govec vectors; `u64::MAX` round-trips |
| `oracle.pdOracle.ValidateReadTS` | `oracle/oracles/pd.go:667-714` | `src/pd/low_resolution_ts.rs` `LowResolutionTs::validate_read_ts` | L2 | Verified by 17 `validate_read_ts` govec vectors (result + PD RPC count) |
| `oracle.pdOracle.GetStaleTimestamp` | `oracle/oracles/pd.go:607-632` | `src/pd/low_resolution_ts.rs` `stale_ts` / `cached_stale_ts` | L2 | Verified by 6 `stale_ts` govec vectors |
| `codec.EncodeBytes` / `DecodeBytes` | `util/codec/bytes.go:69-162` | `src/kv/codec.rs` `BytesEncoder::encode_bytes`, `decode_bytes_in_place` | L2 | Verified by 18 memcomparable govec vectors (13 valid + 5 error) |
| `apicodec.NewCodecV2` / `EncodeKey` / `EncodeRange` / `EncodeRegionRange` | `internal/apicodec/codec_v2.go:63-92, 611-714` | `src/request/keyspace.rs` `EncodeKeyspace`, `TruncateKeyspace`, `keyspace_end_prefix`; `src/transaction/transaction/scanner.rs` `encode_txn_bounds` | L2 | Fixed `maxKeyspaceID = 0x00ff_ffff` range end-key wrap (both `BoundRange` and `KVScanner` unbounded scans); verified by 84 keyspace govec vectors + max-keyspace forward/reverse scanner tests |
