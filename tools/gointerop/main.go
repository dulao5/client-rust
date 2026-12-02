package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	tikverr "github.com/tikv/client-go/v2/error"
	"github.com/tikv/client-go/v2/kv"
	"github.com/tikv/client-go/v2/tikv"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/txnkv/transaction"
)

type kvList []string

func (k *kvList) String() string { return strings.Join(*k, ",") }
func (k *kvList) Set(v string) error {
	*k = append(*k, v)
	return nil
}

type crashConfig struct {
	mode               string
	primaryKey         []byte
	dropPrewriteKey    []byte
	waitPrewritesCount int
	suppressRollback   bool
	cancelCommit       context.CancelFunc

	prewriteOK atomic.Int32
	dropped    atomic.Bool
	mu         sync.Mutex
	commitTS   uint64
}

type crashClient struct {
	tikv.Client
	cfg *crashConfig
}

func keyMatches(wireKey, target []byte) bool {
	// API V2 encodes user txn keys with a 4-byte keyspace prefix (`x\0\0\0`); checking
	// both exact equality and suffix match handles both pre- and post-codec slices.
	// Safe here because test keys are distinct prefixes (`g1_a`, `g1_z`, `g2_a`, `g2_m`, `g2_z`).
	return bytes.Equal(wireKey, target) || (len(target) > 0 && bytes.HasSuffix(wireKey, target))
}

func (c *crashClient) SendRequest(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (*tikvrpc.Response, error) {
	cfg := c.cfg
	if cfg == nil {
		return c.Client.SendRequest(ctx, addr, req, timeout)
	}

	switch req.Type {
	case tikvrpc.CmdBatchRollback, tikvrpc.CmdCleanup:
		if cfg.suppressRollback {
			return nil, errors.New("gointerop: simulated hard crash (rollback suppressed)")
		}
	case tikvrpc.CmdPrewrite:
		pw := req.Prewrite()
		if cfg.mode == "async_commit_partial_prewrite" && pw != nil {
			for _, m := range pw.Mutations {
				if keyMatches(m.Key, cfg.dropPrewriteKey) {
					// Wait briefly for the sibling prewrites (primary + other secondary) to
					// land on TiKV so the partial async-commit state is deterministic.
					deadline := time.Now().Add(2 * time.Second)
					for int(cfg.prewriteOK.Load()) < cfg.waitPrewritesCount && time.Now().Before(deadline) {
						time.Sleep(5 * time.Millisecond)
					}
					cfg.dropped.Store(true)
					if cfg.cancelCommit != nil {
						cfg.cancelCommit()
					}
					return nil, errors.New("gointerop: simulated crash dropping secondary prewrite")
				}
			}
			resp, err := c.Client.SendRequest(ctx, addr, req, timeout)
			if err == nil {
				cfg.prewriteOK.Add(1)
			}
			return resp, err
		}
	case tikvrpc.CmdCommit:
		cm := req.Commit()
		switch cfg.mode {
		case "2pc_crash_after_prewrite", "async_commit_all_prewritten":
			cfg.dropped.Store(true)
			if cfg.cancelCommit != nil {
				cfg.cancelCommit()
			}
			return nil, errors.New("gointerop: simulated crash before commit")
		case "2pc_crash_before_secondary_commit":
			hasPrimary := false
			if cm != nil {
				for _, k := range cm.Keys {
					if keyMatches(k, cfg.primaryKey) {
						hasPrimary = true
						break
					}
				}
			}
			if hasPrimary {
				resp, err := c.Client.SendRequest(ctx, addr, req, timeout)
				if err == nil && cm != nil {
					cfg.mu.Lock()
					cfg.commitTS = cm.CommitVersion
					cfg.mu.Unlock()
				}
				return resp, err
			}
			cfg.dropped.Store(true)
			if cfg.cancelCommit != nil {
				cfg.cancelCommit()
			}
			return nil, errors.New("gointerop: simulated crash before secondary commit")
		}
	}

	return c.Client.SendRequest(ctx, addr, req, timeout)
}

func openStore(pdAddrs []string, cfg *crashConfig) (*tikv.KVStore, error) {
	pdClient, err := tikv.NewPDClient(pdAddrs)
	if err != nil {
		return nil, fmt.Errorf("NewPDClient: %w", err)
	}
	codecCli, err := tikv.NewCodecPDClientWithKeyspace(tikv.ModeTxn, pdClient, "DEFAULT")
	if err != nil {
		pdClient.Close()
		return nil, fmt.Errorf("NewCodecPDClientWithKeyspace: %w", err)
	}
	spkv, err := tikv.NewEtcdSafePointKV(pdAddrs, nil)
	if err != nil {
		codecCli.Close()
		return nil, fmt.Errorf("NewEtcdSafePointKV: %w", err)
	}
	baseRPC := tikv.NewRPCClient(tikv.WithCodec(codecCli.GetCodec()))
	var rpcClient tikv.Client = baseRPC
	if cfg != nil {
		rpcClient = &crashClient{Client: baseRPC, cfg: cfg}
	}
	uuid := fmt.Sprintf("gointerop-%d", codecCli.GetClusterID(context.Background()))
	store, err := tikv.NewKVStore(uuid, codecCli, spkv, rpcClient)
	if err != nil {
		_ = rpcClient.Close()
		_ = spkv.Close()
		codecCli.Close()
		return nil, fmt.Errorf("NewKVStore: %w", err)
	}
	return store, nil
}

type resultJSON struct {
	Mode      string             `json:"mode"`
	StartTS   uint64             `json:"start_ts,omitempty"`
	CommitTS  uint64             `json:"commit_ts,omitempty"`
	Values    map[string]*string `json:"values,omitempty"`
	Dropped   bool               `json:"dropped,omitempty"`
}

func parsePairs(list kvList) ([][2]string, error) {
	out := make([][2]string, 0, len(list))
	for _, item := range list {
		idx := strings.IndexByte(item, '=')
		if idx <= 0 {
			return nil, fmt.Errorf("invalid --kv %q (expected key=value)", item)
		}
		out = append(out, [2]string{item[:idx], item[idx+1:]})
	}
	return out, nil
}

func main() {
	pdFlag := flag.String("pd", "127.0.0.1:2379", "comma-separated PD addresses")
	mode := flag.String("mode", "", "interop scenario mode")
	dropKey := flag.String("drop-key", "", "key whose prewrite should be dropped in async_commit_partial_prewrite")
	var kvs kvList
	var keys kvList
	flag.Var(&kvs, "kv", "key=value pair (repeatable)")
	flag.Var(&keys, "key", "key name for read_keys / pessimistic_crash_lock (repeatable)")
	flag.Parse()

	if *mode == "" {
		fmt.Fprintln(os.Stderr, "error: --mode is required")
		os.Exit(2)
	}
	pdAddrs := strings.Split(*pdFlag, ",")

	switch *mode {
	case "2pc_crash_after_prewrite",
		"2pc_crash_before_secondary_commit",
		"async_commit_all_prewritten",
		"async_commit_partial_prewrite":
		pairs, err := parsePairs(kvs)
		if err != nil || len(pairs) < 2 {
			fmt.Fprintf(os.Stderr, "error: need at least 2 --kv pairs: %v\n", err)
			os.Exit(2)
		}
		commitCtx, cancelCommit := context.WithCancel(context.Background())
		defer cancelCommit()

		cfg := &crashConfig{
			mode:               *mode,
			primaryKey:         []byte(pairs[0][0]),
			dropPrewriteKey:    []byte(*dropKey),
			waitPrewritesCount: len(pairs) - 1,
			suppressRollback:   true,
			cancelCommit:       cancelCommit,
		}
		store, err := openStore(pdAddrs, cfg)
		if err != nil {
			fmt.Fprintf(os.Stderr, "error: %v\n", err)
			os.Exit(1)
		}
		defer func() { _ = store.Close() }()

		txn, err := store.Begin()
		if err != nil {
			fmt.Fprintf(os.Stderr, "error: Begin: %v\n", err)
			os.Exit(1)
		}
		if *mode == "async_commit_all_prewritten" || *mode == "async_commit_partial_prewrite" {
			txn.SetEnableAsyncCommit(true)
			txn.SetEnable1PC(false)
		} else {
			txn.SetEnableAsyncCommit(false)
			txn.SetEnable1PC(false)
		}
		for _, p := range pairs {
			if err := txn.Set([]byte(p[0]), []byte(p[1])); err != nil {
				fmt.Fprintf(os.Stderr, "error: Set %q: %v\n", p[0], err)
				os.Exit(1)
			}
		}
		// Commit will either fail due to our simulated crash or return nil while the
		// background secondary commit is dropped by crashClient. Poll boundedly for the
		// async secondary commit goroutine to hit crashClient rather than relying on a fixed sleep.
		_ = txn.Commit(commitCtx)
		waitDropDeadline := time.Now().Add(3 * time.Second)
		for !cfg.dropped.Load() && time.Now().Before(waitDropDeadline) {
			time.Sleep(10 * time.Millisecond)
		}

		cfg.mu.Lock()
		commitTS := cfg.commitTS
		cfg.mu.Unlock()
		if *mode == "2pc_crash_before_secondary_commit" && commitTS == 0 {
			fmt.Fprintln(os.Stderr, "error: primary commit did not succeed before simulated secondary crash")
			os.Exit(1)
		}
		if !cfg.dropped.Load() {
			fmt.Fprintf(os.Stderr, "error: mode %s did not trigger expected crash interception\n", *mode)
			os.Exit(1)
		}
		out := resultJSON{
			Mode:     *mode,
			StartTS:  txn.StartTS(),
			CommitTS: commitTS,
			Dropped:  true,
		}
		_ = json.NewEncoder(os.Stdout).Encode(out)

	case "pessimistic_crash_lock":
		if len(keys) == 0 {
			fmt.Fprintln(os.Stderr, "error: need at least 1 --key")
			os.Exit(2)
		}
		// Shorten ManagedLockTTL from its 20s default to 3s so the test exercises real
		// pessimistic TTL expiry quickly with comfortable headroom under Rust's 20s budget.
		atomic.StoreUint64(&transaction.ManagedLockTTL, 3000)
		store, err := openStore(pdAddrs, nil)
		if err != nil {
			fmt.Fprintf(os.Stderr, "error: %v\n", err)
			os.Exit(1)
		}
		defer func() { _ = store.Close() }()

		txn, err := store.Begin()
		if err != nil {
			fmt.Fprintf(os.Stderr, "error: Begin: %v\n", err)
			os.Exit(1)
		}
		txn.SetPessimistic(true)
		rawKeys := make([][]byte, 0, len(keys))
		for _, k := range keys {
			rawKeys = append(rawKeys, []byte(k))
		}
		lockCtx := kv.NewLockCtx(txn.StartTS(), kv.LockNoWait, time.Now())
		if err := txn.LockKeys(context.Background(), lockCtx, rawKeys...); err != nil {
			fmt.Fprintf(os.Stderr, "error: LockKeys: %v\n", err)
			os.Exit(1)
		}
		// Exit without Commit or Rollback so real client-go pessimistic locks remain on TiKV.
		out := resultJSON{
			Mode:    *mode,
			StartTS: txn.StartTS(),
		}
		_ = json.NewEncoder(os.Stdout).Encode(out)

	case "commit_1pc":
		pairs, err := parsePairs(kvs)
		if err != nil || len(pairs) == 0 {
			fmt.Fprintf(os.Stderr, "error: need at least 1 --kv pair: %v\n", err)
			os.Exit(2)
		}
		store, err := openStore(pdAddrs, nil)
		if err != nil {
			fmt.Fprintf(os.Stderr, "error: %v\n", err)
			os.Exit(1)
		}
		defer func() { _ = store.Close() }()

		txn, err := store.Begin()
		if err != nil {
			fmt.Fprintf(os.Stderr, "error: Begin: %v\n", err)
			os.Exit(1)
		}
		txn.SetEnable1PC(true)
		txn.SetEnableAsyncCommit(false)
		for _, p := range pairs {
			if err := txn.Set([]byte(p[0]), []byte(p[1])); err != nil {
				fmt.Fprintf(os.Stderr, "error: Set %q: %v\n", p[0], err)
				os.Exit(1)
			}
		}
		if err := txn.Commit(context.Background()); err != nil {
			fmt.Fprintf(os.Stderr, "error: Commit: %v\n", err)
			os.Exit(1)
		}
		out := resultJSON{
			Mode:     *mode,
			StartTS:  txn.StartTS(),
			CommitTS: transaction.TxnProbe{KVTxn: txn}.GetCommitTS(),
		}
		_ = json.NewEncoder(os.Stdout).Encode(out)

	case "read_keys":
		if len(keys) == 0 {
			fmt.Fprintln(os.Stderr, "error: need at least 1 --key")
			os.Exit(2)
		}
		store, err := openStore(pdAddrs, nil)
		if err != nil {
			fmt.Fprintf(os.Stderr, "error: %v\n", err)
			os.Exit(1)
		}
		defer func() { _ = store.Close() }()

		txn, err := store.Begin()
		if err != nil {
			fmt.Fprintf(os.Stderr, "error: Begin: %v\n", err)
			os.Exit(1)
		}
		vals := make(map[string]*string, len(keys))
		for _, k := range keys {
			v, err := txn.Get(context.Background(), []byte(k))
			if err != nil {
				if errors.Is(err, tikverr.ErrNotExist) {
					vals[k] = nil
					continue
				}
				fmt.Fprintf(os.Stderr, "error: Get %q: %v\n", k, err)
				os.Exit(1)
			}
			s := string(v.Value)
			vals[k] = &s
		}
		out := resultJSON{
			Mode:    *mode,
			StartTS: txn.StartTS(),
			Values:  vals,
		}
		_ = json.NewEncoder(os.Stdout).Encode(out)

	default:
		fmt.Fprintf(os.Stderr, "error: unknown --mode %q\n", *mode)
		os.Exit(2)
	}
}
