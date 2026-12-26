package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"

	"github.com/pingcap/failpoint"
	"github.com/tikv/client-go/v2/util"
)

const baselineCommit = "c3b50791b9fb02f3a880508867d804a37da98e01"

func writeJSONL(path string, records []any) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()

	enc := json.NewEncoder(f)
	enc.SetEscapeHTML(false)
	for _, rec := range records {
		if err := enc.Encode(rec); err != nil {
			return err
		}
	}
	return nil
}

func main() {
	outDir := flag.String("out", "../../tests/vectors/client_go_v2", "output directory for JSONL vectors")
	flag.Parse()

	util.EnableFailpoints()
	if err := failpoint.Enable("tikvclient/fastBackoffBySkipSleep", "return(true)"); err != nil {
		fmt.Fprintf(os.Stderr, "enable fastBackoffBySkipSleep: %v\n", err)
		os.Exit(1)
	}
	defer func() {
		_ = failpoint.Disable("tikvclient/fastBackoffBySkipSleep")
	}()

	backoffVecs := generateBackoffVectors()
	backoffPath := filepath.Join(*outDir, "backoff.jsonl")
	if err := writeJSONL(backoffPath, backoffVecs); err != nil {
		fmt.Fprintf(os.Stderr, "write %s: %v\n", backoffPath, err)
		os.Exit(1)
	}
	fmt.Printf("wrote %d backoff vectors to %s\n", len(backoffVecs), backoffPath)

	regionErrVecs := generateRegionErrorVectors()
	regionErrPath := filepath.Join(*outDir, "region_error.jsonl")
	if err := writeJSONL(regionErrPath, regionErrVecs); err != nil {
		fmt.Fprintf(os.Stderr, "write %s: %v\n", regionErrPath, err)
		os.Exit(1)
	}
	fmt.Printf("wrote %d region_error vectors to %s\n", len(regionErrVecs), regionErrPath)

	keyEncVecs := generateKeyEncodingVectors()
	keyEncPath := filepath.Join(*outDir, "key_encoding.jsonl")
	if err := writeJSONL(keyEncPath, keyEncVecs); err != nil {
		fmt.Fprintf(os.Stderr, "write %s: %v\n", keyEncPath, err)
		os.Exit(1)
	}
	fmt.Printf("wrote %d key_encoding vectors to %s\n", len(keyEncVecs), keyEncPath)

	oracleVecs := generateOracleVectors()
	oraclePath := filepath.Join(*outDir, "oracle.jsonl")
	if err := writeJSONL(oraclePath, oracleVecs); err != nil {
		fmt.Fprintf(os.Stderr, "write %s: %v\n", oraclePath, err)
		os.Exit(1)
	}
	fmt.Printf("wrote %d oracle vectors to %s\n", len(oracleVecs), oraclePath)

	replicaVecs := generateReplicaSelectorVectors()
	replicaPath := filepath.Join(*outDir, "replica_selector.jsonl")
	if err := writeJSONL(replicaPath, replicaVecs); err != nil {
		fmt.Fprintf(os.Stderr, "write %s: %v\n", replicaPath, err)
		os.Exit(1)
	}
	fmt.Printf("wrote %d replica_selector vectors to %s\n", len(replicaVecs), replicaPath)

	sequenceVecs := generateSendSequenceVectors()
	sequencePath := filepath.Join(*outDir, "send_sequence.jsonl")
	if err := writeJSONL(sequencePath, sequenceVecs); err != nil {
		fmt.Fprintf(os.Stderr, "write %s: %v\n", sequencePath, err)
		os.Exit(1)
	}
	fmt.Printf("wrote %d send_sequence vectors to %s\n", len(sequenceVecs), sequencePath)

	lockVecs := generateLockResolverVectors()
	lockPath := filepath.Join(*outDir, "lock_resolver.jsonl")
	if err := writeJSONL(lockPath, lockVecs); err != nil {
		fmt.Fprintf(os.Stderr, "write %s: %v\n", lockPath, err)
		os.Exit(1)
	}
	fmt.Printf("wrote %d lock_resolver vectors to %s\n", len(lockVecs), lockPath)
}
