package main

import (
	"encoding/hex"
	"fmt"

	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/tikv/client-go/v2/tikv"
	"github.com/tikv/client-go/v2/util/codec"
)

type memcomparableVec struct {
	Kind       string `json:"kind"`
	ID         string `json:"id"`
	Baseline   string `json:"baseline"`
	InputHex   string `json:"input_hex"`
	EncodedAsc string `json:"encoded_asc_hex"`
}

type memcomparableErrVec struct {
	Kind       string `json:"kind"`
	ID         string `json:"id"`
	Baseline   string `json:"baseline"`
	EncodedHex string `json:"encoded_hex"`
	ExpectErr  bool   `json:"expect_err"`
}

type keyspaceKeyVec struct {
	Kind       string `json:"kind"`
	ID         string `json:"id"`
	Baseline   string `json:"baseline"`
	Mode       string `json:"mode"`
	KeyspaceID uint32 `json:"keyspace_id"`
	KeyHex     string `json:"key_hex"`
	EncodedHex string `json:"encoded_hex"`
	RegionHex  string `json:"region_key_hex"`
}

type keyspaceRangeVec struct {
	Kind           string `json:"kind"`
	ID             string `json:"id"`
	Baseline       string `json:"baseline"`
	Mode           string `json:"mode"`
	KeyspaceID     uint32 `json:"keyspace_id"`
	StartHex       string `json:"start_hex"`
	EndHex         string `json:"end_hex"`
	EncodedStart   string `json:"encoded_start_hex"`
	EncodedEnd     string `json:"encoded_end_hex"`
	RegionStartHex string `json:"region_start_hex"`
	RegionEndHex   string `json:"region_end_hex"`
}

func generateKeyEncodingVectors() []any {
	var out []any

	// 1. Memcomparable bytes encoding (ascending + descending) via client-go util/codec.
	byteSamples := []struct {
		id  string
		raw []byte
	}{
		{"empty", []byte{}},
		{"single_zero", []byte{0x00}},
		{"single_ff", []byte{0xff}},
		{"short_3b", []byte{0x01, 0x02, 0x03}},
		{"trailing_zero_4b", []byte{0x01, 0x02, 0x03, 0x00}},
		{"len_7", []byte{1, 2, 3, 4, 5, 6, 7}},
		{"len_8_all_zero", []byte{0, 0, 0, 0, 0, 0, 0, 0}},
		{"len_8_seq", []byte{1, 2, 3, 4, 5, 6, 7, 8}},
		{"len_8_all_ff", []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}},
		{"len_9", []byte{1, 2, 3, 4, 5, 6, 7, 8, 9}},
		{"len_15", []byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}},
		{"len_16", []byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}},
		{"len_17_mixed", []byte{0x00, 0xff, 0x00, 0xff, 0x7f, 0x80, 0x01, 0xfe, 0x00, 0x00, 0xff, 0xff, 0x10, 0x20, 0x30, 0x40, 0x55}},
	}
	for _, s := range byteSamples {
		asc := codec.EncodeBytes(nil, s.raw)
		// Self-verify round-trip in Go.
		rem, decAsc, err := codec.DecodeBytes(asc, nil)
		if err != nil || len(rem) != 0 || hex.EncodeToString(decAsc) != hex.EncodeToString(s.raw) {
			panic(fmt.Sprintf("codec.DecodeBytes roundtrip failed on %s: %v", s.id, err))
		}
		out = append(out, memcomparableVec{
			Kind:       "memcomparable_bytes",
			ID:         "memcmp_" + s.id,
			Baseline:   baselineCommit,
			InputHex:   hex.EncodeToString(s.raw),
			EncodedAsc: hex.EncodeToString(asc),
		})
	}

	// 2. Malformed memcomparable inputs rejected by client-go DecodeBytes.
	badInputs := []struct {
		id  string
		raw []byte
	}{
		{"truncated_short", []byte{1, 2, 3}},
		{"truncated_8b_no_marker", []byte{1, 2, 3, 4, 5, 6, 7, 8}},
		{"bad_pad_marker_too_small", []byte{0, 0, 0, 0, 0, 0, 0, 0, 0xf6}},
		{"nonzero_padding_byte", []byte{1, 2, 3, 0, 0, 0, 0, 1, 250}},
		{"truncated_second_group", []byte{1, 2, 3, 4, 5, 6, 7, 8, 255, 9, 0}},
	}
	for _, b := range badInputs {
		if _, _, err := codec.DecodeBytes(b.raw, nil); err == nil {
			panic(fmt.Sprintf("expected client-go decode error for %s", b.id))
		}
		out = append(out, memcomparableErrVec{
			Kind:       "memcomparable_decode_err",
			ID:         "memcmp_err_" + b.id,
			Baseline:   baselineCommit,
			EncodedHex: hex.EncodeToString(b.raw),
			ExpectErr:  true,
		})
	}

	// 3. API V2 Keyspace prefix & range encoding across ModeTxn / ModeRaw and boundary IDs
	// (including max 24-bit keyspace ID `0x00ffffff`, whose end key carries into the prefix byte).
	modes := []struct {
		name string
		mode tikv.Mode
	}{
		{"txn", tikv.ModeTxn},
		{"raw", tikv.ModeRaw},
	}
	keyspaceIDs := []uint32{0, 1, 255, 0xDEAD, 0x00fffffe, 0x00ffffff}
	keys := []struct {
		id  string
		raw []byte
	}{
		{"empty", []byte{}},
		{"a", []byte("a")},
		{"binary", []byte{0x00, 0xbe, 0xef, 0xff}},
	}
	ranges := []struct {
		id    string
		start []byte
		end   []byte
	}{
		{"unbounded", []byte{}, []byte{}},
		{"from_a_unbounded", []byte("a"), []byte{}},
		{"unbounded_to_z", []byte{}, []byte("z")},
		{"a_to_z", []byte("a"), []byte("z")},
	}

	for _, m := range modes {
		for _, ksID := range keyspaceIDs {
			c, err := tikv.NewCodecV2(m.mode, &keyspacepb.KeyspaceMeta{
				Id:   ksID,
				Name: fmt.Sprintf("ks_%x", ksID),
			})
			if err != nil {
				panic(fmt.Sprintf("NewCodecV2(%s, %#x): %v", m.name, ksID, err))
			}

			for _, k := range keys {
				enc := c.EncodeKey(k.raw)
				reg := c.EncodeRegionKey(k.raw)
				dec, err := c.DecodeKey(enc)
				if err != nil || hex.EncodeToString(dec) != hex.EncodeToString(k.raw) {
					panic(fmt.Sprintf("DecodeKey roundtrip failed (%s, %#x, %s): %v", m.name, ksID, k.id, err))
				}
				out = append(out, keyspaceKeyVec{
					Kind:       "keyspace_key",
					ID:         fmt.Sprintf("ks_%s_%06x_key_%s", m.name, ksID, k.id),
					Baseline:   baselineCommit,
					Mode:       m.name,
					KeyspaceID: ksID,
					KeyHex:     hex.EncodeToString(k.raw),
					EncodedHex: hex.EncodeToString(enc),
					RegionHex:  hex.EncodeToString(reg),
				})
			}

			for _, r := range ranges {
				encS, encE := c.EncodeRange(r.start, r.end)
				regS, regE := c.EncodeRegionRange(r.start, r.end)
				out = append(out, keyspaceRangeVec{
					Kind:           "keyspace_range",
					ID:             fmt.Sprintf("ks_%s_%06x_range_%s", m.name, ksID, r.id),
					Baseline:       baselineCommit,
					Mode:           m.name,
					KeyspaceID:     ksID,
					StartHex:       hex.EncodeToString(r.start),
					EndHex:         hex.EncodeToString(r.end),
					EncodedStart:   hex.EncodeToString(encS),
					EncodedEnd:     hex.EncodeToString(encE),
					RegionStartHex: hex.EncodeToString(regS),
					RegionEndHex:   hex.EncodeToString(regE),
				})
			}
		}
	}

	return out
}
