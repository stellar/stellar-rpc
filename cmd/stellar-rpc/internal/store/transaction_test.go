package store

import (
	"encoding/hex"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/stellar/go-stellar-sdk/ingest"
)

// TestParseTransactionView_InnerHash tests that only a non-zero view inner hash sets InnerTransactionHash.
func TestParseTransactionView_InnerHash(t *testing.T) {
	assert.Empty(t, ParseTransactionView(ingest.LedgerTransactionView{FeeBump: true}).InnerTransactionHash)

	inner := [32]byte{0xab, 31: 0x01}
	got := ParseTransactionView(ingest.LedgerTransactionView{FeeBump: true, InnerHash: inner})
	assert.Equal(t, hex.EncodeToString(inner[:]), got.InnerTransactionHash)
}
