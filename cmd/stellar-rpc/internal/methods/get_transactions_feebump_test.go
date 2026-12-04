package methods

import (
	"encoding/hex"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/stellar/go-stellar-sdk/network"
	protocol "github.com/stellar/go-stellar-sdk/protocols/rpc"
	"github.com/stellar/go-stellar-sdk/support/log"
	"github.com/stellar/go-stellar-sdk/xdr"

	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/host"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv1/sqlitedb"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/store"
)

func feeBumpResultBytes(t *testing.T, code xdr.TransactionResultCode, inner xdr.Hash) []byte {
	t.Helper()
	opResults := []xdr.OperationResult{}
	innerCode := xdr.TransactionResultCodeTxSuccess
	if code == xdr.TransactionResultCodeTxFeeBumpInnerFailed {
		innerCode = xdr.TransactionResultCodeTxBadSeq
	}
	result := xdr.TransactionResult{
		FeeCharged: 200,
		Result: xdr.TransactionResultResult{
			Code: code,
			InnerResultPair: &xdr.InnerTransactionResultPair{
				TransactionHash: inner,
				Result: xdr.InnerTransactionResult{
					FeeCharged: 100,
					Result:     xdr.InnerTransactionResultResult{Code: innerCode, Results: &opResults},
				},
			},
		},
	}
	raw, err := result.MarshalBinary()
	require.NoError(t, err)
	return raw
}

// TestInnerTransactionHash tests reading the inner hash from fee-bump and other result bytes.
func TestInnerTransactionHash(t *testing.T) {
	inner := xdr.Hash{0xaa, 0xbb, 0xcc, 31: 0x01}
	want := hex.EncodeToString(inner[:])

	success := feeBumpResultBytes(t, xdr.TransactionResultCodeTxFeeBumpInnerSuccess, inner)
	assert.Equal(t, want, innerTransactionHash(success))
	assert.Equal(t, want,
		innerTransactionHash(feeBumpResultBytes(t, xdr.TransactionResultCodeTxFeeBumpInnerFailed, inner)))

	plain, err := transactionResult(true).MarshalBinary()
	require.NoError(t, err)
	assert.Empty(t, innerTransactionHash(plain))

	for name, raw := range map[string][]byte{
		"nil":       nil,
		"empty":     {},
		"truncated": success[:20],
		"garbage":   {0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff},
	} {
		assert.NotPanics(t, func() {
			assert.Empty(t, innerTransactionHash(raw), name)
		}, name)
	}
}

// TestTransactionInfo_FeeBumpHashes tests that transactionInfo sets the fee-bump hash fields only for fee bumps.
func TestTransactionInfo_FeeBumpHashes(t *testing.T) {
	inner := xdr.Hash{0x11, 31: 0x22}
	envelope := diffClassicEnvelope(998)
	envelopeRaw, err := envelope.MarshalBinary()
	require.NoError(t, err)
	meta := diffMetaV2()
	metaRaw, err := meta.MarshalBinary()
	require.NoError(t, err)

	feeBump := store.Transaction{
		TransactionHash: "deadbeef",
		Result:          feeBumpResultBytes(t, xdr.TransactionResultCodeTxFeeBumpInnerSuccess, inner),
		Meta:            metaRaw,
		Envelope:        envelopeRaw,
		FeeBump:         true,
		Successful:      true,
	}
	for _, format := range []string{"", protocol.FormatJSON} {
		got, err := transactionInfo(feeBump, format)
		require.NoError(t, err, format)
		assert.Equal(t, "deadbeef", got.FeeBumpTransactionHash, format)
		assert.Equal(t, hex.EncodeToString(inner[:]), got.InnerTransactionHash, format)
	}

	plain := feeBump
	plain.FeeBump = false
	got, err := transactionInfo(plain, "")
	require.NoError(t, err)
	assert.Empty(t, got.FeeBumpTransactionHash)
	assert.Empty(t, got.InnerTransactionHash)
}

// TestGetTransaction_FeeBumpHashes tests the fee-bump hash fields that getTransaction serves from a SQLite store.
func TestGetTransaction_FeeBumpHashes(t *testing.T) {
	feeBumpEnv := diffFeeBumpEnvelope(diffClassicEnvelope(301))
	plainEnv := diffClassicEnvelope(302)
	lcm := diffLCM(t, 2, 101,
		diffTxSpec{feeBumpEnv, diffMetaV2(), true},
		diffTxSpec{plainEnv, diffMetaV2(), true},
	)

	testDB := NewTestDB(t)
	write, err := sqlitedb.NewReadWriter(
		log.DefaultLogger, testDB, host.MakeNoOpDaemon(), 100, NetworkPassphrase,
	).NewTx(t.Context())
	require.NoError(t, err)
	require.NoError(t, write.LedgerWriter().InsertLedger(lcm))
	require.NoError(t, write.TransactionWriter().InsertTransactions(lcm))
	require.NoError(t, write.Commit(lcm, nil))

	hashOf := func(env xdr.TransactionEnvelope) string {
		h, herr := network.HashTransactionInEnvelope(env, NetworkPassphrase)
		require.NoError(t, herr)
		return hex.EncodeToString(h[:])
	}
	outer := hashOf(feeBumpEnv)
	inner := hashOf(xdr.TransactionEnvelope{Type: xdr.EnvelopeTypeEnvelopeTypeTx, V1: feeBumpEnv.FeeBump.Tx.InnerTx.V1})
	plain := hashOf(plainEnv)
	require.NotEqual(t, outer, inner)

	get := func(t *testing.T, hash, format string) (protocol.GetTransactionResponse, map[string]any) {
		t.Helper()
		resp, gerr := GetTransaction(t.Context(), log.DefaultLogger,
			sqlitedb.NewTransactionReader(log.DefaultLogger, testDB, NetworkPassphrase),
			sqlitedb.NewLedgerReader(testDB),
			protocol.GetTransactionRequest{Hash: hash, Format: format})
		require.NoError(t, gerr)
		raw, merr := json.Marshal(resp)
		require.NoError(t, merr)
		var fields map[string]any
		require.NoError(t, json.Unmarshal(raw, &fields))
		return resp, fields
	}

	for _, format := range []string{"", protocol.FormatJSON} {
		for name, requested := range map[string]string{"outer": outer, "inner": inner} {
			t.Run(name+"/"+format, func(t *testing.T) {
				resp, fields := get(t, requested, format)
				assert.Equal(t, protocol.TransactionStatusSuccess, resp.Status)
				assert.True(t, resp.FeeBump)
				assert.Equal(t, requested, resp.TransactionHash)
				assert.Equal(t, outer, resp.FeeBumpTransactionHash)
				assert.Equal(t, inner, resp.InnerTransactionHash)
				assert.Equal(t, outer, fields["feeBumpTxHash"])
				assert.Equal(t, inner, fields["innerTxHash"])
			})
		}
	}

	t.Run("not fee bump", func(t *testing.T) {
		resp, fields := get(t, plain, "")
		assert.Equal(t, protocol.TransactionStatusSuccess, resp.Status)
		assert.False(t, resp.FeeBump)
		assert.Empty(t, resp.FeeBumpTransactionHash)
		assert.Empty(t, resp.InnerTransactionHash)
		assert.NotContains(t, fields, "feeBumpTxHash")
		assert.NotContains(t, fields, "innerTxHash")
	})

	t.Run("not found", func(t *testing.T) {
		missing := "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
		resp, fields := get(t, missing, "")
		assert.Equal(t, protocol.TransactionStatusNotFound, resp.Status)
		assert.Empty(t, resp.FeeBumpTransactionHash)
		assert.Empty(t, resp.InnerTransactionHash)
		assert.NotContains(t, fields, "feeBumpTxHash")
		assert.NotContains(t, fields, "innerTxHash")
	})

	t.Run("getTransactions", func(t *testing.T) {
		handler := transactionsRPCHandler{
			ledgerReader:      sqlitedb.NewLedgerReader(testDB),
			maxLimit:          100,
			defaultLimit:      10,
			networkPassphrase: NetworkPassphrase,
		}
		resp, err := handler.getTransactionsByLedgerSequence(t.Context(),
			protocol.GetTransactionsRequest{StartLedger: 101})
		require.NoError(t, err)
		require.Len(t, resp.Transactions, 2)
		assert.Equal(t, outer, resp.Transactions[0].FeeBumpTransactionHash)
		assert.Equal(t, inner, resp.Transactions[0].InnerTransactionHash)
		assert.Empty(t, resp.Transactions[1].FeeBumpTransactionHash)
		assert.Empty(t, resp.Transactions[1].InnerTransactionHash)
	})
}
