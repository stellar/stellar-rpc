package methods

import (
	"encoding/hex"
	"encoding/json"
	"strings"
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

// feeBumpFixture is a SQLite store with one ledger that holds a fee-bump and a
// plain transaction, and the hex hashes of both.
type feeBumpFixture struct {
	db                  *sqlitedb.DB
	outer, inner, plain string
}

func newFeeBumpFixture(t *testing.T) feeBumpFixture {
	t.Helper()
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
	f := feeBumpFixture{
		db:    testDB,
		outer: hashOf(feeBumpEnv),
		inner: hashOf(xdr.TransactionEnvelope{Type: xdr.EnvelopeTypeEnvelopeTypeTx, V1: feeBumpEnv.FeeBump.Tx.InnerTx.V1}),
		plain: hashOf(plainEnv),
	}
	require.NotEqual(t, f.outer, f.inner)
	return f
}

// getTransaction returns the response for hash and its JSON fields.
func (f feeBumpFixture) getTransaction(
	t *testing.T, hash, format string,
) (protocol.GetTransactionResponse, map[string]any) {
	t.Helper()
	resp, err := GetTransaction(t.Context(), log.DefaultLogger,
		sqlitedb.NewTransactionReader(log.DefaultLogger, f.db, NetworkPassphrase),
		sqlitedb.NewLedgerReader(f.db),
		protocol.GetTransactionRequest{Hash: hash, Format: format})
	require.NoError(t, err)
	raw, err := json.Marshal(resp)
	require.NoError(t, err)
	var fields map[string]any
	require.NoError(t, json.Unmarshal(raw, &fields))
	return resp, fields
}

// TestGetTransaction_FeeBumpHashes tests the fee-bump hash fields that getTransaction serves from a SQLite store.
func TestGetTransaction_FeeBumpHashes(t *testing.T) {
	f := newFeeBumpFixture(t)

	for _, format := range []string{"", protocol.FormatJSON} {
		for name, requested := range map[string]string{"outer": f.outer, "inner": f.inner} {
			t.Run(name+"/"+format, func(t *testing.T) {
				resp, fields := f.getTransaction(t, requested, format)
				assert.Equal(t, protocol.TransactionStatusSuccess, resp.Status)
				assert.True(t, resp.FeeBump)
				assert.Equal(t, requested, resp.TransactionHash)
				assert.Equal(t, f.outer, fields["feeBumpTxHash"])
				assert.Equal(t, f.inner, fields["innerTxHash"])
			})
		}
	}

	for name, tc := range map[string]struct{ hash, status string }{
		"not fee bump": {f.plain, protocol.TransactionStatusSuccess},
		"not found":    {strings.Repeat("a", 64), protocol.TransactionStatusNotFound},
	} {
		t.Run(name, func(t *testing.T) {
			resp, fields := f.getTransaction(t, tc.hash, "")
			assert.Equal(t, tc.status, resp.Status)
			assert.False(t, resp.FeeBump)
			assert.NotContains(t, fields, "feeBumpTxHash")
			assert.NotContains(t, fields, "innerTxHash")
		})
	}
}

// TestGetTransactions_FeeBumpHashes tests the fee-bump hash fields that getTransactions serves from a SQLite store.
func TestGetTransactions_FeeBumpHashes(t *testing.T) {
	f := newFeeBumpFixture(t)
	handler := transactionsRPCHandler{
		ledgerReader:      sqlitedb.NewLedgerReader(f.db),
		maxLimit:          100,
		defaultLimit:      10,
		networkPassphrase: NetworkPassphrase,
	}
	resp, err := handler.getTransactionsByLedgerSequence(t.Context(),
		protocol.GetTransactionsRequest{StartLedger: 101})
	require.NoError(t, err)
	require.Len(t, resp.Transactions, 2)
	assert.Equal(t, f.outer, resp.Transactions[0].TransactionHash)
	assert.Equal(t, f.outer, resp.Transactions[0].FeeBumpTransactionHash)
	assert.Equal(t, f.inner, resp.Transactions[0].InnerTransactionHash)
	assert.Empty(t, resp.Transactions[1].FeeBumpTransactionHash)
	assert.Empty(t, resp.Transactions[1].InnerTransactionHash)
}

// TestTransactionInfo_FeeBumpWithoutInnerHash tests a fee-bump whose result has no inner result pair.
func TestTransactionInfo_FeeBumpWithoutInnerHash(t *testing.T) {
	got, err := transactionInfo(store.Transaction{TransactionHash: "deadbeef", FeeBump: true}, "")
	require.NoError(t, err)
	assert.True(t, got.FeeBump)
	assert.Equal(t, "deadbeef", got.FeeBumpTransactionHash)
	assert.Empty(t, got.InnerTransactionHash)
}
