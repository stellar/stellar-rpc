package eventsapi

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/creachadair/jrpc2"
	"github.com/creachadair/jrpc2/handler"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	protocol "github.com/stellar/go-stellar-sdk/protocols/rpc"
	"github.com/stellar/go-stellar-sdk/xdr"

	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/catalog"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/chunk"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/geometry"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/ingest"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/query"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/rpcv2test"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/stores/event"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/stores/hotchunk"
)

const innerHashChunk = chunk.ID(5)

// feeBumpLedger is the fee-bump fixture ledger and its transaction hashes.
type feeBumpLedger struct {
	raw                       []byte
	outer, inner, plainTxHash xdr.Hash
}

// feeBumpLedgerBytes builds ledger seq with a fee-bump transaction followed by
// a plain one, each with one fee event and one operation event.
func feeBumpLedgerBytes(t *testing.T, seq uint32) feeBumpLedger {
	t.Helper()
	contract := xdr.ContractId(testContractRaw(0xAA))
	tx := func(label string, feeBump bool) parityTx {
		return parityTx{
			feeBump: feeBump,
			txEvents: []xdr.TransactionEvent{
				stageEvent(xdr.TransactionEventStageTransactionEventStageBeforeAllTxs, label+"fee"),
			},
			opEvents: []xdr.ContractEvent{rpcv2test.SymbolContractEvent(contract, label+"op", "call")},
		}
	}
	out := feeBumpLedger{raw: multiTxLCMBytes(t, seq, 1_700_000_000, []parityTx{tx("fb", true), tx("pl", false)})}
	var lcm xdr.LedgerCloseMeta
	require.NoError(t, lcm.UnmarshalBinary(out.raw))
	results := lcm.V2.TxProcessing
	require.Len(t, results, 2)
	out.outer = results[0].Result.TransactionHash
	innerPair, ok := results[0].Result.Result.Result.GetInnerResultPair()
	require.True(t, ok)
	out.inner = innerPair.TransactionHash
	out.plainTxHash = results[1].Result.TransactionHash
	require.NotEqual(t, xdr.Hash{}, out.inner)
	require.NotEqual(t, out.outer, out.inner)
	return out
}

// innerHashClient serves queryEvents and getEvents over a read view of reg.
func innerHashClient(t *testing.T, reg *query.Registry) *jrpc2.Client {
	t.Helper()
	view, err := reg.NewReadView()
	require.NoError(t, err)
	t.Cleanup(view.Release)
	logger := rpcv2test.SilentLogger()
	withView := func(h jrpc2.Handler) jrpc2.Handler {
		return func(ctx context.Context, req *jrpc2.Request) (any, error) {
			return h(query.WithView(ctx, view), req)
		}
	}
	return rpcv2test.NewLocalClient(t, handler.Map{
		protocol.QueryEventsMethodName: withView(NewQueryEventsHandler(testLimits(), nil, logger)),
		protocol.GetEventsMethodName:   withView(NewV1Handler(Limits{MaxLimit: 100, DefaultLimit: 100}, logger)),
	})
}

// requireInnerHashes checks every served event of both methods: fee-bump
// events carry the outer txHash and the inner innerTxHash, and plain events
// have no innerTxHash key.
func requireInnerHashes(t *testing.T, c *jrpc2.Client, fx feeBumpLedger) {
	t.Helper()
	first := innerHashChunk.FirstLedger()
	requests := map[string]any{
		protocol.QueryEventsMethodName: map[string]any{"minLedger": first},
		protocol.GetEventsMethodName:   map[string]any{"startLedger": first},
	}
	for method, params := range requests {
		var resp struct {
			Events []map[string]any `json:"events"`
		}
		var raw json.RawMessage
		require.NoError(t, c.CallResult(context.Background(), method, params, &raw), method)
		require.NoError(t, json.Unmarshal(raw, &resp), method)
		// Fee events come from contract 0xFE and operation events from 0xAA.
		seen := map[[2]any]int{}
		for i, ev := range resp.Events {
			seen[[2]any{ev["txHash"], ev["contractId"]}]++
			switch ev["txHash"] {
			case fx.outer.HexString():
				assert.Equal(t, fx.inner.HexString(), ev["innerTxHash"], "%s event %d", method, i)
			case fx.plainTxHash.HexString():
				assert.NotContains(t, ev, "innerTxHash", "%s event %d", method, i)
			default:
				t.Errorf("%s event %d: unexpected txHash %v", method, i, ev["txHash"])
			}
		}
		fee, op := testContractStrkey(t, 0xFE), testContractStrkey(t, 0xAA)
		assert.Equal(t, map[[2]any]int{
			{fx.outer.HexString(), fee}: 1, {fx.outer.HexString(), op}: 1,
			{fx.plainTxHash.HexString(), fee}: 1, {fx.plainTxHash.HexString(), op}: 1,
		}, seen, method)
	}
}

// TestInnerTxHash_HotChunk tests innerTxHash end to end through hot ingest
// and both v2 events methods.
func TestInnerTxHash_HotChunk(t *testing.T) {
	logger := rpcv2test.SilentLogger()
	cat, _ := rpcv2test.OpenTestCatalogWith(t, geometry.ChunksPerTxhashIndex, logger)
	reg := query.NewRegistry(cat, geometry.NewRetention(0, innerHashChunk))
	fx := feeBumpLedgerBytes(t, innerHashChunk.FirstLedger())
	rpcv2test.SeedHotChunkLCMs(t, cat, innerHashChunk,
		func(db *hotchunk.DB) { reg.PublishHandle(innerHashChunk, db) }, fx.raw)
	reg.SetLatestLedger(innerHashChunk.FirstLedger(), query.UnknownCloseTime())

	requireInnerHashes(t, innerHashClient(t, reg), fx)
}

// TestInnerTxHash_ColdChunk tests innerTxHash end to end through the cold
// chunk build and both v2 events methods.
func TestInnerTxHash_ColdChunk(t *testing.T) {
	logger := rpcv2test.SilentLogger()
	cat, _ := rpcv2test.OpenTestCatalogWith(t, geometry.ChunksPerTxhashIndex, logger)
	fx := feeBumpLedgerBytes(t, innerHashChunk.FirstLedger())
	writeColdEventsChunk(t, cat, innerHashChunk, fx.raw)

	reg := query.NewRegistry(cat, geometry.NewRetention(0, innerHashChunk))
	// A serving node always has a ready live chunk; the next one holds one
	// empty ledger.
	live := innerHashChunk + 1
	rpcv2test.SeedHotChunkLCMs(t, cat, live, func(db *hotchunk.DB) { reg.PublishHandle(live, db) },
		rpcv2test.ZeroTxLCMBytes(t, live.FirstLedger()))
	reg.SetLatestLedger(live.FirstLedger(), query.UnknownCloseTime())

	requireInnerHashes(t, innerHashClient(t, reg), fx)
}

// writeColdEventsChunk builds chunk c's cold ledger and events files, with
// first as the chunk's first ledger and empty ledgers after it, then flips
// both frozen.
func writeColdEventsChunk(t *testing.T, cat *catalog.Catalog, c chunk.ID, first []byte) {
	t.Helper()
	raw := func(yield func([]byte, error) bool) {
		if !yield(first, nil) {
			return
		}
		for seq := c.FirstLedger() + 1; seq <= c.LastLedger(); seq++ {
			if !yield(rpcv2test.ZeroTxLCMBytes(t, seq), nil) {
				return
			}
		}
	}
	secret := cat.Secret()
	eventsSecret := event.ColdIndexSecret(secret[:], c)
	cfg := ingest.Config{Ledgers: true, Events: true, EventsSecret: eventsSecret[:]}
	dirs := ingest.ColdDirs{LedgerPack: cat.Layout().LedgerPackPath(c), Events: cat.Layout().EventsColdDirs(c)}
	require.NoError(t, os.MkdirAll(filepath.Dir(dirs.LedgerPack), 0o755))
	require.NoError(t, ingest.WriteColdChunk(context.Background(), rpcv2test.SilentLogger(), c, raw, dirs, nil, cfg))
	require.NoError(t, cat.FlipChunkFrozen(c, geometry.KindLedgers))
	require.NoError(t, cat.FlipChunkFrozen(c, geometry.KindEvents))
}
