package ledger

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/time/rate"

	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/chunk"
)

// The freeze copies only a complete chunk with no ledger missing.
func TestFreezeColdFromStore_RefusesAGapAndAShortChunk(t *testing.T) {
	c := chunk.ID(0)
	for _, tc := range []struct {
		seqs []uint32
		want string
	}{
		{seqs: []uint32{c.FirstLedger(), c.FirstLedger() + 2}, want: "expected seq"},
		{seqs: []uint32{c.FirstLedger(), c.FirstLedger() + 1}, want: "want 10000"},
	} {
		h, store := openTestHotStoreAt(t, t.TempDir())
		for _, seq := range tc.seqs {
			require.NoError(t, addLedgers(h, Entry{Seq: seq, Bytes: []byte("v")}))
		}
		path := filepath.Join(t.TempDir(), "x.pack")
		_, err := FreezeColdFromStore(context.Background(), c, store, path, ColdWriterOptions{}, nil)
		require.ErrorContains(t, err, tc.want)
	}
}

// A freeze cancelled while it waits on its copy limit stops and leaves no pack.
func TestFreezeColdFromStore_CancelledWhileLimited(t *testing.T) {
	chunkID := chunk.ID(0)
	hot, store := openTestHotStoreAt(t, t.TempDir())
	require.NoError(t, addLedgers(hot, Entry{Seq: chunkID.FirstLedger(), Bytes: []byte("ledger")}))
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(20*time.Millisecond, cancel)
	path := filepath.Join(t.TempDir(), "x.pack")
	_, err := FreezeColdFromStore(ctx, chunkID, store, path, ColdWriterOptions{}, rate.NewLimiter(1, 1))
	require.ErrorIs(t, err, context.Canceled)
	require.NoFileExists(t, path)
}

// A ledger bigger than the limit's burst is waited for in burst-sized steps,
// and a cancelled context ends the wait.
func TestWaitCopyLimit(t *testing.T) {
	require.NoError(t, waitCopyLimit(context.Background(), rate.NewLimiter(1e9, 4), 10))

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, waitCopyLimit(ctx, rate.NewLimiter(1, 4), 10), context.Canceled)

	// No limit copies at full speed but still stops when ctx ends.
	require.NoError(t, waitCopyLimit(context.Background(), nil, 10))
	require.ErrorIs(t, waitCopyLimit(ctx, nil, 10), context.Canceled)
}
