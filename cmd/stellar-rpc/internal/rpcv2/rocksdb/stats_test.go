package rocksdb

import (
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const namedCF = "named"

// TestStore_StatsPropertiesExist pins that the linked RocksDB knows each
// property Stats reads. RocksDB answers an unknown property name with an empty
// string, which Stats reads as zero, so a wrong name would not show otherwise.
func TestStore_StatsPropertiesExist(t *testing.T) {
	s := openTestStore(t, []string{namedCF})

	for _, name := range []string{propSSTBytes, propL0Files, propMemtableBytes} { // the last two: logOpenState
		for cf, cfh := range s.cfHandles {
			_, err := strconv.ParseUint(s.db.GetPropertyCF(name, cfh), 10, 64)
			assert.NoError(t, err, "property %s of column family %s", name, cf)
		}
	}
}

func TestStore_Stats(t *testing.T) {
	s := openTestStore(t, []string{"flushed", "empty"})

	stats, ok := s.Stats()
	require.True(t, ok)
	assert.Equal(t, map[string]uint64{"flushed": 0, "empty": 0, defaultCFName: 0}, stats.SSTBytes)

	// A write is in the memtable, not in a data file.
	require.NoError(t, s.Put("flushed", []byte("k"), []byte("v")))
	stats, ok = s.Stats()
	require.True(t, ok)
	assert.Zero(t, stats.SSTBytes["flushed"])

	// A flush writes a data file, in the written column family only.
	require.NoError(t, s.Flush())
	stats, ok = s.Stats()
	require.True(t, ok)
	assert.Positive(t, stats.SSTBytes["flushed"])
	assert.Zero(t, stats.SSTBytes["empty"])
}

// TestStore_StatsClosed pins that a reading of a torn-down store reports false
// and is not counted as an operation after a deferred close: that count is an
// integrity error, and a reader on a timer meets closed stores in normal work.
func TestStore_StatsClosed(t *testing.T) {
	s := openTestStore(t, nil)
	closed, err := s.CloseIfIdle()
	require.NoError(t, err)
	require.True(t, closed)

	before := DeferredCloseOps()
	_, ok := s.Stats()
	assert.False(t, ok)
	assert.Equal(t, before, DeferredCloseOps())
}

// TestStore_StatsWhileCloseWaits pins that a store CloseIfIdle could not tear
// down still gives a reading. Its files stay on disk until the retry, so a
// reading that stopped at the closed flag would hide them for that time.
func TestStore_StatsWhileCloseWaits(t *testing.T) {
	s := openTestStore(t, []string{namedCF})
	require.NoError(t, s.Put(namedCF, []byte("k"), []byte("v")))
	require.NoError(t, s.Flush())

	// A read in flight holds the lifecycle lock, so the close cannot tear down.
	parked, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	// Also on a failed assertion: the store's Close in the cleanup that runs
	// after this one waits for the read.
	releaseRead := sync.OnceFunc(func() { close(release) })
	t.Cleanup(releaseRead)
	go func() {
		defer close(done)
		_, err := s.GetPinned(namedCF, []byte("k"), func([]byte) error {
			close(parked)
			<-release
			return nil
		})
		assert.NoError(t, err)
	}()
	<-parked
	closed, err := s.CloseIfIdle()
	require.NoError(t, err)
	require.False(t, closed)
	require.True(t, s.IsClosed())

	before := DeferredCloseOps()
	stats, ok := s.Stats()
	require.True(t, ok)
	assert.Positive(t, stats.SSTBytes[namedCF])
	assert.Equal(t, before, DeferredCloseOps())

	releaseRead()
	<-done
	closed, err = s.CloseIfIdle()
	require.NoError(t, err)
	require.True(t, closed)
	_, ok = s.Stats()
	assert.False(t, ok)
}

// TestStore_StatsDoesNotWaitForClose pins that a reading behind a waiting
// Close returns at once with no reading. Close waits for the reads in flight,
// and a reading that queued behind it would wait as long, with the caller's
// own lock held.
func TestStore_StatsDoesNotWaitForClose(t *testing.T) {
	s := openTestStore(t, nil)

	s.mu.Lock() // what a Close that tears down holds
	result := make(chan bool, 1)
	go func() {
		_, ok := s.Stats()
		result <- ok
	}()
	select {
	case ok := <-result:
		assert.False(t, ok)
	case <-time.After(5 * time.Second):
		t.Error("Stats waits for the lock")
	}
	s.mu.Unlock()

	_, ok := s.Stats()
	assert.True(t, ok, "the store is still open")
}
