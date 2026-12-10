package observability

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	supportlog "github.com/stellar/go-stellar-sdk/support/log"

	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/geometry"
)

// Series keys of treeSizes.
const (
	ledgersData = "ledgers/data"
	eventsData  = "events/data"
	eventsIndex = "events/index"
	txhashData  = "txhash/data"
	txhashIndex = "txhash/index"
)

func silentLogger() *supportlog.Entry {
	logger := supportlog.New()
	logger.SetOutput(io.Discard)
	return logger
}

// newTestRoots makes each storage root as a directory under a new data
// directory, as the node does at its start.
func newTestRoots(t *testing.T) geometry.Roots {
	t.Helper()
	roots := geometry.NewLayout(t.TempDir()).Roots()
	for _, root := range roots.All() {
		require.NoError(t, os.MkdirAll(root, 0o755))
	}
	return roots
}

// treeSizes returns the exported series as "data_type/kind" → bytes.
func treeSizes(t *testing.T, reg *prometheus.Registry) map[string]float64 {
	t.Helper()
	families, err := reg.Gather()
	require.NoError(t, err)
	sizes := map[string]float64{}
	for _, mf := range families {
		if mf.GetName() != "test_ns_storage_immutable_files_bytes" {
			continue
		}
		for _, metric := range mf.GetMetric() {
			labels := metric.GetLabel() // sorted by name: data_type, kind
			sizes[labels[0].GetValue()+"/"+labels[1].GetValue()] = metric.GetGauge().GetValue()
		}
	}
	return sizes
}

// measured returns the series after one new measurement with no error.
func measured(t *testing.T, m *ImmutableFiles, reg *prometheus.Registry) map[string]float64 {
	t.Helper()
	skipped, err := m.Measure(t.Context())
	require.NoError(t, err)
	require.Empty(t, skipped)
	return treeSizes(t, reg)
}

// measuredTime returns the time-of-measurement series, in Unix seconds.
func measuredTime(t *testing.T, reg *prometheus.Registry) float64 {
	t.Helper()
	families, err := reg.Gather()
	require.NoError(t, err)
	for _, mf := range families {
		if mf.GetName() == "test_ns_storage_immutable_files_measured_timestamp_seconds" {
			return mf.GetMetric()[0].GetGauge().GetValue()
		}
	}
	require.Fail(t, "no time-of-measurement series")
	return 0
}

func writeFile(t *testing.T, size int, path ...string) {
	t.Helper()
	name := filepath.Join(path...)
	require.NoError(t, os.MkdirAll(filepath.Dir(name), 0o755))
	require.NoError(t, os.WriteFile(name, make([]byte, size), 0o600))
}

// TestImmutableFiles_Measure pins that each of the five trees has its own
// series with the size of its own files, in all its subdirectories, and that a
// new measurement follows the files that the node wrote and deleted. A file
// of a different tree, such as a RocksDB or a scratch file, is in no series.
func TestImmutableFiles_Measure(t *testing.T) {
	roots := newTestRoots(t)
	writeFile(t, 1, roots.Ledgers, "00000", "a.pack")
	writeFile(t, 2, roots.Ledgers, "00001", "b.pack")
	writeFile(t, 10, roots.Events, "00000", "a.pack")
	writeFile(t, 100, roots.EventsIndex, "00000", "a.idx")
	writeFile(t, 1000, roots.TxHashRaw, "00000", "a.bin")
	writeFile(t, 10000, roots.TxHashIndex, "00000000", "a.idx")
	writeFile(t, 7, roots.Hot, "00000000", "a.sst")
	writeFile(t, 7, roots.Scratch, "a.run")

	reg := prometheus.NewRegistry()
	m := NewImmutableFiles(reg, "test_ns", roots, "")
	assert.Empty(t, treeSizes(t, reg), "no measurement, no series")

	assert.Equal(t, map[string]float64{
		ledgersData: 3, eventsData: 10, eventsIndex: 100, txhashData: 1000, txhashIndex: 10000,
	}, measured(t, m, reg))

	require.NoError(t, os.Remove(filepath.Join(roots.Ledgers, "00000", "a.pack")))
	writeFile(t, 5, roots.EventsIndex, "00001", "c.idx")
	assert.Equal(t, map[string]float64{
		ledgersData: 2, eventsData: 10, eventsIndex: 105, txhashData: 1000, txhashIndex: 10000,
	}, measured(t, m, reg))
}

// TestImmutableFiles_SymlinkRoot pins that a root that is a symlink is
// measured at its target. An operator can move a tree to a different disk
// that way, and a walk that does not follow the symlink reports 0.
func TestImmutableFiles_SymlinkRoot(t *testing.T) {
	roots := newTestRoots(t)
	target := t.TempDir()
	writeFile(t, 10, target, "00000", "a.pack")
	require.NoError(t, os.Remove(roots.Ledgers))
	require.NoError(t, os.Symlink(target, roots.Ledgers))

	reg := prometheus.NewRegistry()
	m := NewImmutableFiles(reg, "test_ns", roots, "")
	assert.InDelta(t, 10, measured(t, m, reg)[ledgersData], 0)
}

// TestImmutableFiles_NestedRoots pins that a tree does not count the files of
// a root inside it. The config permits nested roots, and without this each
// file of the inner root is in two series.
func TestImmutableFiles_NestedRoots(t *testing.T) {
	roots := newTestRoots(t)
	// An immutable tree inside a different one, and through a symlink.
	inner := filepath.Join(roots.TxHashRaw, "index")
	require.NoError(t, os.Remove(roots.TxHashIndex))
	require.NoError(t, os.Mkdir(inner, 0o755))
	require.NoError(t, os.Symlink(inner, roots.TxHashIndex))
	// A root that is not an immutable tree, inside one.
	roots.Scratch = filepath.Join(roots.Ledgers, "scratch")

	writeFile(t, 1, roots.TxHashRaw, "00000", "a.bin")
	writeFile(t, 10, inner, "00000000", "a.idx")
	writeFile(t, 100, roots.Ledgers, "00000", "a.pack")
	writeFile(t, 1000, roots.Scratch, "a.run")

	reg := prometheus.NewRegistry()
	m := NewImmutableFiles(reg, "test_ns", roots, "")
	sizes := measured(t, m, reg)
	assert.InDelta(t, 1, sizes[txhashData], 0, "not the index files")
	assert.InDelta(t, 10, sizes[txhashIndex], 0)
	assert.InDelta(t, 100, sizes[ledgersData], 0, "not the scratch files")
}

// TestImmutableFiles_RelativeRoot pins that a tree does not count a root
// inside it when the config gives one of the two as a relative path.
func TestImmutableFiles_RelativeRoot(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	roots := geometry.NewLayout("data").Roots()
	roots.Scratch = filepath.Join(dir, "data", "ledgers", "scratch")
	for _, root := range roots.All() {
		require.NoError(t, os.MkdirAll(root, 0o755))
	}
	writeFile(t, 10, roots.Ledgers, "a.pack")
	writeFile(t, 1000, roots.Scratch, "work.tmp")

	reg := prometheus.NewRegistry()
	m := NewImmutableFiles(reg, "test_ns", roots, "")
	assert.InDelta(t, 10, measured(t, m, reg)[ledgersData], 0)
}

// TestImmutableFiles_CaptiveCore pins that a tree does not count the
// directories that captive core makes in its storage path, when that path is
// the root of the tree and when it is a directory inside the tree. A
// directory with the same name in a different place is counted.
func TestImmutableFiles_CaptiveCore(t *testing.T) {
	for name, storagePath := range map[string]func(geometry.Roots) string{
		"the root":        func(roots geometry.Roots) string { return roots.Ledgers },
		"inside the tree": func(roots geometry.Roots) string { return filepath.Join(roots.Ledgers, "core") },
	} {
		t.Run(name, func(t *testing.T) {
			roots := newTestRoots(t)
			corePath := storagePath(roots)
			writeFile(t, 10, roots.Ledgers, "00000", "a.pack")
			writeFile(t, 1000, corePath, "captive-core", "buckets", "bucket.xdr")
			writeFile(t, 5000, corePath, "captive-core-0a1b2c3d", "buckets", "bucket.xdr")
			writeFile(t, 5, roots.Ledgers, "00000", "captive-core", "b.pack")

			reg := prometheus.NewRegistry()
			m := NewImmutableFiles(reg, "test_ns", roots, corePath)
			assert.InDelta(t, 15, measured(t, m, reg)[ledgersData], 0)
		})
	}
}

// TestImmutableFiles_SymlinkBelowRoot pins that a symlink below a root, to a
// directory or to a file, is reported, because its target is not in the sum,
// and that a symlink to a different storage root is not.
func TestImmutableFiles_SymlinkBelowRoot(t *testing.T) {
	roots := newTestRoots(t)
	moved := filepath.Join(t.TempDir(), "00000")
	writeFile(t, 1000, moved, "a.pack")
	writeFile(t, 10, roots.Ledgers, "00001", "b.pack")
	require.NoError(t, os.Symlink(moved, filepath.Join(roots.Ledgers, "00000")))
	require.NoError(t, os.Symlink(filepath.Join(moved, "a.pack"), filepath.Join(roots.Ledgers, "a-link.pack")))
	require.NoError(t, os.Symlink(roots.Scratch, filepath.Join(roots.Ledgers, "scratch")))

	reg := prometheus.NewRegistry()
	m := NewImmutableFiles(reg, "test_ns", roots, "")
	skipped, err := m.Measure(t.Context())
	require.NoError(t, err)
	assert.InDelta(t, 10, treeSizes(t, reg)[ledgersData], 0)
	require.Len(t, skipped, 2)
	assert.Equal(t, "00000", filepath.Base(skipped[0]))
	assert.Equal(t, "a-link.pack", filepath.Base(skipped[1]))
}

// TestImmutableFiles_MeasuredTime pins that the time-of-measurement series
// is 0 before the first measurement, is the current time after a measurement,
// also one with an unreadable tree, and does not move when the context stops
// a measurement.
func TestImmutableFiles_MeasuredTime(t *testing.T) {
	roots := newTestRoots(t)
	reg := prometheus.NewRegistry()
	m := NewImmutableFiles(reg, "test_ns", roots, "")
	assert.Zero(t, measuredTime(t, reg))

	require.NoError(t, os.RemoveAll(roots.Ledgers))
	start := float64(time.Now().UnixNano()) / 1e9
	_, err := m.Measure(t.Context())
	require.Error(t, err)
	first := measuredTime(t, reg)
	assert.GreaterOrEqual(t, first, start-0.001)
	assert.LessOrEqual(t, first, float64(time.Now().UnixNano())/1e9+0.001)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = m.Measure(ctx)
	require.ErrorIs(t, err, context.Canceled)
	assert.InDelta(t, first, measuredTime(t, reg), 0)
}

// TestImmutableFiles_CanceledMeasure pins that a measurement which its
// context stops keeps the series: the node still serves metrics while it
// shuts down.
func TestImmutableFiles_CanceledMeasure(t *testing.T) {
	roots := newTestRoots(t)
	writeFile(t, 10, roots.Ledgers, "a.pack")
	reg := prometheus.NewRegistry()
	m := NewImmutableFiles(reg, "test_ns", roots, "")
	require.Len(t, measured(t, m, reg), 5)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := m.Measure(ctx)
	require.ErrorIs(t, err, context.Canceled)
	sizes := treeSizes(t, reg)
	assert.Len(t, sizes, 5)
	assert.InDelta(t, 10, sizes[ledgersData], 0)
}

// TestImmutableFiles_UnreadableSubdirectory pins that a subdirectory the node
// cannot read does not remove the series of its tree. A root that is the
// mount point of a volume has a lost+found that only root can read.
func TestImmutableFiles_UnreadableSubdirectory(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can read each directory")
	}
	roots := newTestRoots(t)
	writeFile(t, 10, roots.Ledgers, "00000", "a.pack")
	lostFound := filepath.Join(roots.Ledgers, "lost+found")
	require.NoError(t, os.Mkdir(lostFound, 0o000))
	t.Cleanup(func() { _ = os.Chmod(lostFound, 0o700) }) // so that the temp dir can be removed

	reg := prometheus.NewRegistry()
	m := NewImmutableFiles(reg, "test_ns", roots, "")
	skipped, err := m.Measure(t.Context())
	require.NoError(t, err)
	assert.InDelta(t, 10, treeSizes(t, reg)[ledgersData], 0)
	// Compared by name: the walk gives the real path of the temp directory.
	require.Len(t, skipped, 1, "the caller can log what the sum does not include")
	assert.Equal(t, "lost+found", filepath.Base(skipped[0]))
}

// TestImmutableFiles_UnsearchableDirectory pins that a directory which the
// node can list but whose files it cannot read is reported one time, not one
// time for each file.
func TestImmutableFiles_UnsearchableDirectory(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can read each directory")
	}
	roots := newTestRoots(t)
	writeFile(t, 10, roots.Ledgers, "00000", "a.pack")
	bucket := filepath.Join(roots.Ledgers, "00001")
	for _, name := range []string{"a.pack", "b.pack", "c.pack"} {
		writeFile(t, 100, bucket, name)
	}
	require.NoError(t, os.Chmod(bucket, 0o444))
	t.Cleanup(func() { _ = os.Chmod(bucket, 0o700) }) // so that the temp dir can be removed

	reg := prometheus.NewRegistry()
	m := NewImmutableFiles(reg, "test_ns", roots, "")
	skipped, err := m.Measure(t.Context())
	require.NoError(t, err)
	assert.InDelta(t, 10, treeSizes(t, reg)[ledgersData], 0)
	require.Len(t, skipped, 1)
	assert.Equal(t, "00001", filepath.Base(skipped[0]))
}

// TestImmutableFiles_UnreadableTree pins that a tree the node cannot read
// loses its series and does not keep its last value, and that the trees after
// it are still measured.
func TestImmutableFiles_UnreadableTree(t *testing.T) {
	roots := newTestRoots(t)
	writeFile(t, 20, roots.Ledgers, "a.pack")
	writeFile(t, 10, roots.TxHashIndex, "a.idx")

	reg := prometheus.NewRegistry()
	m := NewImmutableFiles(reg, "test_ns", roots, "")
	require.Len(t, measured(t, m, reg), 5)

	require.NoError(t, os.RemoveAll(roots.Ledgers))
	writeFile(t, 5, roots.TxHashIndex, "b.idx")
	_, err := m.Measure(t.Context())
	require.Error(t, err)
	sizes := treeSizes(t, reg)
	assert.NotContains(t, sizes, ledgersData, "the unreadable tree has no series")
	assert.InDelta(t, 15, sizes[txhashIndex], 0, "the last tree in the list is measured")
	assert.Len(t, sizes, 4)
}

// TestImmutableFiles_Run pins that Run measures at once and again at each
// interval, and returns when its context is done.
func TestImmutableFiles_Run(t *testing.T) {
	roots := newTestRoots(t)
	writeFile(t, 10, roots.Ledgers, "a.pack")
	reg := prometheus.NewRegistry()
	m := NewImmutableFiles(reg, "test_ns", roots, "")
	// On the test goroutine, because treeSizes can fail the test.
	waitForSize := func(want float64) {
		t.Helper()
		for deadline := time.Now().Add(10 * time.Second); treeSizes(t, reg)[ledgersData] != want; {
			require.True(t, time.Now().Before(deadline), "no measurement gave %v", want)
			time.Sleep(time.Millisecond)
		}
	}

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		m.Run(ctx, time.Millisecond, silentLogger())
	}()
	waitForSize(10)

	writeFile(t, 5, roots.Ledgers, "b.pack")
	waitForSize(15)

	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return")
	}
}

// TestImmutableFiles_RunLogsUnreadableOnce pins that Run logs the paths that
// the sum does not include and the tree that it cannot read, each only one
// time while it stays the same: a lost+found is there in each measurement.
func TestImmutableFiles_RunLogsUnreadableOnce(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can read each directory")
	}
	roots := newTestRoots(t)
	writeFile(t, 10, roots.Ledgers, "a.pack")
	lostFound := filepath.Join(roots.Ledgers, "lost+found")
	require.NoError(t, os.Mkdir(lostFound, 0o000))
	t.Cleanup(func() { _ = os.Chmod(lostFound, 0o700) }) // so that the temp dir can be removed
	require.NoError(t, os.RemoveAll(roots.Events))

	var logs bytes.Buffer // read only after Run returns
	logger := supportlog.New()
	logger.SetOutput(&logs)
	reg := prometheus.NewRegistry()
	m := NewImmutableFiles(reg, "test_ns", roots, "")

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		m.Run(ctx, time.Millisecond, logger)
	}()
	// A second measurement saw the new file, so there were two or more.
	for _, want := range []float64{10, 15} {
		for deadline := time.Now().Add(10 * time.Second); treeSizes(t, reg)[ledgersData] != want; {
			require.True(t, time.Now().Before(deadline), "no measurement gave %v", want)
			time.Sleep(time.Millisecond)
		}
		writeFile(t, 5, roots.Ledgers, "b.pack")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return")
	}
	assert.Equal(t, 1, strings.Count(logs.String(), "lost+found"), logs.String())
	assert.Equal(t, 1, strings.Count(logs.String(), "could not measure"), logs.String())
}
