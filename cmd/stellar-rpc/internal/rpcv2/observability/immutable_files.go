package observability

import (
	"context"
	"errors"
	"io/fs"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	supportlog "github.com/stellar/go-stellar-sdk/support/log"

	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/geometry"
)

// fileTree is one directory tree of immutable files, with the label values of
// its series.
type fileTree struct {
	dataType string // ledgers, txhash or events
	kind     string // data or index
	root     string
}

// immutableFileTrees returns the five trees of immutable files under roots.
// The data_type values are the ones on the ingest metrics.
func immutableFileTrees(roots geometry.Roots) []fileTree {
	const (
		ledgers, events, txhash = "ledgers", "events", "txhash"
		data, index             = "data", "index"
	)
	return []fileTree{
		{dataType: ledgers, kind: data, root: roots.Ledgers},
		{dataType: events, kind: data, root: roots.Events},
		{dataType: events, kind: index, root: roots.EventsIndex},
		{dataType: txhash, kind: data, root: roots.TxHashRaw},
		{dataType: txhash, kind: index, root: roots.TxHashIndex},
	}
}

// ImmutableFiles exports the total size of the node's immutable files, for
// each directory tree. It measures the trees on a timer and not at each
// scrape: a measurement lists each directory, and a slow disk must not delay
// the metrics response.
type ImmutableFiles struct {
	trees []fileTree
	// otherRoots is each storage root of the node. The config lets one root
	// be inside a different one, and a tree does not count the files of a
	// root inside it.
	otherRoots []string
	// captiveCorePath is the directory where captive core makes its own
	// directories. The config lets it be a root or be inside one.
	captiveCorePath string
	bytes           *prometheus.GaugeVec
	// measured is the time of the last measurement that came to its end. A
	// measurement that hangs on a disk keeps the last values, and only this
	// time shows their age.
	measured prometheus.Gauge
}

// NewImmutableFiles builds an ImmutableFiles for the trees under roots and
// MustRegisters it. It exports nothing until the first Measure. A tree does
// not count the directories that captive core makes in captiveCorePath.
func NewImmutableFiles(
	registry *prometheus.Registry, namespace string, roots geometry.Roots, captiveCorePath string,
) *ImmutableFiles {
	m := &ImmutableFiles{
		trees:           immutableFileTrees(roots),
		otherRoots:      roots.All(),
		captiveCorePath: captiveCorePath,
		bytes: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: namespace, Subsystem: subsystemStorage, Name: "immutable_files_bytes",
			Help: "total size of the immutable files, by data type and by kind (data or index); " +
				"the node measures it on a timer, so the value can be some minutes old " +
				"(no value while the node cannot read a directory tree)",
		}, []string{"data_type", "kind"}),
		measured: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace, Subsystem: subsystemStorage, Name: "immutable_files_measured_timestamp_seconds",
			Help: "Unix time of the end of the last measurement of the immutable files, " +
				"also one where the node could not read a tree (0 before the first one); " +
				"the sizes are as old as this time",
		}),
	}
	registry.MustRegister(m.bytes, m.measured)
	return m
}

// Run measures the trees now and then at each interval, until ctx is done.
func (m *ImmutableFiles) Run(ctx context.Context, interval time.Duration, logger *supportlog.Entry) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	// Each is logged only when it changes: a volume's lost+found is in each
	// measurement, and a tree can stay unreadable for a long time.
	var lastErr, lastSkipped string
	for {
		skipped, err := m.Measure(ctx)
		if text := errText(err); text != lastErr && ctx.Err() == nil {
			lastErr = text
			if err != nil {
				logger.WithError(err).Warn("could not measure the size of the immutable files")
			}
		}
		if list := strings.Join(skipped, ", "); list != lastSkipped && ctx.Err() == nil {
			lastSkipped = list
			if list != "" {
				logger.WithField("paths", list).Warn("the size of the immutable files does not include " +
					"these paths: the node cannot read them, or they are symlinks")
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func errText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

// Measure sets each tree's series to the total size of its files. A tree it
// cannot read loses its series: the last value would read as a current one.
// It returns the paths below the roots that it did not count: the ones it
// cannot read, and the symlinks.
func (m *ImmutableFiles) Measure(ctx context.Context) ([]string, error) {
	// The walk gives real paths, so it needs the real path of each directory.
	exclude := excluded{roots: make(map[string]struct{}, len(m.otherRoots))}
	for _, dir := range m.otherRoots {
		if resolved, err := realPath(dir); err == nil {
			exclude.roots[resolved] = struct{}{}
		}
	}
	if resolved, err := realPath(m.captiveCorePath); err == nil {
		exclude.captiveCorePath = resolved
	}

	var (
		skipped []string
		errs    []error
	)
	for _, tree := range m.trees {
		size, treeSkipped, err := treeSize(ctx, tree.root, exclude)
		if ctx.Err() != nil {
			// The walk did not complete, which says nothing about the tree.
			return skipped, ctx.Err()
		}
		if err != nil {
			m.bytes.DeleteLabelValues(tree.dataType, tree.kind)
			errs = append(errs, err)
			continue
		}
		m.bytes.WithLabelValues(tree.dataType, tree.kind).Set(float64(size))
		skipped = append(skipped, treeSkipped...)
	}
	m.measured.SetToCurrentTime()
	slices.Sort(skipped)
	return skipped, errors.Join(errs...)
}

// realPath is the absolute path with its symlinks resolved. The config permits
// a relative path, and the walk must give the same path for one directory from
// each root.
func realPath(path string) (string, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	return filepath.EvalSymlinks(abs)
}

// excluded is the directories whose files are in no sum, as real paths.
type excluded struct {
	roots           map[string]struct{}
	captiveCorePath string // "" when it does not exist
}

// has reports whether dir is a storage root, or a directory that captive core
// made: "captive-core" or "captive-core-<hex>" in its storage path.
func (e excluded) has(dir string) bool {
	if _, root := e.roots[dir]; root {
		return true
	}
	name := filepath.Base(dir)
	return e.captiveCorePath != "" && filepath.Dir(dir) == e.captiveCorePath &&
		(name == "captive-core" || strings.HasPrefix(name, "captive-core-"))
}

// treeSize sums the sizes of the regular files under root. It does not go
// into a directory that exclude has. It also returns the paths that it did
// not count: the ones the node cannot read, and the symlinks.
//
// The walk does not follow a symlink. An operator can make root a symlink to
// a different disk, so the walk starts at the real path. The node does not
// make a symlink below a root, so the walk only reports one.
func treeSize(ctx context.Context, root string, exclude excluded) (int64, []string, error) {
	root, err := realPath(root)
	if err != nil {
		return 0, nil, err
	}
	w := treeWalk{root: root, exclude: exclude}
	err = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		if err != nil {
			return w.skip(path, err)
		}
		return w.visit(path, d)
	})
	return w.total, w.skipped, err
}

// treeWalk is the state of one treeSize.
type treeWalk struct {
	root    string
	exclude excluded
	total   int64
	skipped []string
}

// visit adds one entry that the walk could read.
func (w *treeWalk) visit(path string, d fs.DirEntry) error {
	switch {
	case d.IsDir():
		if path != w.root && w.exclude.has(path) {
			return fs.SkipDir
		}
	case d.Type()&fs.ModeSymlink != 0:
		if target, err := filepath.EvalSymlinks(path); err == nil && !w.exclude.has(target) {
			w.report(path)
		}
	case d.Type().IsRegular():
		info, err := d.Info()
		if err != nil {
			// The node can list the directory but cannot read its entries,
			// so one report for the directory is sufficient.
			return w.skip(filepath.Dir(path), err)
		}
		w.total += info.Size()
	}
	return nil
}

// skip returns nil for an error that does not stop the walk, when it is not
// on the root. The node writes and deletes files during a walk, so an entry
// can be gone when its turn comes. A path the node cannot read, such as the
// lost+found of a volume, is not counted.
func (w *treeWalk) skip(path string, err error) error {
	switch {
	case path == w.root:
		return err
	case errors.Is(err, fs.ErrNotExist):
		return nil
	case errors.Is(err, fs.ErrPermission):
		w.report(path)
		return nil
	default:
		return err
	}
}

// report adds path one time. The walk gives the entries of one directory one
// after the other.
func (w *treeWalk) report(path string) {
	if len(w.skipped) == 0 || w.skipped[len(w.skipped)-1] != path {
		w.skipped = append(w.skipped, path)
	}
}
