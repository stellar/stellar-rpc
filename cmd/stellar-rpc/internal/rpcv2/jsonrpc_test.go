package rpcv2

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/creachadair/jrpc2"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	protocol "github.com/stellar/go-stellar-sdk/protocols/rpc"

	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/host"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/adapters"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/chunk"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/config"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/eventsapi"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/feewindow"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/geometry"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/observability"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/query"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/rpcv2test"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/stores/hotchunk"
)

func defaultsConfig(t *testing.T) config.Config {
	t.Helper()
	cfg, err := config.ParseConfig(nil)
	require.NoError(t, err)
	return cfg
}

// seedServingRegistry seeds one hot-ready chunk-0 ledger (seq 2) and returns a
// registry serving it.
func seedServingRegistry(t *testing.T) *query.Registry {
	t.Helper()
	cat, _ := testCatalog(t)
	r := query.NewRegistry(cat, geometry.NewRetention(0, 0))
	const c = chunk.ID(0)
	rpcv2test.SeedHotChunkLCMs(t, cat, c, func(d *hotchunk.DB) {
		r.PublishHandle(c, d)
	}, rpcv2test.ZeroTxLCMBytes(t, chunk.FirstLedgerSeq))
	r.SetLatestLedger(chunk.FirstLedgerSeq, query.CloseTimeAt(time.Now().Unix()))
	return r
}

func testHandlerParams(t *testing.T, r *query.Registry) handlerParams {
	t.Helper()
	return handlerParams{
		daemon:            host.MakeNoOpDaemon(),
		logger:            silentLogger(),
		metrics:           observability.NopMetrics{},
		registry:          r,
		ledgerReader:      adapters.NewLedgerReader(),
		transactionReader: adapters.NewTransactionReader("test passphrase", nil),
		feeWindows:        feewindow.NewFeeWindows(10, 10),
		networkPassphrase: "test passphrase",
		retention:         geometry.NewRetention(0, 0),
	}
}

func newTestRPCServer(t *testing.T, r *query.Registry) string {
	t.Helper()
	handler := newJSONRPCHandler(defaultsConfig(t), testHandlerParams(t, r))
	srv := httptest.NewServer(handler)
	t.Cleanup(func() {
		srv.Close()
		handler.Close()
	})
	return srv.URL
}

// The v1 shim answers over the real server: the method name in the table,
// the wrapper's read view, and the v1 short-page cursor (the end of the
// scanned window, not an event id).
func TestJSONRPCHandler_ServesGetEventsV1(t *testing.T) {
	url := newTestRPCServer(t, seedServingRegistry(t))

	out := rpcv2test.PostRPC(t, url, "getEvents", `{"startLedger":2}`)
	require.Nil(t, out.Error)
	var result struct {
		Events       []json.RawMessage `json:"events"`
		Cursor       string            `json:"cursor"`
		LatestLedger uint32            `json:"latestLedger"`
		OldestLedger uint32            `json:"oldestLedger"`
	}
	require.NoError(t, json.Unmarshal(out.Result, &result))
	assert.Empty(t, result.Events, "the fixture ledger carries no events")
	windowEnd := protocol.MaxCursor
	windowEnd.Ledger = chunk.FirstLedgerSeq
	assert.Equal(t, windowEnd.String(), result.Cursor)
	assert.Equal(t, uint32(chunk.FirstLedgerSeq), result.LatestLedger)
	assert.Equal(t, uint32(chunk.FirstLedgerSeq), result.OldestLedger)
}

// The registered handler answers over the real server, so this covers
// the wiring the eventsapi tests cannot: the method name in the table,
// and the wrapper's read view reaching a handler that is not an adapter.
func TestJSONRPCHandler_ServesQueryEvents(t *testing.T) {
	url := newTestRPCServer(t, seedServingRegistry(t))

	out := rpcv2test.PostRPC(t, url, "queryEvents",
		`{"minLedger":2,"maxLedger":2}`)
	require.Nil(t, out.Error)
	var result struct {
		Events       []json.RawMessage `json:"events"`
		Cursor       string            `json:"cursor"`
		ScanStatus   string            `json:"scanStatus"`
		LatestLedger uint32            `json:"latestLedger"`
	}
	require.NoError(t, json.Unmarshal(out.Result, &result))
	assert.Empty(t, result.Events, "the fixture ledger carries no events")
	assert.Equal(t, protocol.ScanStatusComplete, result.ScanStatus)
	assert.Empty(t, result.Cursor)
	assert.Equal(t, uint32(chunk.FirstLedgerSeq), result.LatestLedger)
}

// The table hands the metrics to the queryEvents handler, so requests over
// the real server reach the registry. The unknown field fails in the
// handler's own decoder, a path the eventsapi tests cannot reach.
func TestJSONRPCHandler_QueryEventsRecordsMetrics(t *testing.T) {
	registry := prometheus.NewRegistry()
	params := testHandlerParams(t, seedServingRegistry(t))
	params.eventsMetrics = eventsapi.NewMetrics(registry, "test_ns")
	handler := newJSONRPCHandler(defaultsConfig(t), params)
	srv := httptest.NewServer(handler)
	t.Cleanup(func() {
		srv.Close()
		handler.Close()
	})

	out := rpcv2test.PostRPC(t, srv.URL, "queryEvents", `{"minLedger":2,"maxLedger":2}`)
	require.Nil(t, out.Error)
	out = rpcv2test.PostRPC(t, srv.URL, "queryEvents", `{"minLedger":2,"bogus":1}`)
	require.NotNil(t, out.Error)

	families, err := registry.Gather()
	require.NoError(t, err)
	var termSamples uint64
	var invalidParams float64
	for _, family := range families {
		switch family.GetName() {
		case "test_ns_query_events_distinct_terms":
			termSamples = family.GetMetric()[0].GetHistogram().GetSampleCount()
		case "test_ns_query_events_rejections_total":
			for _, metric := range family.GetMetric() {
				if metric.GetLabel()[0].GetValue() == protocol.ErrorReasonInvalidParams {
					invalidParams = metric.GetCounter().GetValue()
				}
			}
		}
	}
	assert.Equal(t, uint64(1), termSamples, "the undecodable request never reaches the term count")
	assert.InDelta(t, float64(1), invalidParams, 0)
}

// An invalid request must reach the client as typed error data, not as a
// bare message.
func TestJSONRPCHandler_QueryEventsReportsTypedErrorData(t *testing.T) {
	url := newTestRPCServer(t, seedServingRegistry(t))

	out := rpcv2test.PostRPC(t, url, "queryEvents", `{"minLedger":2,"limit":9999}`)
	require.NotNil(t, out.Error)
	assert.EqualValues(t, jrpc2.InvalidParams, out.Error.Code)
	var data struct {
		Reason string `json:"reason"`
	}
	require.NoError(t, json.Unmarshal(out.Error.Data, &data))
	assert.Equal(t, protocol.ErrorReasonInvalidParams, data.Reason)
}

// A cursor that does not decode gets a typed cursor_malformed error and the
// server keeps serving. The decoder itself is fuzzed in the query package.
func TestJSONRPCHandler_QueryEventsRejectsMalformedCursors(t *testing.T) {
	url := newTestRPCServer(t, seedServingRegistry(t))

	first := rpcv2test.PostRPC(t, url, protocol.QueryEventsMethodName, `{"minLedger":2,"limit":1}`)
	require.Nil(t, first.Error)
	var page struct {
		Cursor string `json:"cursor"`
	}
	require.NoError(t, json.Unmarshal(first.Result, &page))
	require.NotEmpty(t, page.Cursor, "an open range at the tip hands back a cursor")
	c := page.Cursor
	prefixEnd := strings.IndexByte(c, '_') + 1
	require.Positive(t, prefixEnd, "cursor %q has no prefix separator", c)
	prefix, body := c[:prefixEnd], c[prefixEnd:]

	flipped := "A"
	if strings.HasSuffix(body, "A") {
		flipped = "B"
	}
	for name, cursor := range map[string]string{
		"prefix only":         prefix,
		"body only":           body,
		"truncated body":      prefix + body[:len(body)/2],
		"flipped last char":   prefix + body[:len(body)-1] + flipped,
		"doubled body":        prefix + body + body,
		"v1 shaped cursor":    "0000000137438953472-0000000000",
		"wrong prefix":        "gec0_" + body,
		"garbage":             prefix + "!!!not-base64!!!",
		"extra trailing char": c + "A",
		"whitespace inside":   prefix + " " + body,
		"very long":           prefix + strings.Repeat("A", 4096),
	} {
		t.Run(name, func(t *testing.T) {
			params, err := json.Marshal(map[string]string{"cursor": cursor})
			require.NoError(t, err)
			out := rpcv2test.PostRPC(t, url, protocol.QueryEventsMethodName, string(params))
			require.NotNil(t, out.Error)
			assert.EqualValues(t, jrpc2.InvalidParams, out.Error.Code, "message: %s", out.Error.Message)
			var data struct {
				Reason string `json:"reason"`
			}
			require.NoError(t, json.Unmarshal(out.Error.Data, &data))
			assert.Equal(t, protocol.ErrorReasonCursorMalformed, data.Reason,
				"message: %s", out.Error.Message)
		})
	}

	again := rpcv2test.PostRPC(t, url, protocol.QueryEventsMethodName, `{"minLedger":2,"limit":1}`)
	require.Nil(t, again.Error, "the server must still serve after a burst of malformed cursors")
}

// Every field is optional, so a typo would widen the query rather than fail.
func TestJSONRPCHandler_QueryEventsRejectsUnknownFields(t *testing.T) {
	url := newTestRPCServer(t, seedServingRegistry(t))

	for name, params := range map[string]string{
		"top level":      `{"minLedger":2,"maxLedgor":2}`,
		"in a filter":    `{"minLedger":2,"filters":[{"topicc1":"AAAA"}]}`,
		"array params":   `[2]`,
		"negative limit": `{"minLedger":2,"limit":-1}`,
		"wrong type":     `{"minLedger":"abc"}`,
		"filter not obj": `{"minLedger":2,"filters":[7]}`,
	} {
		t.Run(name, func(t *testing.T) {
			out := rpcv2test.PostRPC(t, url, protocol.QueryEventsMethodName, params)
			require.NotNil(t, out.Error)
			assert.EqualValues(t, jrpc2.InvalidParams, out.Error.Code)
			var data struct {
				Reason string `json:"reason"`
			}
			require.NoError(t, json.Unmarshal(out.Error.Data, &data))
			assert.Equal(t, protocol.ErrorReasonInvalidParams, data.Reason)
			assert.NotContains(t, out.Error.Message, "json:",
				"the decoder's own prefix is not the client's business")
			assert.NotContains(t, out.Error.Message, "protocol.",
				"a Go type name is not the client's business")
			assert.NotContains(t, out.Error.Message, "Go struct",
				"the decoder's phrasing is not the client's business")
		})
	}
}

func TestJSONRPCHandler_ServesLatestLedgerFromRegistry(t *testing.T) {
	url := newTestRPCServer(t, seedServingRegistry(t))

	out := rpcv2test.PostRPC(t, url, "getLatestLedger", `{}`)
	require.Nil(t, out.Error)
	var result struct {
		Sequence uint32 `json:"sequence"`
	}
	require.NoError(t, json.Unmarshal(out.Result, &result))
	assert.Equal(t, uint32(chunk.FirstLedgerSeq), result.Sequence)
}

// The server takes its batch cap from [service].max_request_batch_size.
func TestJSONRPCHandler_CapsBatchSize(t *testing.T) {
	url := newTestRPCServer(t, seedServingRegistry(t))
	post := func(calls int) string {
		call := `{"jsonrpc":"2.0","id":1,"method":"getLatestLedger"}`
		body := "[" + strings.TrimSuffix(strings.Repeat(call+",", calls), ",") + "]"
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, url, strings.NewReader(body))
		require.NoError(t, err)
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		defer resp.Body.Close()
		out, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		return string(out)
	}

	limit := int(config.DefaultMaxRequestBatchSize)
	assert.Equal(t, limit, strings.Count(post(limit), `"result"`))
	over := post(limit + 1)
	assert.Contains(t, over, fmt.Sprintf("batch exceeds the limit of %d calls", limit))
	assert.NotContains(t, over, `"result"`)
}

func TestJSONRPCHandler_HealthyOverFreshRegistryStamp(t *testing.T) {
	url := newTestRPCServer(t, seedServingRegistry(t))

	out := rpcv2test.PostRPC(t, url, "getHealth", `{}`)
	require.Nil(t, out.Error)
	var result struct {
		Status string `json:"status"`
	}
	require.NoError(t, json.Unmarshal(out.Result, &result))
	assert.Equal(t, "healthy", result.Status)
}

func TestJSONRPCHandler_HealthGatedUntilFirstCommit(t *testing.T) {
	r := seedServingRegistry(t)
	r.SeedLatestAtBoot(chunk.FirstLedgerSeq)
	url := newTestRPCServer(t, r)

	out := rpcv2test.PostRPC(t, url, "getHealth", `{}`)
	require.NotNil(t, out.Error)
	assert.EqualValues(t, jrpc2.InternalError, out.Error.Code)
	assert.Contains(t, out.Error.Message, "since this process started")

	r.SetLatestLedger(chunk.FirstLedgerSeq+1, query.CloseTimeAt(time.Now().Unix()))
	out = rpcv2test.PostRPC(t, url, "getHealth", `{}`)
	require.Nil(t, out.Error)
	var result struct {
		Status string `json:"status"`
	}
	require.NoError(t, json.Unmarshal(out.Result, &result))
	assert.Equal(t, "healthy", result.Status)
}

func TestWrapAdapterRequest_PanicReleasesSharedView(t *testing.T) {
	logger, buf := capturingLogger()
	cat, _ := rpcv2test.OpenTestCatalogWith(t, testCPI, logger)
	r := query.NewRegistry(cat, geometry.NewRetention(0, 0))
	rpcv2test.SeedHotChunkLCMs(t, cat, chunk.ID(0),
		func(d *hotchunk.DB) { r.PublishHandle(chunk.ID(0), d) },
		rpcv2test.ZeroTxLCMBytes(t, chunk.FirstLedgerSeq))
	r.SetLatestLedger(chunk.FirstLedgerSeq, query.CloseTimeAt(time.Now().Unix()))
	reader := adapters.NewLedgerReader()

	wrapped := wrapAdapterRequest(func(ctx context.Context, _ *jrpc2.Request) (any, error) {
		_, err := reader.GetLatestLedgerSequence(ctx)
		require.NoError(t, err)
		panic("handler panic after acquiring the shared view")
	}, r, nil)

	assert.Panics(t, func() { _, _ = wrapped(context.Background(), testRequest(t, "getLatestLedger")) })

	require.NoError(t, cat.Close())
	assert.NotContains(t, buf.String(), "unreleased snapshot",
		"the deferred release must run during the panic unwind")
}

// testRequest returns a request of method.
func testRequest(t *testing.T, method string) *jrpc2.Request {
	t.Helper()
	parsed, err := jrpc2.ParseRequests([]byte(`{"jsonrpc":"2.0","id":1,"method":"` + method + `"}`))
	require.NoError(t, err)
	require.Len(t, parsed, 1)
	return parsed[0].ToRequest()
}

// The wrapper records the time that a request spent in each store, with the
// method of the request, also when the handler fails.
func TestWrapAdapterRequest_RecordsStoreTimes(t *testing.T) {
	cat, _ := rpcv2test.OpenTestCatalogWith(t, testCPI, silentLogger())
	r := query.NewRegistry(cat, geometry.NewRetention(0, 0))
	rpcv2test.SeedHotChunkLCMs(t, cat, chunk.ID(0),
		func(d *hotchunk.DB) { r.PublishHandle(chunk.ID(0), d) },
		rpcv2test.ZeroTxLCMBytes(t, chunk.FirstLedgerSeq))
	r.SetLatestLedger(chunk.FirstLedgerSeq, query.CloseTimeAt(time.Now().Unix()))

	metrics := prometheus.NewRegistry()
	readTime := observability.NewStoreReadTime(metrics, "test_ns")

	handlerErr := errors.New("handler")
	wrapped := wrapAdapterRequest(func(ctx context.Context, _ *jrpc2.Request) (any, error) {
		view, err := query.ViewFrom(ctx)
		require.NoError(t, err)
		require.NoError(t, view.WithLedger(chunk.FirstLedgerSeq, func([]byte) error { return nil }))
		return nil, handlerErr
	}, r, readTime)

	_, err := wrapped(context.Background(), testRequest(t, protocol.GetLedgersMethodName))
	require.ErrorIs(t, err, handlerErr)

	families, err := metrics.Gather()
	require.NoError(t, err)
	require.Len(t, families, 1)
	series := families[0].GetMetric()
	require.Len(t, series, 1, "one series: the request read RocksDB only")
	labels := series[0].GetLabel() // sorted by name: endpoint, store
	assert.Equal(t, protocol.GetLedgersMethodName, labels[0].GetValue())
	assert.Equal(t, "rocksdb", labels[1].GetValue())
	assert.Equal(t, uint64(1), series[0].GetHistogram().GetSampleCount())
}

// The method table gives its read time histogram to the wrapper: a request
// over the real server gets an observation with its method name.
func TestJSONRPCHandler_RecordsStoreTimes(t *testing.T) {
	metrics := prometheus.NewRegistry()
	p := testHandlerParams(t, seedServingRegistry(t))
	p.readTime = observability.NewStoreReadTime(metrics, "test_ns")
	handler := newJSONRPCHandler(defaultsConfig(t), p)
	srv := httptest.NewServer(handler)
	t.Cleanup(func() {
		srv.Close()
		handler.Close()
	})

	out := rpcv2test.PostRPC(t, srv.URL, "getEvents", `{"startLedger":2}`)
	require.Nil(t, out.Error)

	families, err := metrics.Gather()
	require.NoError(t, err)
	require.Len(t, families, 1)
	series := families[0].GetMetric()
	require.Len(t, series, 1)
	labels := series[0].GetLabel() // sorted by name: endpoint, store
	assert.Equal(t, protocol.GetEventsMethodName, labels[0].GetValue())
	assert.Equal(t, "rocksdb", labels[1].GetValue())
	assert.Equal(t, uint64(1), series[0].GetHistogram().GetSampleCount())
}

func TestDeriveLifecycleGrace_DefaultsGive55Seconds(t *testing.T) {
	cfg := defaultsConfig(t)
	// Defaults: 25s global cap dominates the 5/10/15s per-method budgets.
	assert.Equal(t, 55*time.Second, deriveLifecycleGrace(cfg.Service))
}

func TestDeriveLifecycleGrace_TracksARaisedMethodBudget(t *testing.T) {
	cfg := defaultsConfig(t)
	long := 2 * time.Minute
	cfg.Service.Methods.SimulateTransaction.MaxExecutionDuration = &long
	assert.Equal(t, long+graceMargin, deriveLifecycleGrace(cfg.Service))
}

// ReadMethods serves exactly the read methods, each through the per-request
// read view and with the getLedgers cap of the default config.
func TestReadMethods(t *testing.T) {
	methods := ReadMethods(config.Config{}, seedServingRegistry(t), "test passphrase", silentLogger())
	assert.ElementsMatch(t, readMethodNames, slices.Collect(maps.Keys(methods)))

	client := rpcv2test.NewLocalClient(t, methods)
	var latest protocol.GetLatestLedgerResponse
	require.NoError(t, client.CallResult(context.Background(), protocol.GetLatestLedgerMethodName, nil, &latest))
	assert.Equal(t, uint32(chunk.FirstLedgerSeq), latest.Sequence)

	var ledgers protocol.GetLedgersResponse
	require.NoError(t, client.CallResult(context.Background(), protocol.GetLedgersMethodName,
		protocol.GetLedgersRequest{StartLedger: chunk.FirstLedgerSeq}, &ledgers))
	require.Len(t, ledgers.Ledgers, 1)

	err := client.CallResult(context.Background(), protocol.GetLedgersMethodName,
		protocol.GetLedgersRequest{
			StartLedger: chunk.FirstLedgerSeq,
			Pagination:  &protocol.LedgerPaginationOptions{Limit: config.DefaultGetLedgersMaxLimit + 1},
		}, &ledgers)
	require.ErrorContains(t, err, "limit must not exceed")
}
