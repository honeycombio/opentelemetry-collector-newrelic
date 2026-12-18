// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package newrelicreceiver

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/config/configgrpc"
	"go.opentelemetry.io/collector/config/configoptional"
	"go.opentelemetry.io/collector/consumer/consumererror"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"

	"github.com/honeycombio/opentelemetry-collector-newrelic/newrelicreceiver/internal/nrtrace"
)

// observerOverrides enables the trace observer on a free local port.
func observerOverrides(t *testing.T) *Config {
	cfg := configgrpc.NewDefaultServerConfig()
	cfg.NetAddr.Endpoint = freeAddr(t)
	return &Config{Observer: configoptional.Some(cfg)}
}

func dialObserver(t *testing.T, overrides *Config) nrtrace.IngestServiceClient {
	conn, err := grpc.NewClient(overrides.Observer.Get().NetAddr.Endpoint, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return nrtrace.NewIngestServiceClient(conn)
}

// streamContext carries what agents send as metadata on the stream.
func streamContext(t *testing.T, runID string) context.Context {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	return metadata.AppendToOutgoingContext(ctx, runTokenKey, runID, licenseKeyKey, "k")
}

// loadSpans reads spans the agents streamed, as protobuf JSON. They were captured with a stand-in
// trace observer from the agents named in each test, and the Python ones are cut down to the entry,
// datastore, external and error spans.
func loadSpans(t *testing.T, name string) []*nrtrace.Span {
	var raw []json.RawMessage
	require.NoError(t, json.Unmarshal(readFixture(t, name), &raw))
	spans := make([]*nrtrace.Span, len(raw))
	for i, r := range raw {
		spans[i] = new(nrtrace.Span)
		require.NoError(t, protojson.Unmarshal(r, spans[i]))
	}
	return spans
}

func standaloneRunID(t *testing.T, language, version string) string {
	runID, err := encodeRunID(runInfo{AppName: "checkout", Host: "host-1", Language: language, AgentVersion: version, PID: 42})
	require.NoError(t, err)
	return runID
}

// sendBatch sends one message and waits for its status, so the pipeline has seen the spans.
func sendBatch(t *testing.T, stream grpc.BidiStreamingClient[nrtrace.SpanBatch, nrtrace.RecordStatus], spans []*nrtrace.Span) *nrtrace.RecordStatus {
	require.NoError(t, stream.Send(&nrtrace.SpanBatch{Spans: spans}))
	status, err := stream.Recv()
	require.NoError(t, err)
	return status
}

func allSpans(sink *consumertest.TracesSink) []ptrace.Span {
	var spans []ptrace.Span
	for _, td := range sink.AllTraces() {
		for i := range td.ResourceSpans().Len() {
			for j := range td.ResourceSpans().At(i).ScopeSpans().Len() {
				ss := td.ResourceSpans().At(i).ScopeSpans().At(j).Spans()
				for k := range ss.Len() {
					spans = append(spans, ss.At(k))
				}
			}
		}
	}
	return spans
}

// The fixtures are spans streamed by the Go agent 3.46.0, the Python agent 14.5.0 and the PHP agent
// 12.15.0.45, each reporting a few transactions, some of which error.
func TestObserverConvertsAgentSpans(t *testing.T) {
	tests := []struct {
		name         string
		fixture      string
		language     string
		version      string
		dbSystem     string
		wantServer   int
		wantErrSpans int
	}{
		{name: "go", fixture: "go_observer_spans.json", language: "go", version: "3.46.0", dbSystem: "postgresql", wantServer: 4, wantErrSpans: 2},
		// The Python agent wraps the name and category of many spans in text, such as
		// `string_value: "http"`.
		{name: "python", fixture: "py_observer_spans.json", language: "python", version: "14.5.0", dbSystem: "sqlite", wantServer: 5, wantErrSpans: 3},
		// The PHP agent starts traces with a 64-bit trace ID.
		{name: "php", fixture: "php_observer_spans.json", language: "php", version: "12.15.0.45", dbSystem: "sqlite", wantServer: 3, wantErrSpans: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sink := new(consumertest.TracesSink)
			overrides := observerOverrides(t)
			startReceiver(t, overrides, sink, consumertest.NewNop())
			spans := loadSpans(t, tt.fixture)

			stream, err := dialObserver(t, overrides).RecordSpanBatch(streamContext(t, standaloneRunID(t, tt.language, tt.version)))
			require.NoError(t, err)
			// Two messages reach the pipeline as two calls, unbatched, and each gets a status.
			assert.EqualValues(t, 1, sendBatch(t, stream, spans[:2]).GetMessagesSeen())
			assert.EqualValues(t, 2, sendBatch(t, stream, spans[2:]).GetMessagesSeen())
			require.NoError(t, stream.CloseSend())
			_, err = stream.Recv()
			assert.ErrorIs(t, err, io.EOF, "a clean hang-up ends the stream with OK")

			require.Len(t, sink.AllTraces(), 2)
			rs := sink.AllTraces()[0].ResourceSpans().At(0)
			assert.Equal(t, map[string]any{
				"service.name":           "checkout",
				"telemetry.sdk.name":     "newrelic",
				"telemetry.sdk.language": tt.language,
				"telemetry.sdk.version":  tt.version,
				"host.name":              "host-1",
				"process.pid":            int64(42),
			}, rs.Resource().Attributes().AsRaw(), "the run token names the service, host and language")

			got := allSpans(sink)
			require.Len(t, got, len(spans))
			server, errSpans, datastores := 0, 0, 0
			for _, span := range got {
				attrs := span.Attributes().AsRaw()
				assert.NotContains(t, span.Name(), "string_value", "Python's wrapped text is unwrapped")
				assert.Equal(t, true, attrs["newrelic.sampled"], "the sampling decision is kept")
				assert.Greater(t, attrs["newrelic.priority"], 0.0, "the priority is kept")
				assert.False(t, span.TraceID().IsEmpty())
				if span.Kind() == ptrace.SpanKindServer {
					server++
				}
				if span.Status().Code() == ptrace.StatusCodeError {
					errSpans++
					assert.Equal(t, "exception", span.Events().At(0).Name())
				}
				if attrs["newrelic.category"] == "datastore" {
					datastores++
					assert.Equal(t, tt.dbSystem, attrs["db.system.name"])
				}
			}
			assert.Equal(t, tt.wantServer, server)
			assert.Equal(t, tt.wantErrSpans, errSpans)
			assert.Positive(t, datastores)
		})
	}
}

func TestObserverPythonCategoryIsUnwrapped(t *testing.T) {
	sink := new(consumertest.TracesSink)
	overrides := observerOverrides(t)
	startReceiver(t, overrides, sink, consumertest.NewNop())
	stream, err := dialObserver(t, overrides).RecordSpanBatch(streamContext(t, standaloneRunID(t, "python", "14.5.0")))
	require.NoError(t, err)
	sendBatch(t, stream, loadSpans(t, "py_observer_spans.json"))

	var external, db ptrace.Span
	for _, span := range allSpans(sink) {
		switch {
		case strings.HasPrefix(span.Name(), "External/"), span.Name() == "GET":
			external = span
		case span.Name() == "select users":
			db = span
		}
	}
	assert.Equal(t, ptrace.SpanKindClient, external.Kind())
	assert.Equal(t, "http", external.Attributes().AsRaw()["newrelic.category"])
	assert.Equal(t, "sqlite", db.Attributes().AsRaw()["db.system.name"])
	assert.Equal(t, "users", db.Attributes().AsRaw()["db.collection.name"])
}

func TestObserverRecordSpanKeepsUnsampledSpans(t *testing.T) {
	sink := new(consumertest.TracesSink)
	overrides := observerOverrides(t)
	startReceiver(t, overrides, sink, consumertest.NewNop())
	spans := loadSpans(t, "go_observer_spans.json")
	spans[1].Intrinsics["sampled"] = &nrtrace.AttributeValue{Value: &nrtrace.AttributeValue_BoolValue{BoolValue: false}}

	stream, err := dialObserver(t, overrides).RecordSpan(streamContext(t, standaloneRunID(t, "go", "3.46.0")))
	require.NoError(t, err)
	for i, span := range spans {
		require.NoError(t, stream.Send(span))
		status, err := stream.Recv()
		require.NoError(t, err)
		assert.EqualValues(t, i+1, status.GetMessagesSeen())
	}

	got := allSpans(sink)
	require.Len(t, got, len(spans))
	assert.Equal(t, false, got[1].Attributes().AsRaw()["newrelic.sampled"])
	assert.Equal(t, true, got[0].Attributes().AsRaw()["newrelic.sampled"])
}

// An agent that stops using the trace observer on UNIMPLEMENTED would never stream spans again.
func TestObserverRejectsUnknownRuns(t *testing.T) {
	nr := newFakeNewRelic(t)
	upstream := defaultUpstreamConfig()
	upstream.Endpoint = nr.URL
	passthrough := observerOverrides(t)
	passthrough.Upstream = configoptional.Some(upstream)

	standalone := observerOverrides(t)
	standaloneRun := standaloneRunID(t, "go", "3.46.0")
	tests := []struct {
		name      string
		overrides *Config
		token     string
	}{
		{name: "no token", overrides: standalone, token: ""},
		{name: "a run ID from another collector", overrides: standalone, token: "1234567"},
		{name: "a standalone run ID in passthrough mode", overrides: passthrough, token: standaloneRun},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sink := new(consumertest.TracesSink)
			startReceiver(t, tt.overrides, sink, consumertest.NewNop())
			stream, err := dialObserver(t, tt.overrides).RecordSpanBatch(streamContext(t, tt.token))
			require.NoError(t, err)
			_ = stream.Send(&nrtrace.SpanBatch{Spans: loadSpans(t, "go_observer_spans.json")})
			_, err = stream.Recv()
			assert.Equal(t, codes.Unauthenticated, status.Code(err))
			assert.Empty(t, sink.AllTraces())
		})
	}
}

func TestObserverPipelineErrors(t *testing.T) {
	nr := newFakeNewRelic(t)
	upstream := defaultUpstreamConfig()
	upstream.Endpoint = nr.URL

	t.Run("a retryable error ends the stream so the agent backs off", func(t *testing.T) {
		overrides := observerOverrides(t)
		startReceiver(t, overrides, consumertest.NewErr(errors.New("busy")), consumertest.NewNop())
		stream, err := dialObserver(t, overrides).RecordSpanBatch(streamContext(t, standaloneRunID(t, "go", "3.46.0")))
		require.NoError(t, err)
		require.NoError(t, stream.Send(&nrtrace.SpanBatch{Spans: loadSpans(t, "go_observer_spans.json")}))
		_, err = stream.Recv()
		assert.Equal(t, codes.Unavailable, status.Code(err))
		assert.ErrorContains(t, err, "busy")
	})

	t.Run("a permanent error drops the message and keeps the stream", func(t *testing.T) {
		overrides := observerOverrides(t)
		startReceiver(t, overrides, consumertest.NewErr(consumererror.NewPermanent(errors.New("bad"))), consumertest.NewNop())
		stream, err := dialObserver(t, overrides).RecordSpanBatch(streamContext(t, standaloneRunID(t, "go", "3.46.0")))
		require.NoError(t, err)
		spans := loadSpans(t, "go_observer_spans.json")
		assert.EqualValues(t, 1, sendBatch(t, stream, spans).GetMessagesSeen())
		assert.EqualValues(t, 2, sendBatch(t, stream, spans).GetMessagesSeen())
	})

	t.Run("in passthrough mode the agent is not told, as New Relic has the spans", func(t *testing.T) {
		overrides := observerOverrides(t)
		overrides.Upstream = configoptional.Some(upstream)
		addr := startReceiver(t, overrides, consumertest.NewErr(errors.New("busy")), consumertest.NewNop())
		stream, err := dialObserver(t, overrides).RecordSpanBatch(streamContext(t, connectThrough(t, addr)))
		require.NoError(t, err)
		spans := loadSpans(t, "go_observer_spans.json")
		assert.EqualValues(t, 1, sendBatch(t, stream, spans).GetMessagesSeen())
		assert.EqualValues(t, 2, sendBatch(t, stream, spans).GetMessagesSeen())
	})
}

// Streams last as long as the agent runs, so shutdown has to end them.
func TestObserverShutdownEndsOpenStreams(t *testing.T) {
	overrides := observerOverrides(t)
	_, r := newStartedReceiver(t, overrides, consumertest.NewNop(), consumertest.NewNop())
	stream, err := dialObserver(t, overrides).RecordSpanBatch(streamContext(t, standaloneRunID(t, "go", "3.46.0")))
	require.NoError(t, err)
	sendBatch(t, stream, loadSpans(t, "go_observer_spans.json"))

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	start := time.Now()
	require.NoError(t, r.Shutdown(ctx))
	assert.Less(t, time.Since(start), 2*time.Second, "shutdown must not wait for the agent to hang up")
	_, err = stream.Recv()
	assert.Error(t, err)
}

func TestObserverNeedsNoTracesPipeline(t *testing.T) {
	overrides := observerOverrides(t)
	startReceiver(t, overrides, nil, consumertest.NewNop())
	stream, err := dialObserver(t, overrides).RecordSpanBatch(streamContext(t, standaloneRunID(t, "go", "3.46.0")))
	require.NoError(t, err)
	assert.EqualValues(t, 1, sendBatch(t, stream, loadSpans(t, "go_observer_spans.json")).GetMessagesSeen())
}

func TestObserverPassthroughSendsSampledSpansToNewRelic(t *testing.T) {
	nr := newFakeNewRelic(t)
	upstream := defaultUpstreamConfig()
	upstream.Endpoint = nr.URL
	overrides := observerOverrides(t)
	overrides.Upstream = configoptional.Some(upstream)
	traces := new(consumertest.TracesSink)
	addr := startReceiver(t, overrides, traces, consumertest.NewNop())

	// The Go agent compresses its calls with gzip, and reports the trace observer in connect.
	connect := []byte(`[{"pid":1,"language":"go","agent_version":"3.46.0","host":"h","app_name":["checkout"],` +
		`"settings":{"InfiniteTracing":{"SpanEvents":{"QueueSize":10000},"TraceObserver":{"Host":"127.0.0.1","Port":4443}}}}]`)
	var reply struct {
		AgentRunID string `json:"agent_run_id"`
	}
	require.Equal(t, 200, post(t, addr, "preconnect", "", "NewRelic-Go-Agent/3.46.0", "", []byte(`[]`), nil))
	require.Equal(t, 200, post(t, addr, "connect", "", "NewRelic-Go-Agent/3.46.0", "gzip", gzipBytes(t, connect), &reply))
	var forwarded []struct {
		Settings struct {
			InfiniteTracing struct {
				SpanEvents    map[string]int
				TraceObserver struct {
					Host string
					Port int
				}
			}
		}
	}
	require.NoError(t, json.Unmarshal(nr.callsTo("connect")[0].body, &forwarded))
	assert.Equal(t, "", forwarded[0].Settings.InfiniteTracing.TraceObserver.Host, "New Relic sees an agent without a trace observer")
	assert.Equal(t, 443, forwarded[0].Settings.InfiniteTracing.TraceObserver.Port)
	assert.Equal(t, 10000, forwarded[0].Settings.InfiniteTracing.SpanEvents["QueueSize"], "other settings are untouched")

	// New Relic's span harvest limit is 2: the two highest-priority sampled spans go to it.
	span := func(guid string, sampled bool, priority float64) *nrtrace.Span {
		return &nrtrace.Span{
			TraceId: "0123456789abcdef0123456789abcdef",
			Intrinsics: map[string]*nrtrace.AttributeValue{
				"type":      stringAttribute("Span"),
				"traceId":   stringAttribute("0123456789abcdef0123456789abcdef"),
				"guid":      stringAttribute(guid),
				"name":      stringAttribute("Datastore/statement/Postgres/users/SELECT"),
				"category":  stringAttribute("datastore"),
				"sampled":   {Value: &nrtrace.AttributeValue_BoolValue{BoolValue: sampled}},
				"priority":  {Value: &nrtrace.AttributeValue_DoubleValue{DoubleValue: priority}},
				"timestamp": {Value: &nrtrace.AttributeValue_IntValue{IntValue: 1797591094263}},
				"duration":  {Value: &nrtrace.AttributeValue_DoubleValue{DoubleValue: 2}},
			},
			UserAttributes:  map[string]*nrtrace.AttributeValue{"order.id": {Value: &nrtrace.AttributeValue_IntValue{IntValue: 7}}},
			AgentAttributes: map[string]*nrtrace.AttributeValue{"db.collection": stringAttribute("users")},
		}
	}
	stream, err := dialObserver(t, overrides).RecordSpanBatch(streamContext(t, reply.AgentRunID))
	require.NoError(t, err)
	noPriority := span("0000000000000005", true, 0) // sampled, but with no priority it ranks last
	delete(noPriority.Intrinsics, "priority")
	sendBatch(t, stream, []*nrtrace.Span{
		noPriority,
		span("0000000000000001", true, 0.5),
		span("0000000000000002", true, 1.7029449939727783),
		span("0000000000000003", false, 9), // streamed, but New Relic would not have kept it
		span("0000000000000004", true, 1.0),
	})
	assert.Len(t, allSpans(traces), 5, "the pipeline gets every span, sampled or not")

	require.Eventually(t, func() bool { return len(nr.callsTo("span_event_data")) > 0 }, 5*time.Second, 10*time.Millisecond)
	call := nr.callsTo("span_event_data")[0]
	assert.Equal(t, fakeNRRunID, call.runID, "New Relic's run ID, not the receiver's")
	assert.Equal(t, "gzip", call.encoding)
	assert.Equal(t, "NewRelic-Go-Agent/3.46.0", call.headers.Get("User-Agent"))

	var payload []json.RawMessage
	require.NoError(t, json.Unmarshal(call.body, &payload))
	require.Len(t, payload, 3)
	assert.JSONEq(t, `"`+fakeNRRunID+`"`, string(payload[0]))
	assert.JSONEq(t, `{"reservoir_size":2,"events_seen":4}`, string(payload[1]), "events seen counts the sampled spans")
	// The agent's own JSON: priority rounded to six places, an integral double still a double.
	assert.JSONEq(t, `[
		[{"type":"Span","traceId":"0123456789abcdef0123456789abcdef","guid":"0000000000000002","name":"Datastore/statement/Postgres/users/SELECT","category":"datastore","sampled":true,"priority":1.702945,"timestamp":1797591094263,"duration":2.0},{"order.id":7},{"db.collection":"users"}],
		[{"type":"Span","traceId":"0123456789abcdef0123456789abcdef","guid":"0000000000000004","name":"Datastore/statement/Postgres/users/SELECT","category":"datastore","sampled":true,"priority":1.0,"timestamp":1797591094263,"duration":2.0},{"order.id":7},{"db.collection":"users"}]
	]`, string(payload[2]))
	assert.Contains(t, string(payload[2]), `"duration":2.0`)
}

func TestObserverPassthroughSendsLeftoverSpansWhenTheStreamEnds(t *testing.T) {
	nr := newFakeNewRelic(t)
	upstream := defaultUpstreamConfig()
	upstream.Endpoint = nr.URL
	overrides := observerOverrides(t)
	overrides.Upstream = configoptional.Some(upstream)
	startReceiver(t, overrides, consumertest.NewNop(), consumertest.NewNop())

	// A harvest period far longer than the test.
	runID, err := encodeRunID(runInfo{AppName: "checkout", NewRelicRunID: fakeNRRunID, SpanReportPeriodMs: 3_600_000})
	require.NoError(t, err)
	stream, err := dialObserver(t, overrides).RecordSpanBatch(streamContext(t, runID))
	require.NoError(t, err)
	spans := loadSpans(t, "go_observer_spans.json")
	sendBatch(t, stream, spans)
	assert.Empty(t, nr.callsTo("span_event_data"))

	require.NoError(t, stream.CloseSend())
	_, err = stream.Recv()
	require.ErrorIs(t, err, io.EOF)
	require.Eventually(t, func() bool { return len(nr.callsTo("span_event_data")) == 1 }, 5*time.Second, 10*time.Millisecond)
}

// The Python agent labels small bodies "Identity" and compresses big ones.
func TestObserverPassthroughCompressesBigHarvestsLikePython(t *testing.T) {
	nr := newFakeNewRelic(t)
	upstream := defaultUpstreamConfig()
	upstream.Endpoint = nr.URL
	overrides := observerOverrides(t)
	overrides.Upstream = configoptional.Some(upstream)
	startReceiver(t, overrides, consumertest.NewNop(), consumertest.NewNop())

	runID, err := encodeRunID(runInfo{AppName: "checkout", NewRelicRunID: fakeNRRunID, SpanReportPeriodMs: 100, ContentEncoding: "Identity"})
	require.NoError(t, err)
	stream, err := dialObserver(t, overrides).RecordSpanBatch(streamContext(t, runID))
	require.NoError(t, err)
	small := loadSpans(t, "py_observer_spans.json")[:1]
	big := loadSpans(t, "py_observer_spans.json")[:1]
	big[0].UserAttributes = map[string]*nrtrace.AttributeValue{"payload": stringAttribute(strings.Repeat("x", 100_000))}

	sendBatch(t, stream, small)
	require.Eventually(t, func() bool { return len(nr.callsTo("span_event_data")) == 1 }, 5*time.Second, 10*time.Millisecond)
	sendBatch(t, stream, big)
	require.Eventually(t, func() bool { return len(nr.callsTo("span_event_data")) == 2 }, 5*time.Second, 10*time.Millisecond)
	calls := nr.callsTo("span_event_data")
	assert.Equal(t, "Identity", calls[0].encoding)
	assert.Equal(t, "gzip", calls[1].encoding)
}

func TestStreamedSpanEvent(t *testing.T) {
	event := streamedSpanEvent(&nrtrace.Span{
		TraceId: "abcdef0123456789",
		Intrinsics: map[string]*nrtrace.AttributeValue{
			"name":     stringAttribute(`string_value: "Python/WSGI/Application"` + "\n"),
			"priority": {Value: &nrtrace.AttributeValue_DoubleValue{DoubleValue: 1.587071180343628}},
			"duration": {Value: &nrtrace.AttributeValue_DoubleValue{DoubleValue: 3}},
			"nan":      {Value: &nrtrace.AttributeValue_DoubleValue{DoubleValue: math.NaN()}},
		},
		UserAttributes: map[string]*nrtrace.AttributeValue{
			// Only intrinsics carry the Python agent's wrapped text; a user's own value stays.
			"note":  stringAttribute(`string_value: "hello"`),
			"count": {Value: &nrtrace.AttributeValue_IntValue{IntValue: 3}},
			"ratio": {Value: &nrtrace.AttributeValue_DoubleValue{DoubleValue: 0.25}},
			"ok":    {Value: &nrtrace.AttributeValue_BoolValue{BoolValue: true}},
		},
	})
	body, err := json.Marshal(event)
	require.NoError(t, err)
	assert.JSONEq(t, `[
		{"name":"Python/WSGI/Application","priority":1.587071,"duration":3.0,"type":"Span","traceId":"abcdef0123456789"},
		{"note":"string_value: \"hello\"","count":3,"ratio":0.25,"ok":true},
		{}
	]`, string(body))
	assert.Contains(t, string(body), `"duration":3.0`)
	assert.Contains(t, string(body), `"count":3,`)
}

func TestBlankTraceObserver(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want string
	}{
		{
			name: "go",
			in:   `[{"pid":1,"settings":{"InfiniteTracing":{"SpanEvents":{"QueueSize":10000},"TraceObserver":{"Host":"127.0.0.1","Port":4443}},"Other":1}}]`,
			want: `[{"pid":1,"settings":{"InfiniteTracing":{"SpanEvents":{"QueueSize":10000},"TraceObserver":{"Host":"","Port":443}},"Other":1}}]`,
		},
		{
			name: "php",
			in:   `[{"settings":{"newrelic.infinite_tracing.trace_observer.host":"127.0.0.1","newrelic.infinite_tracing.trace_observer.port":"4443","newrelic.appname":"x"}}]`,
			want: `[{"settings":{"newrelic.infinite_tracing.trace_observer.host":"no value","newrelic.infinite_tracing.trace_observer.port":"443","newrelic.appname":"x"}}]`,
		},
		{name: "python reports no observer in connect", in: `[{"settings":{"browser_monitoring.debug":false}}]`, want: `[{"settings":{"browser_monitoring.debug":false}}]`},
		{name: "not a connect payload", in: `{"a":1}`, want: `{"a":1}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.JSONEq(t, tt.want, string(blankTraceObserver([]byte(tt.in))))
		})
	}
}

func stringAttribute(s string) *nrtrace.AttributeValue {
	return &nrtrace.AttributeValue{Value: &nrtrace.AttributeValue_StringValue{StringValue: s}}
}
