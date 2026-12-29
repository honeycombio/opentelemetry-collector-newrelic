// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package newrelicreceiver

import (
	"bytes"
	"compress/gzip"
	"compress/zlib"
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/consumer/consumererror"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/receiver"
	"go.opentelemetry.io/collector/receiver/receivertest"

	"github.com/honeycombio/opentelemetry-collector-newrelic/newrelicreceiver/internal/metadata"
)

// The fixtures are span_event_data payloads captured from the Go agent 3.46.0, the Python agent
// 14.4.0, and the PHP agent 12.15.0.45, each reporting three transactions, the last of which
// errors. php-fpm is the PHP agent under php-fpm and nginx, serving web requests.
func TestAgentSession(t *testing.T) {
	tests := []struct {
		name        string
		fixture     string
		userAgent   string
		encoding    string
		connect     connectRequest
		keepsPort   bool
		wantKinds   map[ptrace.SpanKind]int
		wantErrSpan string
		wantErrMsg  string
		metrics     string
		wantMetrics []string
	}{
		{
			name:        "go",
			fixture:     "go_span_event_data.json",
			userAgent:   "NewRelic-Go-Agent/3.46.0",
			encoding:    "gzip",
			connect:     connectRequest{PID: 42, Language: "go", AgentVersion: "3.46.0", Host: "host-1", AppName: []string{"checkout;all-apps"}},
			keepsPort:   true,
			wantKinds:   map[ptrace.SpanKind]int{ptrace.SpanKindServer: 3, ptrace.SpanKindClient: 6},
			wantErrSpan: "GET",
			wantErrMsg:  "boom",
			metrics:     "go_metric_data.json",
			wantMetrics: []string{
				"db.client.operation.duration", "http.client.request.duration",
				"newrelic.apdex", "newrelic.transaction.duration", "newrelic.transaction.errors",
			},
		},
		{
			name:        "python",
			fixture:     "py_span_event_data.json",
			userAgent:   "NewRelic-PythonAgent/14.4.0 (Python 3.12.3 linux)",
			encoding:    "Identity",
			connect:     connectRequest{PID: 42, Language: "python", AgentVersion: "14.4.0", Host: "host-1", AppName: []string{"checkout;all-apps"}},
			wantKinds:   map[ptrace.SpanKind]int{ptrace.SpanKindServer: 3, ptrace.SpanKindClient: 6, ptrace.SpanKindUnspecified: 12},
			wantErrSpan: "Function/__main__:handler",
			wantErrMsg:  "boom",
			metrics:     "py_metric_data.json",
			wantMetrics: []string{
				"db.client.operation.duration", "http.client.request.duration",
				"newrelic.apdex", "newrelic.transaction.duration", "newrelic.transaction.errors",
				"process.cpu.time", "process.memory.usage",
			},
		},
		{
			// The PHP agent's daemon sends deflate bodies and needs the port in redirect_host.
			name:        "php",
			fixture:     "php_span_event_data.json",
			userAgent:   "NewRelic-PHP-Agent/12.15.0.45 NewRelic-GoDaemon/12.15.0.45",
			encoding:    "deflate",
			connect:     connectRequest{PID: 42, Language: "php", AgentVersion: "12.15.0.45", Host: "host-1", AppName: []string{"checkout;all-apps"}},
			keepsPort:   true,
			wantKinds:   map[ptrace.SpanKind]int{ptrace.SpanKindInternal: 3, ptrace.SpanKindClient: 3},
			wantErrSpan: "WebTransaction/Custom/checkout",
			wantErrMsg:  "Noticed exception 'RuntimeException' with message 'boom' in /srv/app/app.php:12",
			metrics:     "php_metric_data.json",
			// The PHP agent reports process RSS as Memory/Physical on Linux.
			wantMetrics: []string{
				"db.client.operation.duration", "newrelic.apdex", "newrelic.transaction.duration",
				"newrelic.transaction.errors", "process.cpu.time", "process.memory.usage",
			},
		},
		{
			name:        "php-fpm",
			fixture:     "php_fpm_span_event_data.json",
			userAgent:   "NewRelic-PHP-Agent/12.15.0.45 NewRelic-GoDaemon/12.15.0.45",
			encoding:    "deflate",
			connect:     connectRequest{PID: 42, Language: "php", AgentVersion: "12.15.0.45", Host: "host-1", AppName: []string{"checkout;all-apps"}},
			keepsPort:   true,
			wantKinds:   map[ptrace.SpanKind]int{ptrace.SpanKindServer: 3, ptrace.SpanKindClient: 3},
			wantErrSpan: "GET",
			wantErrMsg:  "Noticed exception 'RuntimeException' with message 'boom' in /srv/app/index.php:8",
			metrics:     "php_metric_data.json",
			wantMetrics: []string{
				"db.client.operation.duration", "newrelic.apdex", "newrelic.transaction.duration",
				"newrelic.transaction.errors", "process.cpu.time", "process.memory.usage",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sink := new(consumertest.TracesSink)
			metricsSink := new(consumertest.MetricsSink)
			addr := startReceiver(t, &Config{}, sink, metricsSink)

			var pre preconnectReply
			status := post(t, addr, "preconnect", "", tt.userAgent, "", []byte(`[{"high_security":false}]`), &pre)
			require.Equal(t, http.StatusOK, status)
			// The Go agent needs the port in redirect_host; other agents add their own.
			wantRedirect, _, err := net.SplitHostPort(addr)
			require.NoError(t, err)
			if tt.keepsPort {
				wantRedirect = addr
			}
			assert.Equal(t, wantRedirect, pre.RedirectHost)

			connectBody, err := json.Marshal([]connectRequest{tt.connect})
			require.NoError(t, err)
			var reply connectReply
			require.Equal(t, http.StatusOK, post(t, addr, "connect", "", tt.userAgent, "", connectBody, &reply))
			require.NotEmpty(t, reply.AgentRunID)
			assert.True(t, reply.CollectSpanEvents)
			assert.Equal(t, 10, reply.SamplingTarget)
			// Without account IDs, agents send no distributed tracing headers.
			assert.Equal(t, "1", reply.AccountID)
			assert.Equal(t, "1", reply.TrustedAccountKey)
			assert.Equal(t, "1", reply.PrimaryApplicationID)

			body := fixtureWithRunID(t, tt.fixture, reply.AgentRunID)
			switch tt.encoding {
			case "gzip":
				body = gzipBytes(t, body)
			case "deflate":
				body = deflateBytes(t, body)
			}
			require.Equal(t, http.StatusOK, post(t, addr, "span_event_data", reply.AgentRunID, tt.userAgent, tt.encoding, body, nil))

			require.Len(t, sink.AllTraces(), 1)
			td := sink.AllTraces()[0]
			rs := td.ResourceSpans().At(0)
			assert.Equal(t, map[string]any{
				"service.name":           "checkout",
				"telemetry.sdk.name":     "newrelic",
				"telemetry.sdk.language": tt.connect.Language,
				"telemetry.sdk.version":  tt.connect.AgentVersion,
				"host.name":              "host-1",
				"process.pid":            int64(42),
			}, rs.Resource().Attributes().AsRaw())
			assert.Equal(t, metadata.ScopeName, rs.ScopeSpans().At(0).Scope().Name())

			kinds := map[ptrace.SpanKind]int{}
			var errSpans []ptrace.Span
			spans := rs.ScopeSpans().At(0).Spans()
			for i := 0; i < spans.Len(); i++ {
				kinds[spans.At(i).Kind()]++
				if spans.At(i).Status().Code() == ptrace.StatusCodeError {
					errSpans = append(errSpans, spans.At(i))
				}
			}
			assert.Equal(t, tt.wantKinds, kinds)
			require.Len(t, errSpans, 1)
			assert.Equal(t, tt.wantErrSpan, errSpans[0].Name())
			assert.Equal(t, tt.wantErrMsg, errSpans[0].Status().Message())

			body = fixtureWithRunID(t, tt.metrics, reply.AgentRunID)
			require.Equal(t, http.StatusOK, post(t, addr, "metric_data", reply.AgentRunID, tt.userAgent, "", body, nil))
			require.Len(t, metricsSink.AllMetrics(), 1)
			rm := metricsSink.AllMetrics()[0].ResourceMetrics().At(0)
			assert.Equal(t, "checkout", rm.Resource().Attributes().AsRaw()["service.name"])
			var names []string
			for i := 0; i < rm.ScopeMetrics().At(0).Metrics().Len(); i++ {
				names = append(names, rm.ScopeMetrics().At(0).Metrics().At(i).Name())
			}
			assert.ElementsMatch(t, tt.wantMetrics, names)
		})
	}
}

func TestSpanFieldsFromGoAgent(t *testing.T) {
	var payload []json.RawMessage
	require.NoError(t, json.Unmarshal(readFixture(t, "go_span_event_data.json"), &payload))
	var events []json.RawMessage
	require.NoError(t, json.Unmarshal(payload[2], &events))

	td, skipped := spanEventsToTraces(runInfo{AppName: "checkout"}, events)
	require.Zero(t, skipped)
	spans := td.ResourceSpans().At(0).ScopeSpans().At(0).Spans()
	require.Equal(t, 9, spans.Len())

	// The first transaction in the fixture is a web request that makes a Postgres query
	// and an external call.
	db := spans.At(0)
	assert.Equal(t, "964492fa67a0688a711b0c012163c0bb", db.TraceID().String())
	assert.Equal(t, "8ecc74959765051a", db.SpanID().String())
	assert.Equal(t, "84d0f852cd4faab4", db.ParentSpanID().String())
	assert.Equal(t, "SELECT users", db.Name())
	assert.Equal(t, ptrace.SpanKindClient, db.Kind())
	assert.Equal(t, time.UnixMilli(1797346237434).UTC(), db.StartTimestamp().AsTime())
	assert.Equal(t, 5217622*time.Nanosecond, db.EndTimestamp().AsTime().Sub(db.StartTimestamp().AsTime()))
	assert.Equal(t, map[string]any{
		"db.system.name":          "postgresql",
		"db.namespace":            "app",
		"db.collection.name":      "users",
		"db.operation.name":       "SELECT",
		"db.query.text":           "SELECT * FROM users WHERE id = $1",
		"newrelic.transaction.id": "964492fa67a0688a",
		"newrelic.priority":       1.726009,
		"newrelic.category":       "datastore",
	}, db.Attributes().AsRaw())

	external := spans.At(1)
	assert.Equal(t, "GET", external.Name())
	assert.Equal(t, map[string]any{
		"url.full":                "http://downstream.local/api",
		"http.request.method":     "GET",
		"server.address":          "downstream.local",
		"server.port":             int64(80),
		"newrelic.component":      "http",
		"newrelic.transaction.id": "964492fa67a0688a",
		"newrelic.priority":       1.726009,
		"newrelic.category":       "http",
	}, external.Attributes().AsRaw())

	root := spans.At(2)
	assert.Equal(t, "GET", root.Name())
	assert.Equal(t, ptrace.SpanKindServer, root.Kind())
	assert.True(t, root.ParentSpanID().IsEmpty())
	assert.Equal(t, map[string]any{
		"http.request.method":       "GET",
		"url.scheme":                "http",
		"url.path":                  "/hello",
		"server.address":            "example.local",
		"code.function.name":        "main.main",
		"code.file.path":            "/app/main.go",
		"code.line.number":          int64(38),
		"user.id":                   int64(0),
		"newrelic.entry_point":      true,
		"newrelic.transaction.name": "WebTransaction/Go/GET /hello",
		"newrelic.transaction.id":   "964492fa67a0688a",
		"newrelic.priority":         1.726009,
		"newrelic.category":         "generic",
	}, root.Attributes().AsRaw())

	// The last transaction recorded an error.
	failed := spans.At(8)
	assert.Equal(t, ptrace.StatusCodeError, failed.Status().Code())
	assert.Equal(t, "boom", failed.Status().Message())
	failedAttrs := failed.Attributes().AsRaw()
	assert.Equal(t, "*errors.errorString", failedAttrs["error.type"])
	assert.NotContains(t, failedAttrs, "error.message")
	require.Equal(t, 1, failed.Events().Len())
	assert.Equal(t, "exception", failed.Events().At(0).Name())
	assert.Equal(t, map[string]any{"exception.type": "*errors.errorString", "exception.message": "boom"}, failed.Events().At(0).Attributes().AsRaw())
}

func TestSpanAttributesFromPythonAgent(t *testing.T) {
	var payload []json.RawMessage
	require.NoError(t, json.Unmarshal(readFixture(t, "py_span_event_data.json"), &payload))
	var events []json.RawMessage
	require.NoError(t, json.Unmarshal(payload[2], &events))
	td, _ := spanEventsToTraces(runInfo{}, events)
	spans := td.ResourceSpans().At(0).ScopeSpans().At(0).Spans()

	byID := map[string]ptrace.Span{}
	for i := 0; i < spans.Len(); i++ {
		byID[spans.At(i).SpanID().String()] = spans.At(i)
	}

	// The Python agent sends http.method as an intrinsic and "Unknown" for datastore hosts.
	external := byID["109cff15b2248a97"]
	assert.Equal(t, "GET", external.Name())
	assert.Equal(t, "GET", external.Attributes().AsRaw()["http.request.method"])
	assert.NotContains(t, external.Attributes().AsRaw(), "newrelic.http.method")

	db := byID["209db45451c2e5ec"]
	assert.Equal(t, "select users", db.Name())
	assert.Equal(t, "postgresql", db.Attributes().AsRaw()["db.system.name"])
	assert.NotContains(t, db.Attributes().AsRaw(), "server.address")

	root := byID["528da2d770da467b"]
	assert.Equal(t, "GET", root.Name())
	rootAttrs := root.Attributes().AsRaw()
	assert.Equal(t, int64(200), rootAttrs["http.response.status_code"])
	assert.Equal(t, "/hello", rootAttrs["url.path"])
	assert.Equal(t, "__main__.handler", rootAttrs["code.function.name"])
	assert.Equal(t, []any{"text/plain"}, rootAttrs["http.response.header.content-type"])
}

func TestSpanEventsSkipsInvalidEntries(t *testing.T) {
	events := []json.RawMessage{
		json.RawMessage(`[{"type":"SpanLink","id":"1"},{},{}]`),
		json.RawMessage(`[{"type":"Span","traceId":"","guid":"8ecc74959765051a"},{},{}]`),
		json.RawMessage(`[{"type":"Span","traceId":"711b0c012163c0bb","guid":"8ecc74959765051a","name":"ok"},{},{}]`),
		// A background transaction's entry span has no request method.
		json.RawMessage(`[{"type":"Span","traceId":"711b0c012163c0bb","guid":"9ecc74959765051a","name":"OtherTransaction/Go/job","nr.entryPoint":true},{},{}]`),
	}
	td, skipped := spanEventsToTraces(runInfo{}, events)
	assert.Equal(t, 2, skipped)
	spans := td.ResourceSpans().At(0).ScopeSpans().At(0).Spans()
	require.Equal(t, 2, spans.Len())
	// A 64-bit trace ID is left-padded to 128 bits.
	assert.Equal(t, "0000000000000000711b0c012163c0bb", spans.At(0).TraceID().String())
	assert.Equal(t, ptrace.SpanKindUnspecified, spans.At(0).Kind())
	assert.Equal(t, ptrace.SpanKindInternal, spans.At(1).Kind())
}

func TestSpanEventDataErrors(t *testing.T) {
	validRunID, err := encodeRunID(runInfo{AppName: "checkout"})
	require.NoError(t, err)
	body := fixtureWithRunID(t, "go_span_event_data.json", validRunID)

	tests := []struct {
		name       string
		runID      string
		next       consumer.Traces
		wantStatus int
	}{
		{name: "unknown run ID makes the agent reconnect", runID: "not-a-run-id", next: consumertest.NewNop(), wantStatus: http.StatusUnauthorized},
		{name: "retryable consumer error keeps the data", runID: validRunID, next: consumertest.NewErr(errors.New("busy")), wantStatus: http.StatusServiceUnavailable},
		{name: "permanent consumer error drops the data", runID: validRunID, next: consumertest.NewErr(consumererror.NewPermanent(errors.New("bad"))), wantStatus: http.StatusBadRequest},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			addr := startReceiver(t, &Config{}, tt.next, consumertest.NewNop())
			assert.Equal(t, tt.wantStatus, post(t, addr, "span_event_data", tt.runID, "", "", body, nil))
		})
	}
}

func TestConfiguredRedirectHost(t *testing.T) {
	addr := startReceiver(t, &Config{RedirectHost: "collector.example.com"}, consumertest.NewNop(), consumertest.NewNop())
	var pre preconnectReply
	require.Equal(t, http.StatusOK, post(t, addr, "preconnect", "", "NewRelic-Go-Agent/3.46.0", "", []byte(`[{}]`), &pre))
	assert.Equal(t, "collector.example.com", pre.RedirectHost)
}

// startReceiver starts a receiver for both signals on a free local port with the given
// overrides and returns its address.
func startReceiver(t *testing.T, overrides *Config, traces consumer.Traces, metrics consumer.Metrics) string {
	addr, r := newStartedReceiver(t, overrides, traces, metrics)
	t.Cleanup(func() { require.NoError(t, r.Shutdown(context.Background())) }) //nolint:usetesting // t.Context is canceled before cleanup
	return addr
}

// newStartedReceiver is startReceiver for tests that shut the receiver down themselves.
func newStartedReceiver(t *testing.T, overrides *Config, traces consumer.Traces, metrics consumer.Metrics) (string, receiver.Traces) {
	addr := freeAddr(t)
	factory := NewFactory()
	cfg := factory.CreateDefaultConfig().(*Config)
	cfg.ServerConfig.NetAddr.Endpoint = addr
	cfg.RedirectHost = overrides.RedirectHost
	cfg.Upstream = overrides.Upstream
	cfg.Observer = overrides.Observer
	set := receivertest.NewNopSettings(metadata.Type)
	r, err := factory.CreateTraces(t.Context(), set, cfg, traces)
	require.NoError(t, err)
	_, err = factory.CreateMetrics(t.Context(), set, cfg, metrics)
	require.NoError(t, err)
	require.NoError(t, r.Start(t.Context(), componenttest.NewNopHost()))
	return addr, r
}

func freeAddr(t *testing.T) string {
	ln, err := net.Listen("tcp", "localhost:0")
	require.NoError(t, err)
	require.NoError(t, ln.Close())
	return ln.Addr().String()
}

// post sends one agent call and decodes return_value into out when it is not nil.
func post(t *testing.T, addr, method, runID, userAgent, encoding string, body []byte, out any) int {
	url := "http://" + addr + agentListenerPath + "?marshal_format=json&protocol_version=17&license_key=k&method=" + method
	if runID != "" {
		url += "&run_id=" + runID
	}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, url, bytes.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("User-Agent", userAgent)
	if encoding != "" {
		req.Header.Set("Content-Encoding", encoding)
	}
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	if out != nil && resp.StatusCode == http.StatusOK {
		var wrapper struct {
			ReturnValue json.RawMessage `json:"return_value"`
		}
		require.NoError(t, json.NewDecoder(resp.Body).Decode(&wrapper))
		require.NoError(t, json.Unmarshal(wrapper.ReturnValue, out))
	}
	return resp.StatusCode
}

func readFixture(t *testing.T, name string) []byte {
	b, err := os.ReadFile(filepath.Join("testdata", name))
	require.NoError(t, err)
	return b
}

// fixtureWithRunID returns the fixture with its run ID replaced, as the agent would send it
// after connecting to this receiver.
func fixtureWithRunID(t *testing.T, name, runID string) []byte {
	var payload []json.RawMessage
	require.NoError(t, json.Unmarshal(readFixture(t, name), &payload))
	id, err := json.Marshal(runID)
	require.NoError(t, err)
	payload[0] = id
	b, err := json.Marshal(payload)
	require.NoError(t, err)
	return b
}

func deflateBytes(t *testing.T, b []byte) []byte {
	var buf bytes.Buffer
	w := zlib.NewWriter(&buf)
	_, err := w.Write(b)
	require.NoError(t, err)
	require.NoError(t, w.Close())
	return buf.Bytes()
}

func gzipBytes(t *testing.T, b []byte) []byte {
	var buf bytes.Buffer
	w := gzip.NewWriter(&buf)
	_, err := w.Write(b)
	require.NoError(t, err)
	require.NoError(t, w.Close())
	return buf.Bytes()
}

func TestHarvestWithNothingToConvertIsNotForwarded(t *testing.T) {
	runID, err := encodeRunID(runInfo{AppName: "checkout"})
	require.NoError(t, err)
	traces, metrics := new(consumertest.TracesSink), new(consumertest.MetricsSink)
	addr := startReceiver(t, &Config{}, traces, metrics)

	body := []byte(`["` + runID + `",0,60,[[{"name":"Supportability/Go/Version/3.46.0"},[1,0,0,0,0,0]]]]`)
	assert.Equal(t, http.StatusOK, post(t, addr, "metric_data", runID, "", "", body, nil))
	body = []byte(`["` + runID + `",{"events_seen":1},[[{"type":"SpanLink"},{},{}]]]`)
	assert.Equal(t, http.StatusOK, post(t, addr, "span_event_data", runID, "", "", body, nil))

	assert.Empty(t, metrics.AllMetrics())
	assert.Empty(t, traces.AllTraces())
}

func TestSpanAttributesFromPHPAgent(t *testing.T) {
	var payload []json.RawMessage
	require.NoError(t, json.Unmarshal(readFixture(t, "php_fpm_span_event_data.json"), &payload))
	var events []json.RawMessage
	require.NoError(t, json.Unmarshal(payload[2], &events))
	td, _ := spanEventsToTraces(runInfo{}, events)
	spans := td.ResourceSpans().At(0).ScopeSpans().At(0).Spans()

	// The PHP agent sends the response status under three names and "unknown" for datastore hosts.
	root := spans.At(4)
	assert.Equal(t, "GET", root.Name())
	assert.Equal(t, map[string]any{
		"http.request.method":               "GET",
		"http.response.status_code":         int64(500),
		"url.path":                          "/fail",
		"server.address":                    "127.0.0.1",
		"http.request.header.accept":        []any{"*/*"},
		"http.response.header.content-type": []any{"text/plain"},
		"error.type":                        "RuntimeException",
		"order.id":                          int64(7),
		"newrelic.entry_point":              true,
		"newrelic.transaction.name":         "WebTransaction/Uri/srv/app/index.php",
		"newrelic.transaction.id":           "7c8a6b950ba1bf2b",
		"newrelic.priority":                 1.90592,
		"newrelic.category":                 "generic",
	}, root.Attributes().AsRaw())

	db := spans.At(5)
	assert.Equal(t, "select orders", db.Name())
	assert.NotContains(t, db.Attributes().AsRaw(), "server.address")
}

func TestHTTPClientSpanHostPort(t *testing.T) {
	makeSpan := func(name string, agent map[string]any) map[string]any {
		s := ptrace.NewSpan()
		ok := convertSpan(s, []map[string]any{
			{
				"type":      "Span",
				"traceId":   "ab",
				"guid":      "cd",
				"category":  "http",
				"span.kind": "client",
				"name":      name,
			},
			{},
			agent,
		})
		require.True(t, ok)
		return s.Attributes().AsRaw()
	}

	t.Run("external name with port and no url", func(t *testing.T) {
		got := makeSpan("External/api.internal:8080/requests/GET", map[string]any{})
		assert.Equal(t, "api.internal", got["server.address"])
		assert.Equal(t, int64(8080), got["server.port"])
	})

	t.Run("external name without port and no url", func(t *testing.T) {
		got := makeSpan("External/api.internal/requests/GET", map[string]any{})
		assert.Equal(t, "api.internal", got["server.address"])
		assert.NotContains(t, got, "server.port")
	})

	t.Run("url port used when server.address already set", func(t *testing.T) {
		got := makeSpan("External/api.internal:8080/requests/GET", map[string]any{
			"http.url":       "http://api.internal:8080/x",
			"server.address": "api.internal",
		})
		assert.Equal(t, "api.internal", got["server.address"])
		assert.Equal(t, int64(8080), got["server.port"])
	})

	t.Run("default port used when url has no explicit port", func(t *testing.T) {
		got := makeSpan("External/api.internal/requests/GET", map[string]any{
			"http.url":       "http://api.internal/x",
			"server.address": "api.internal",
		})
		assert.Equal(t, "api.internal", got["server.address"])
		assert.Equal(t, int64(80), got["server.port"])
	})

	t.Run("external name port used when url omits port", func(t *testing.T) {
		got := makeSpan("External/api.internal:8080/requests/GET", map[string]any{
			"http.url": "http://api.internal/x",
		})
		assert.Equal(t, "api.internal", got["server.address"])
		assert.Equal(t, int64(8080), got["server.port"])
	})

	t.Run("mismatched external name host does not supply port for url host", func(t *testing.T) {
		got := makeSpan("External/other.internal:8080/requests/GET", map[string]any{
			"http.url": "http://api.internal/x",
		})
		assert.Equal(t, "api.internal", got["server.address"])
		assert.Equal(t, int64(80), got["server.port"])
	})
}
