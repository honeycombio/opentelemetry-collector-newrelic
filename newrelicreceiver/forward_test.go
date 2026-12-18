// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package newrelicreceiver

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/config/configoptional"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/consumer/consumertest"
)

const fakeNRRunID = "nr-run-1"

// fakeNewRelic stands in for New Relic's collector and records the calls it receives.
type fakeNewRelic struct {
	*httptest.Server
	mu          sync.Mutex
	calls       []fakeCall
	preconnects int
	status      int // reply status for harvest calls
}

type fakeCall struct {
	method, runID, encoding, header string
	body                            []byte
	headers                         http.Header
}

func newFakeNewRelic(t *testing.T) *fakeNewRelic {
	t.Helper()
	f := &fakeNewRelic{status: http.StatusOK}
	f.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		body, _ := io.ReadAll(req.Body)
		if req.Header.Get("Content-Encoding") == "gzip" {
			zr, err := gzip.NewReader(bytes.NewReader(body))
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			body, _ = io.ReadAll(zr)
		}
		q := req.URL.Query()
		f.mu.Lock()
		defer f.mu.Unlock()
		f.calls = append(f.calls, fakeCall{q.Get("method"), q.Get("run_id"), req.Header.Get("Content-Encoding"), req.Header.Get("X-Nr-Test"), body, req.Header.Clone()})
		switch q.Get("method") {
		case "preconnect":
			f.preconnects++
			_, _ = io.WriteString(w, `{"return_value":{"redirect_host":"`+req.Host+`","security_policies":{"record_sql":{"enabled":false,"required":false}}}}`)
		case "connect":
			_, _ = io.WriteString(w, `{"return_value":{"agent_run_id":"`+fakeNRRunID+`","sampling_target":7,"span_event_harvest_config":{"report_period_ms":100,"harvest_limit":2},"request_headers_map":{"X-NR-Test":"abc"}}}`)
		default:
			w.WriteHeader(f.status)
			_, _ = io.WriteString(w, `{"return_value":null}`)
		}
	}))
	t.Cleanup(f.Close)
	return f
}

func (f *fakeNewRelic) preconnectCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.preconnects
}

func (f *fakeNewRelic) setStatus(code int) {
	f.mu.Lock()
	f.status = code
	f.mu.Unlock()
}

// callsTo returns the calls received for a method.
func (f *fakeNewRelic) callsTo(method string) []fakeCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	var calls []fakeCall
	for _, c := range f.calls {
		if c.method == method {
			calls = append(calls, c)
		}
	}
	return calls
}

func (f *fakeNewRelic) last() fakeCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[len(f.calls)-1]
}

func startPassthrough(t *testing.T, upstreamURL string, traces consumer.Traces) string {
	upstream := defaultUpstreamConfig()
	upstream.Endpoint = upstreamURL
	return startReceiver(t, &Config{Upstream: configoptional.Some(upstream)}, traces, consumertest.NewNop())
}

// connectThrough runs preconnect and connect through the receiver and returns the agent's run ID.
func connectThrough(t *testing.T, addr string) string {
	var pre map[string]json.RawMessage
	require.Equal(t, http.StatusOK, post(t, addr, "preconnect", "", "NewRelic-Go-Agent/3.46.0", "", []byte(`[]`), &pre))
	assert.JSONEq(t, `"`+addr+`"`, string(pre["redirect_host"]), "agent must come back to the receiver")
	assert.JSONEq(t, `{"record_sql":{"enabled":false,"required":false}}`, string(pre["security_policies"]))

	var reply struct {
		AgentRunID     string `json:"agent_run_id"`
		SamplingTarget int    `json:"sampling_target"`
	}
	connect := []byte(`[{"pid":1,"language":"go","agent_version":"3.46.0","host":"h","app_name":["checkout;all"]}]`)
	require.Equal(t, http.StatusOK, post(t, addr, "connect", "", "NewRelic-Go-Agent/3.46.0", "", connect, &reply))
	assert.Equal(t, 7, reply.SamplingTarget, "New Relic's settings reach the agent")
	require.NotEqual(t, fakeNRRunID, reply.AgentRunID)
	return reply.AgentRunID
}

func postWithHeader(t *testing.T, addr, method, runID string, body []byte, status *int) {
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost,
		"http://"+addr+agentListenerPath+"?protocol_version=17&license_key=k&method="+method+"&run_id="+runID, bytes.NewReader(gzipBytes(t, body)))
	require.NoError(t, err)
	req.Header.Set("Content-Encoding", "gzip")
	req.Header.Set("X-NR-Test", "abc") // from request_headers_map
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	resp.Body.Close()
	*status = resp.StatusCode
}

func TestPassthroughForwardsUnchanged(t *testing.T) {
	nr := newFakeNewRelic(t)
	traces := new(consumertest.TracesSink)
	addr := startPassthrough(t, nr.URL, traces)
	runID := connectThrough(t, addr)

	body := fixtureWithRunID(t, "go_span_event_data.json", runID)
	var status int
	postWithHeader(t, addr, "span_event_data", runID, body, &status)
	require.Equal(t, http.StatusOK, status)

	got := nr.last()
	assert.Equal(t, fakeNRRunID, got.runID)
	assert.Equal(t, "gzip", got.encoding)
	assert.Equal(t, "abc", got.header)
	want := bytes.Replace(body, []byte(`"`+runID+`"`), []byte(`"`+fakeNRRunID+`"`), 1)
	assert.Equal(t, string(want), string(got.body), "New Relic gets the agent's payload with its own run ID")

	require.Len(t, traces.AllTraces(), 1)
	rs := traces.AllTraces()[0].ResourceSpans().At(0)
	assert.Equal(t, "checkout", rs.Resource().Attributes().AsRaw()["service.name"])
	assert.Equal(t, 1, nr.preconnectCount())

	// Calls the receiver does not convert still reach New Relic.
	postWithHeader(t, addr, "error_event_data", runID, []byte(`["`+runID+`",{},[]]`), &status)
	assert.Equal(t, http.StatusOK, status)
	assert.Equal(t, "error_event_data", nr.last().method)
}

func TestPassthroughNewRelicDecidesTheReply(t *testing.T) {
	nr := newFakeNewRelic(t)
	traces := new(consumertest.TracesSink)
	addr := startPassthrough(t, nr.URL, traces)
	runID := connectThrough(t, addr)
	body := fixtureWithRunID(t, "go_span_event_data.json", runID)

	for _, code := range []int{http.StatusServiceUnavailable, http.StatusConflict} {
		nr.setStatus(code)
		var status int
		postWithHeader(t, addr, "span_event_data", runID, body, &status)
		assert.Equal(t, code, status)
	}
	assert.Empty(t, traces.AllTraces(), "data New Relic did not accept is resent by the agent, so it is not converted yet")

	// A pipeline failure must not make the agent resend data New Relic already has.
	nr.setStatus(http.StatusOK)
	failing := startPassthrough(t, nr.URL, consumertest.NewErr(errors.New("pipeline down")))
	var status int
	postWithHeader(t, failing, "span_event_data", runID, body, &status)
	assert.Equal(t, http.StatusOK, status)
}

func TestPassthroughSurvivesRestart(t *testing.T) {
	nr := newFakeNewRelic(t)
	runID := connectThrough(t, startPassthrough(t, nr.URL, new(consumertest.TracesSink)))

	// A new receiver, such as another replica, has no cached redirect host and preconnects itself.
	traces := new(consumertest.TracesSink)
	addr := startPassthrough(t, nr.URL, traces)
	var status int
	postWithHeader(t, addr, "span_event_data", runID, fixtureWithRunID(t, "go_span_event_data.json", runID), &status)
	assert.Equal(t, http.StatusOK, status)
	assert.Equal(t, fakeNRRunID, nr.last().runID)
	assert.Equal(t, 2, nr.preconnectCount())
	assert.Len(t, traces.AllTraces(), 1)
}

func TestPassthroughUnreachableUpstream(t *testing.T) {
	nr := newFakeNewRelic(t)
	addr := startPassthrough(t, nr.URL, new(consumertest.TracesSink))
	runID := connectThrough(t, addr)
	nr.Close()

	var status int
	postWithHeader(t, addr, "metric_data", runID, []byte(`["`+runID+`",0,60,[]]`), &status)
	assert.Equal(t, http.StatusServiceUnavailable, status, "the agent keeps the data and retries")

	// A run ID from standalone mode has no New Relic run ID, so the agent must reconnect.
	standalone, err := encodeRunID(runInfo{AppName: "checkout"})
	require.NoError(t, err)
	postWithHeader(t, addr, "metric_data", standalone, []byte(`["`+standalone+`",0,60,[]]`), &status)
	assert.Equal(t, http.StatusUnauthorized, status)
}

func TestPreconnectHostFromLicense(t *testing.T) {
	f, err := newForwarder(http.DefaultClient, "", nil)
	require.NoError(t, err)
	assert.Equal(t, "collector.newrelic.com", f.preconnectHost(strings.Repeat("a", 40)))
	assert.Equal(t, "collector.eu01.nr-data.net", f.preconnectHost("eu01xx"+strings.Repeat("a", 34)))
}

// New Relic can return a redirect host without a port, which agents such as Python combine with
// their port setting.
func TestRedirectHostTakesEndpointPort(t *testing.T) {
	f, err := newForwarder(http.DefaultClient, "https://localhost:8445", nil)
	require.NoError(t, err)
	f.remember("k", "localhost")
	f.remember("k2", "collector-1.example.com:9000")
	assert.Equal(t, "localhost:8445", f.redirectHosts["k"])
	assert.Equal(t, "collector-1.example.com:9000", f.redirectHosts["k2"])
}
