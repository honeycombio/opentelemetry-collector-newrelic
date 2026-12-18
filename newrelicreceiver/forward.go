// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package newrelicreceiver // import "github.com/honeycombio/opentelemetry-collector-newrelic/newrelicreceiver"

import (
	"bytes"
	"compress/gzip"
	"compress/zlib"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"

	"go.uber.org/zap"
)

// forwarder relays agent calls to New Relic. The receiver keeps New Relic's run ID inside the
// run ID it gives the agent, and the redirect host of each license key in memory: a cache miss
// costs one extra preconnect, so restarts and replicas need no shared state.
type forwarder struct {
	client   *http.Client
	scheme   string
	endpoint string // host[:port]; empty to derive it from the license key as agents do
	logger   *zap.Logger

	mu            sync.Mutex
	redirectHosts map[string]string // license key -> New Relic redirect host
}

// upstreamReply is a New Relic response, passed back to the agent unchanged unless the receiver
// has to rewrite it.
type upstreamReply struct {
	status int
	header http.Header
	body   []byte
}

func newForwarder(client *http.Client, endpoint string, logger *zap.Logger) (*forwarder, error) {
	f := &forwarder{client: client, scheme: "https", logger: logger, redirectHosts: map[string]string{}}
	if endpoint != "" {
		u, err := url.Parse(endpoint)
		if err != nil {
			return nil, err
		}
		f.scheme, f.endpoint = u.Scheme, u.Host
	}
	return f, nil
}

var licenseRegionRegex = regexp.MustCompile(`^(.+?)x`)

// preconnectHost returns the host agents send preconnect to for a license key. A key that starts
// with a region, such as "eu01xx", belongs to that region's collector.
func (f *forwarder) preconnectHost(license string) string {
	if f.endpoint != "" {
		return f.endpoint
	}
	if m := licenseRegionRegex.FindStringSubmatch(license); m != nil {
		return "collector." + m[1] + ".nr-data.net"
	}
	return "collector.newrelic.com"
}

// send posts body to New Relic with the agent's query, replacing run_id when nrRunID is set,
// and the agent's headers. It compresses the body again when the agent had compressed it.
func (f *forwarder) send(ctx context.Context, host string, req *http.Request, nrRunID string, body []byte, plainReply bool) (*upstreamReply, error) {
	query := req.URL.Query()
	if nrRunID != "" {
		query.Set("run_id", nrRunID)
	}
	encoding := originalEncoding(req.Context())
	body, err := encode(body, encoding)
	if err != nil {
		return nil, err
	}
	u := url.URL{Scheme: f.scheme, Host: host, Path: agentListenerPath, RawQuery: query.Encode()}
	out, err := http.NewRequestWithContext(ctx, http.MethodPost, u.String(), bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	for k, v := range req.Header {
		switch http.CanonicalHeaderKey(k) {
		case "Content-Length", "Content-Encoding", "Connection", "Host":
		default:
			out.Header[k] = v
		}
	}
	if encoding != "" {
		out.Header.Set("Content-Encoding", encoding)
	}
	if plainReply {
		// The receiver reads and rewrites this reply.
		out.Header.Set("Accept-Encoding", "identity")
	}
	resp, err := f.client.Do(out)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	return &upstreamReply{status: resp.StatusCode, header: resp.Header, body: respBody}, nil
}

// redirectHost returns New Relic's redirect host for a license key, sending a preconnect of the
// receiver's own when it is not cached.
func (f *forwarder) redirectHost(ctx context.Context, req *http.Request) (string, error) {
	license := req.URL.Query().Get("license_key")
	f.mu.Lock()
	host, ok := f.redirectHosts[license]
	f.mu.Unlock()
	if ok {
		return host, nil
	}
	pre := req.Clone(ctx)
	query := pre.URL.Query()
	query.Set("method", "preconnect")
	pre.URL.RawQuery = query.Encode()
	reply, err := f.send(ctx, f.preconnectHost(license), pre, "", []byte("[]"), true)
	if err != nil {
		return "", err
	}
	if reply.status != http.StatusOK {
		return "", fmt.Errorf("preconnect returned status %d", reply.status)
	}
	var parsed struct {
		ReturnValue struct {
			RedirectHost string `json:"redirect_host"`
		} `json:"return_value"`
	}
	if err := json.Unmarshal(reply.body, &parsed); err != nil || parsed.ReturnValue.RedirectHost == "" {
		return "", errors.New("preconnect reply has no redirect_host")
	}
	f.remember(license, parsed.ReturnValue.RedirectHost)
	return parsed.ReturnValue.RedirectHost, nil
}

func (f *forwarder) remember(license, host string) {
	// New Relic can name a redirect host without a port, which agents such as Python combine
	// with their port setting. Use the configured endpoint's port in the same way.
	if _, _, err := net.SplitHostPort(host); err != nil && f.endpoint != "" {
		if _, port, err := net.SplitHostPort(f.endpoint); err == nil {
			host = net.JoinHostPort(host, port)
		}
	}
	f.mu.Lock()
	f.redirectHosts[license] = host
	f.mu.Unlock()
}

// forwardPreconnect relays preconnect, keeping New Relic's reply, including security_policies,
// but pointing the agent back at this receiver.
func (r *newRelicReceiver) forwardPreconnect(w http.ResponseWriter, req *http.Request, body []byte) {
	license := req.URL.Query().Get("license_key")
	reply, err := r.forwarder.send(req.Context(), r.forwarder.preconnectHost(license), req, "", body, true)
	if err != nil {
		r.upstreamFailed(w, "preconnect", err)
		return
	}
	reply.body = rewriteReturnValue(reply, func(v map[string]json.RawMessage) {
		var host string
		if json.Unmarshal(v["redirect_host"], &host) == nil && host != "" {
			r.forwarder.remember(license, host)
		}
		v["redirect_host"], _ = json.Marshal(r.redirectHost(req))
	})
	writeUpstreamReply(w, reply)
}

// forwardConnect relays connect and replaces New Relic's run ID with one that carries both it
// and the agent metadata the receiver needs for conversion.
func (r *newRelicReceiver) forwardConnect(w http.ResponseWriter, req *http.Request, body []byte) {
	var reqs []connectRequest
	if err := json.Unmarshal(body, &reqs); err != nil || len(reqs) == 0 {
		http.Error(w, "invalid connect payload", http.StatusBadRequest)
		return
	}
	host, err := r.forwarder.redirectHost(req.Context(), req)
	if err != nil {
		r.upstreamFailed(w, "connect", err)
		return
	}
	if r.cfg.Observer.HasValue() {
		body = blankTraceObserver(body)
	}
	reply, err := r.forwarder.send(req.Context(), host, req, "", body, true)
	if err != nil {
		r.upstreamFailed(w, "connect", err)
		return
	}
	// A successful reply the receiver cannot rewrite would leave the agent with a run ID it
	// rejects, so the agent would reconnect forever.
	rewriteErr := error(nil)
	if reply.status == http.StatusOK {
		rewriteErr = errors.New("connect reply has no agent_run_id")
	}
	reply.body = rewriteReturnValue(reply, func(v map[string]json.RawMessage) {
		info := newRunInfo(reqs[0])
		if rewriteErr = json.Unmarshal(v["agent_run_id"], &info.NewRelicRunID); rewriteErr != nil {
			return
		}
		var harvest harvestConfig
		_ = json.Unmarshal(v["span_event_harvest_config"], &harvest)
		info.SpanHarvestLimit, info.SpanReportPeriodMs = harvest.HarvestLimit, harvest.ReportPeriodMs
		info.UserAgent = req.UserAgent()
		info.ContentType = req.Header.Get("Content-Type")
		info.AcceptEncoding = req.Header.Get("Accept-Encoding")
		info.ContentEncoding = originalEncoding(req.Context())
		var runID string
		if runID, rewriteErr = encodeRunID(info); rewriteErr == nil {
			v["agent_run_id"], rewriteErr = json.Marshal(runID)
		}
	})
	if rewriteErr != nil {
		r.upstreamFailed(w, "connect", rewriteErr)
		return
	}
	writeUpstreamReply(w, reply)
}

// blankTraceObserver resets the agent's trace observer settings in a connect payload to what an
// agent without a trace observer sends, so New Relic sees an ordinary agent: the agent streams
// its spans here, and the receiver sends New Relic the sampled ones itself. The Go agent reports
// them as InfiniteTracing.TraceObserver.Host and Port, and the PHP agent as flat
// newrelic.infinite_tracing.trace_observer.host and port settings. The Python agent does not
// report them in connect. A payload without those settings, or that the receiver cannot parse,
// is returned as it is.
func blankTraceObserver(body []byte) []byte {
	var reqs []map[string]json.RawMessage
	if json.Unmarshal(body, &reqs) != nil || len(reqs) == 0 {
		return body
	}
	var settings map[string]json.RawMessage
	if json.Unmarshal(reqs[0]["settings"], &settings) != nil {
		return body
	}
	changed := false
	var infinite map[string]json.RawMessage
	var observer map[string]json.RawMessage
	if json.Unmarshal(settings["InfiniteTracing"], &infinite) == nil && json.Unmarshal(infinite["TraceObserver"], &observer) == nil {
		observer["Host"], observer["Port"] = json.RawMessage(`""`), json.RawMessage("443")
		infinite["TraceObserver"], _ = json.Marshal(observer)
		settings["InfiniteTracing"], _ = json.Marshal(infinite)
		changed = true
	}
	for k, blank := range map[string]string{
		"newrelic.infinite_tracing.trace_observer.host": `"no value"`,
		"newrelic.infinite_tracing.trace_observer.port": `"443"`,
	} {
		if _, ok := settings[k]; ok {
			settings[k] = json.RawMessage(blank)
			changed = true
		}
	}
	if !changed {
		return body
	}
	reqs[0]["settings"], _ = json.Marshal(settings)
	out, err := json.Marshal(reqs)
	if err != nil {
		return body
	}
	return out
}

// forwardHarvest relays any other call with New Relic's run ID. It reports whether New Relic
// accepted it, so the caller converts only data New Relic will not ask the agent to resend.
func (r *newRelicReceiver) forwardHarvest(w http.ResponseWriter, req *http.Request, body []byte) (runInfo, bool) {
	runID := req.URL.Query().Get("run_id")
	info, err := decodeRunID(runID)
	if err != nil || info.NewRelicRunID == "" {
		// 401 makes the agent reconnect and get a run ID this receiver understands.
		http.Error(w, "unknown agent run", http.StatusUnauthorized)
		return info, false
	}
	host, err := r.forwarder.redirectHost(req.Context(), req)
	if err != nil {
		r.upstreamFailed(w, req.URL.Query().Get("method"), err)
		return info, false
	}
	// Harvest payloads start with the run ID; New Relic must see its own.
	quotedOurs, _ := json.Marshal(runID)
	quotedTheirs, _ := json.Marshal(info.NewRelicRunID)
	body = bytes.Replace(body, quotedOurs, quotedTheirs, 1)
	reply, err := r.forwarder.send(req.Context(), host, req, info.NewRelicRunID, body, false)
	if err != nil {
		r.upstreamFailed(w, req.URL.Query().Get("method"), err)
		return info, false
	}
	writeUpstreamReply(w, reply)
	return info, reply.status >= 200 && reply.status < 300
}

// rewriteReturnValue lets edit change the return_value object of a successful reply. Other
// replies, such as errors that tell the agent to reconnect or shut down, pass through unchanged.
func rewriteReturnValue(reply *upstreamReply, edit func(map[string]json.RawMessage)) []byte {
	if reply.status != http.StatusOK {
		return reply.body
	}
	var outer map[string]json.RawMessage
	var value map[string]json.RawMessage
	if json.Unmarshal(reply.body, &outer) != nil || json.Unmarshal(outer["return_value"], &value) != nil {
		return reply.body
	}
	edit(value)
	outer["return_value"], _ = json.Marshal(value)
	b, err := json.Marshal(outer)
	if err != nil {
		return reply.body
	}
	return b
}

func writeUpstreamReply(w http.ResponseWriter, reply *upstreamReply) {
	for _, k := range []string{"Content-Type", "Content-Encoding"} {
		if v := reply.header.Get(k); v != "" {
			w.Header().Set(k, v)
		}
	}
	w.Header().Set("Content-Length", strconv.Itoa(len(reply.body)))
	w.WriteHeader(reply.status)
	_, _ = w.Write(reply.body)
}

// upstreamFailed answers 503 when New Relic cannot be reached, so the agent keeps its data and
// retries in the next harvest.
func (r *newRelicReceiver) upstreamFailed(w http.ResponseWriter, method string, err error) {
	r.settings.Logger.Warn("Failed to forward New Relic agent call", zap.String("method", method), zap.Error(err))
	http.Error(w, "New Relic upstream unavailable", http.StatusServiceUnavailable)
}

// encode compresses body as the agent had, so New Relic gets the encoding the agent chose.
func encode(body []byte, encoding string) ([]byte, error) {
	var buf bytes.Buffer
	var zw io.WriteCloser
	switch strings.ToLower(encoding) {
	case "gzip":
		zw = gzip.NewWriter(&buf)
	case "deflate":
		zw = zlib.NewWriter(&buf)
	default:
		return body, nil
	}
	if _, err := zw.Write(body); err != nil {
		return nil, err
	}
	if err := zw.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

type encodingKey struct{}

// originalEncoding returns the Content-Encoding the agent sent, which confighttp removes when
// it decompresses the body.
func originalEncoding(ctx context.Context) string {
	s, _ := ctx.Value(encodingKey{}).(string)
	return s
}
