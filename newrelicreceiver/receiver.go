// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package newrelicreceiver // import "github.com/honeycombio/opentelemetry-collector-newrelic/newrelicreceiver"

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/component/componentstatus"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/consumer/consumererror"
	"go.opentelemetry.io/collector/receiver"
	"go.opentelemetry.io/collector/receiver/receiverhelper"
	"go.uber.org/zap"
)

// agentListenerPath is the single endpoint New Relic APM agents post every method to.
const agentListenerPath = "/agent_listener/invoke_raw_method"

type newRelicReceiver struct {
	cfg         *Config
	settings    receiver.Settings
	nextTraces  consumer.Traces
	nextMetrics consumer.Metrics
	obsreport   *receiverhelper.ObsReport
	server      *http.Server
	shutdownWG  sync.WaitGroup
	// forwarder is set when the receiver relays agent calls to New Relic.
	forwarder *forwarder
	// observer is set when the receiver serves the trace observer protocol.
	observer *traceObserver
}

func newReceiver(cfg *Config, set receiver.Settings) (*newRelicReceiver, error) {
	obsreport, err := receiverhelper.NewObsReport(receiverhelper.ObsReportSettings{
		ReceiverID:             set.ID,
		Transport:              "http",
		ReceiverCreateSettings: set,
	})
	if err != nil {
		return nil, err
	}
	return &newRelicReceiver{cfg: cfg, settings: set, obsreport: obsreport}, nil
}

func (r *newRelicReceiver) Start(ctx context.Context, host component.Host) error {
	if r.cfg.Upstream.HasValue() {
		upstream := r.cfg.Upstream.Get()
		client, err := upstream.ToClient(ctx, host.GetExtensions(), r.settings.TelemetrySettings)
		if err != nil {
			return err
		}
		if r.forwarder, err = newForwarder(client, upstream.Endpoint, r.settings.Logger); err != nil {
			return err
		}
	}
	mux := http.NewServeMux()
	mux.HandleFunc(agentListenerPath, r.handleAgentListener)

	var err error
	r.server, err = r.cfg.ServerConfig.ToServer(ctx, host.GetExtensions(), r.settings.TelemetrySettings, mux)
	if err != nil {
		return err
	}
	// The Python agent labels uncompressed bodies "Content-Encoding: Identity", which
	// confighttp's decompressor rejects. Remove it before the decompressor runs, and keep the
	// original encoding so forwarded calls use it too.
	handler := r.server.Handler
	r.server.Handler = http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		encoding := req.Header.Get("Content-Encoding")
		if strings.EqualFold(encoding, "identity") {
			req.Header.Del("Content-Encoding")
		}
		handler.ServeHTTP(w, req.WithContext(context.WithValue(req.Context(), encodingKey{}, encoding)))
	})
	var ln net.Listener
	if ln, err = r.cfg.ServerConfig.ToListener(ctx); err != nil {
		return err
	}
	r.shutdownWG.Go(func() {
		if err := r.server.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			componentstatus.ReportStatus(host, componentstatus.NewFatalErrorEvent(err))
		}
	})
	if r.cfg.Observer.HasValue() {
		observer, err := newTraceObserver(r)
		if err == nil {
			err = observer.start(ctx, host)
		}
		if err != nil {
			return errors.Join(err, r.Shutdown(ctx))
		}
		r.observer = observer
	}
	return nil
}

func (r *newRelicReceiver) Shutdown(ctx context.Context) error {
	if r.observer != nil {
		r.observer.shutdown(ctx)
	}
	var err error
	if r.server != nil {
		err = r.server.Shutdown(ctx)
	}
	r.shutdownWG.Wait()
	return err
}

func (r *newRelicReceiver) handleAgentListener(w http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	// confighttp has already removed gzip or deflate content encoding.
	body, err := io.ReadAll(req.Body)
	if err != nil {
		http.Error(w, "failed to read body", http.StatusBadRequest)
		return
	}

	method := req.URL.Query().Get("method")
	if r.forwarder != nil {
		r.handleForwarded(w, req, method, body)
		return
	}
	switch method {
	case "preconnect":
		writeReturnValue(w, preconnectReply{RedirectHost: r.redirectHost(req)})
	case "connect":
		r.handleConnect(w, body)
	case "span_event_data", "metric_data":
		info, err := decodeRunID(req.URL.Query().Get("run_id"))
		if err != nil {
			// 401 makes the agent reconnect and get a run ID this receiver understands.
			http.Error(w, "unknown agent run", http.StatusUnauthorized)
			return
		}
		writeConsumeResult(w, r.convert(req.Context(), method, info, body))
	case "get_agent_commands":
		writeReturnValue(w, []any{})
	default:
		// Accept the rest of the protocol so agents keep harvesting; it is not converted yet.
		r.settings.Logger.Debug("Dropping unsupported New Relic agent method", zap.String("method", method))
		writeReturnValue(w, nil)
	}
}

// handleForwarded relays a call to New Relic and answers the agent with New Relic's reply, then
// converts what New Relic accepted.
func (r *newRelicReceiver) handleForwarded(w http.ResponseWriter, req *http.Request, method string, body []byte) {
	switch method {
	case "preconnect":
		r.forwardPreconnect(w, req, body)
	case "connect":
		r.forwardConnect(w, req, body)
	default:
		info, accepted := r.forwardHarvest(w, req, body)
		if !accepted {
			return
		}
		// New Relic already has the data, so a pipeline error is not returned to the agent:
		// the agent would send the data to New Relic again.
		if err := r.convert(req.Context(), method, info, body); err != nil {
			r.settings.Logger.Warn("Failed to convert forwarded New Relic data", zap.String("method", method), zap.Error(err))
		}
	}
}

// convert converts a harvest call and passes it to the pipeline. Methods the receiver does not
// convert return nil.
func (r *newRelicReceiver) convert(ctx context.Context, method string, info runInfo, body []byte) error {
	switch method {
	case "span_event_data":
		return r.convertSpanEvents(ctx, info, body)
	case "metric_data":
		return r.convertMetricData(ctx, info, body)
	}
	return nil
}

// redirectHost returns the collector host agents should use after preconnect.
func (r *newRelicReceiver) redirectHost(req *http.Request) string {
	if r.cfg.RedirectHost != "" {
		return r.cfg.RedirectHost
	}
	// The Go agent and the PHP agent's daemon, which is written in Go, use redirect_host as
	// the URL host, so they need the port. Other agents, such as Python, combine redirect_host
	// with their own port setting, so a port here would break their URL.
	if ua := req.UserAgent(); strings.HasPrefix(ua, "NewRelic-Go-Agent/") || strings.Contains(ua, "NewRelic-GoDaemon/") {
		return req.Host
	}
	if host, _, err := net.SplitHostPort(req.Host); err == nil {
		return host
	}
	return req.Host
}

func (r *newRelicReceiver) handleConnect(w http.ResponseWriter, body []byte) {
	var reqs []connectRequest
	if err := json.Unmarshal(body, &reqs); err != nil || len(reqs) == 0 {
		http.Error(w, "invalid connect payload", http.StatusBadRequest)
		return
	}
	runID, err := encodeRunID(newRunInfo(reqs[0]))
	if err != nil {
		http.Error(w, "failed to create agent run", http.StatusInternalServerError)
		return
	}
	writeReturnValue(w, newConnectReply(r.cfg, runID))
}

func (r *newRelicReceiver) convertSpanEvents(ctx context.Context, info runInfo, body []byte) error {
	payload, err := decodeHarvest(body, 3)
	if err != nil || r.nextTraces == nil {
		return err
	}
	var events []json.RawMessage
	if json.Unmarshal(payload[2], &events) != nil {
		return consumererror.NewPermanent(errors.New("invalid span_event_data payload"))
	}

	traces, skipped := spanEventsToTraces(info, events)
	if skipped > 0 {
		r.settings.Logger.Debug("Skipped New Relic span events", zap.Int("count", skipped))
	}
	if traces.SpanCount() == 0 {
		return nil
	}
	ctx = r.obsreport.StartTracesOp(ctx)
	err = r.nextTraces.ConsumeTraces(ctx, traces)
	r.obsreport.EndTracesOp(ctx, "newrelic", traces.SpanCount(), err)
	return err
}

func (r *newRelicReceiver) convertMetricData(ctx context.Context, info runInfo, body []byte) error {
	payload, err := decodeHarvest(body, 4)
	if err != nil || r.nextMetrics == nil {
		return err
	}
	var start, end float64
	var entries []json.RawMessage
	if json.Unmarshal(payload[1], &start) != nil || json.Unmarshal(payload[2], &end) != nil || json.Unmarshal(payload[3], &entries) != nil {
		return consumererror.NewPermanent(errors.New("invalid metric_data payload"))
	}

	metrics, dropped := metricDataToMetrics(info, start, end, entries)
	if dropped > 0 {
		r.settings.Logger.Debug("Dropped New Relic timeslice metrics", zap.Int("count", dropped))
	}
	if metrics.DataPointCount() == 0 {
		return nil
	}
	ctx = r.obsreport.StartMetricsOp(ctx)
	err = r.nextMetrics.ConsumeMetrics(ctx, metrics)
	r.obsreport.EndMetricsOp(ctx, "newrelic", metrics.DataPointCount(), err)
	return err
}

// decodeHarvest decodes the top-level array of a harvest payload, which starts with the run ID
// and has at least minLen elements.
func decodeHarvest(body []byte, minLen int) ([]json.RawMessage, error) {
	var payload []json.RawMessage
	if err := json.Unmarshal(body, &payload); err != nil || len(payload) < minLen {
		return nil, consumererror.NewPermanent(errors.New("invalid harvest payload"))
	}
	return payload, nil
}

func writeConsumeResult(w http.ResponseWriter, err error) {
	switch {
	case err == nil:
		writeReturnValue(w, nil)
	case consumererror.IsPermanent(err):
		http.Error(w, err.Error(), http.StatusBadRequest)
	default:
		// Agents keep the data and retry it in the next harvest on 503.
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
	}
}

func writeReturnValue(w http.ResponseWriter, v any) {
	var buf bytes.Buffer
	if err := json.NewEncoder(&buf).Encode(struct {
		ReturnValue any `json:"return_value"`
	}{v}); err != nil {
		http.Error(w, "failed to encode response", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(buf.Bytes())
}
