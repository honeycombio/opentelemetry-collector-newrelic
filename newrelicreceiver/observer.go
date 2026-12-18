// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package newrelicreceiver // import "github.com/honeycombio/opentelemetry-collector-newrelic/newrelicreceiver"

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"regexp"
	"strconv"
	"strings"
	"sync"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/consumer/consumererror"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/receiver/receiverhelper"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	grpcmetadata "google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/honeycombio/opentelemetry-collector-newrelic/newrelicreceiver/internal/metadata"
	"github.com/honeycombio/opentelemetry-collector-newrelic/newrelicreceiver/internal/nrtrace"
)

// Metadata keys the agents send on the stream. The run token is the agent_run_id from the
// connect reply, which for this receiver is the run ID that carries the agent's metadata.
const (
	runTokenKey   = "agent_run_token"
	licenseKeyKey = "license_key"
)

// traceObserver serves New Relic's Infinite Tracing ingest service. An agent whose trace
// observer host points at the receiver streams every span of every transaction to it, instead of
// sending the sampled ones in span_event_data.
//
// The service never answers UNIMPLEMENTED: the Go agent takes that as a request to stop using
// the trace observer for good.
type traceObserver struct {
	nrtrace.UnimplementedIngestServiceServer

	r         *newRelicReceiver
	obsreport *receiverhelper.ObsReport
	server    *grpc.Server
	// stopping is closed at shutdown, so open streams end and Shutdown does not wait for agents
	// to hang up.
	stopping chan struct{}
	serveWG  sync.WaitGroup
}

func newTraceObserver(r *newRelicReceiver) (*traceObserver, error) {
	obsreport, err := receiverhelper.NewObsReport(receiverhelper.ObsReportSettings{
		ReceiverID:             r.settings.ID,
		Transport:              "grpc",
		ReceiverCreateSettings: r.settings,
	})
	if err != nil {
		return nil, err
	}
	return &traceObserver{r: r, obsreport: obsreport, stopping: make(chan struct{})}, nil
}

func (o *traceObserver) start(ctx context.Context, host component.Host) error {
	cfg := o.r.cfg.Observer.Get()
	var err error
	if o.server, err = cfg.ToServer(ctx, host.GetExtensions(), o.r.settings.TelemetrySettings); err != nil {
		return err
	}
	nrtrace.RegisterIngestServiceServer(o.server, o)
	ln, err := cfg.ToListener(ctx, host.GetExtensions())
	if err != nil {
		return err
	}
	o.serveWG.Go(func() {
		if err := o.server.Serve(ln); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			o.r.settings.Logger.Error("Trace observer server stopped", zap.Error(err))
		}
	})
	return nil
}

// shutdown ends the open streams and waits for them until ctx expires, then closes what is left.
func (o *traceObserver) shutdown(ctx context.Context) {
	close(o.stopping)
	stopped := make(chan struct{})
	go func() {
		o.server.GracefulStop()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-ctx.Done():
		o.server.Stop()
		<-stopped
	}
	o.serveWG.Wait()
}

// RecordSpan receives one span per message.
func (o *traceObserver) RecordSpan(stream grpc.BidiStreamingServer[nrtrace.Span, nrtrace.RecordStatus]) error {
	return o.serve(stream.Context(), stream, func() ([]*nrtrace.Span, error) {
		span, err := stream.Recv()
		return []*nrtrace.Span{span}, err
	})
}

// RecordSpanBatch receives many spans per message.
func (o *traceObserver) RecordSpanBatch(stream grpc.BidiStreamingServer[nrtrace.SpanBatch, nrtrace.RecordStatus]) error {
	return o.serve(stream.Context(), stream, func() ([]*nrtrace.Span, error) {
		batch, err := stream.Recv()
		return batch.GetSpans(), err
	})
}

type statusSender interface {
	Send(*nrtrace.RecordStatus) error
}

// serve reads spans until the agent hangs up, hands each message to the pipeline as it arrives,
// and answers every message with a RecordStatus, which the agents only log.
func (o *traceObserver) serve(ctx context.Context, out statusSender, recv func() ([]*nrtrace.Span, error)) error {
	md, _ := grpcmetadata.FromIncomingContext(ctx)
	info, err := decodeRunID(first(md, runTokenKey))
	if err != nil || (o.r.forwarder != nil && info.NewRelicRunID == "") {
		// The stream is not from an agent that connected through this receiver. Any status but
		// UNIMPLEMENTED makes the agent back off and try again, and connect again over HTTP.
		return status.Error(codes.Unauthenticated, "unknown agent run")
	}
	o.r.settings.Logger.Debug("Trace observer stream opened", zap.String("service.name", info.AppName))

	var relay *spanRelay
	if o.r.forwarder != nil {
		license := first(md, licenseKeyKey)
		if license == "" {
			o.r.settings.Logger.Warn("Trace observer stream has no license key, so its spans are not sent to New Relic", zap.String("service.name", info.AppName))
		} else {
			relay = newSpanRelay(o.r.forwarder, o.r.settings.Logger, info, license)
			defer relay.stop()
		}
	}

	type message struct {
		spans []*nrtrace.Span
		err   error
	}
	messages := make(chan message)
	// Recv blocks, so it runs on its own goroutine to let the loop below watch for shutdown. It
	// ends when the handler returns and gRPC cancels ctx.
	go func() {
		for {
			spans, err := recv()
			select {
			case messages <- message{spans, err}:
			case <-ctx.Done():
				return
			}
			if err != nil {
				return
			}
		}
	}()

	var seen uint64
	for {
		select {
		case <-o.stopping:
			return nil
		case m := <-messages:
			if errors.Is(m.err, io.EOF) {
				return nil
			}
			if m.err != nil {
				return m.err
			}
			seen++
			events := make([]spanEvent, 0, len(m.spans))
			for _, s := range m.spans {
				events = append(events, streamedSpanEvent(s))
			}
			if relay != nil {
				relay.add(events)
			}
			if err := o.consume(ctx, info, events); err != nil {
				return err
			}
			if err := out.Send(&nrtrace.RecordStatus{MessagesSeen: seen}); err != nil {
				return err
			}
		}
	}
}

// consume converts one message to traces and passes it to the pipeline as it is, leaving
// batching to the pipeline. It returns an error only when the agent should hear about it.
func (o *traceObserver) consume(ctx context.Context, info runInfo, events []spanEvent) error {
	if o.r.nextTraces == nil {
		return nil
	}
	traces, skipped := streamedSpansToTraces(info, events)
	if skipped > 0 {
		o.r.settings.Logger.Debug("Skipped streamed New Relic spans", zap.Int("count", skipped))
	}
	count := traces.SpanCount()
	if count == 0 {
		return nil
	}
	ctx = o.obsreport.StartTracesOp(ctx)
	err := o.r.nextTraces.ConsumeTraces(ctx, traces)
	o.obsreport.EndTracesOp(ctx, "newrelic", count, err)
	if err == nil {
		return nil
	}
	o.r.settings.Logger.Warn("Failed to pass streamed New Relic spans to the pipeline", zap.Int("spans", count), zap.Error(err))
	// A message that can never succeed is dropped. Otherwise ending the stream makes the agent
	// back off and reconnect, which keeps its spans queued instead of losing them, unless
	// New Relic gets the spans through this receiver: then, as with harvests, the agent would
	// send them again, so only the log and the metrics report the error.
	if consumererror.IsPermanent(err) || o.r.forwarder != nil {
		return nil
	}
	return status.Error(codes.Unavailable, err.Error())
}

func first(md grpcmetadata.MD, key string) string {
	if v := md.Get(key); len(v) > 0 {
		return v[0]
	}
	return ""
}

// spanEvent is a span as span_event_data carries it: the intrinsic, user and agent attributes.
type spanEvent []map[string]any

// streamedSpansToTraces converts streamed spans like the events of a span_event_data call, and
// keeps the sampling decision of each one, which the stream carries and span_event_data does not.
func streamedSpansToTraces(info runInfo, events []spanEvent) (ptrace.Traces, int) {
	traces := ptrace.NewTraces()
	rs := traces.ResourceSpans().AppendEmpty()
	putResource(rs.Resource().Attributes(), info)
	ss := rs.ScopeSpans().AppendEmpty()
	ss.Scope().SetName(metadata.ScopeName)

	skipped := 0
	for _, event := range events {
		span := ptrace.NewSpan()
		if !convertSpan(span, event) {
			skipped++
			continue
		}
		if sampled, ok := event[0]["sampled"].(bool); ok {
			span.Attributes().PutBool("newrelic.sampled", sampled)
		}
		span.MoveTo(ss.Spans().AppendEmpty())
	}
	return traces, skipped
}

// streamedSpanEvent turns a streamed span into the attribute maps of a span_event_data event.
// Numbers become json.Number, which the span conversion reads and which marshals back to the
// same JSON number, so an integer stays an integer and a double a double.
func streamedSpanEvent(s *nrtrace.Span) spanEvent {
	intrinsics := streamedAttributes(s.GetIntrinsics(), true)
	if id, _ := intrinsics["traceId"].(string); id == "" && s.GetTraceId() != "" {
		intrinsics["traceId"] = s.GetTraceId()
	}
	if _, ok := intrinsics["type"]; !ok {
		intrinsics["type"] = "Span"
	}
	if p, ok := intrinsics["priority"].(json.Number); ok {
		// The agent rounds priority to six places. A float32 priority widened to a double needs the same.
		if f, err := p.Float64(); err == nil {
			intrinsics["priority"] = formatDouble(math.Round(f*1e6) / 1e6)
		}
	}
	return spanEvent{intrinsics, streamedAttributes(s.GetUserAttributes(), false), streamedAttributes(s.GetAgentAttributes(), false)}
}

func streamedAttributes(in map[string]*nrtrace.AttributeValue, intrinsic bool) map[string]any {
	out := make(map[string]any, len(in))
	for k, v := range in {
		switch x := v.GetValue().(type) {
		case *nrtrace.AttributeValue_StringValue:
			s := x.StringValue
			if intrinsic {
				s = unwrapPythonString(s)
			}
			out[k] = s
		case *nrtrace.AttributeValue_BoolValue:
			out[k] = x.BoolValue
		case *nrtrace.AttributeValue_IntValue:
			out[k] = json.Number(strconv.FormatInt(x.IntValue, 10))
		case *nrtrace.AttributeValue_DoubleValue:
			if !math.IsNaN(x.DoubleValue) && !math.IsInf(x.DoubleValue, 0) {
				out[k] = formatDouble(x.DoubleValue)
			}
		}
	}
	return out
}

// formatDouble writes f as a JSON number that reads back as a double.
func formatDouble(f float64) json.Number {
	s := strconv.FormatFloat(f, 'g', -1, 64)
	if !strings.ContainsAny(s, ".eE") {
		s += ".0"
	}
	return json.Number(s)
}

// The Python agent wraps values that are already attribute messages a second time, so the
// category of its HTTP and datastore spans arrives as the text `string_value: "http"`.
var pythonWrapped = regexp.MustCompile(`^string_value: "(.*)"\s*$`)

func unwrapPythonString(s string) string {
	if m := pythonWrapped.FindStringSubmatch(s); m != nil {
		return m[1]
	}
	return s
}
