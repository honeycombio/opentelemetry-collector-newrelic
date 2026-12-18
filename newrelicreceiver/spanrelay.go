// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package newrelicreceiver // import "github.com/honeycombio/opentelemetry-collector-newrelic/newrelicreceiver"

import (
	"container/heap"
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"

	"go.uber.org/zap"
)

const (
	// defaultSpanHarvestLimit and defaultSpanReportPeriod are New Relic's span harvest settings,
	// used when its connect reply does not give any.
	defaultSpanHarvestLimit = 2000
	defaultSpanReportPeriod = time.Minute

	// compressionThreshold is the body size above which the Python agent compresses its calls
	// with gzip, though it labels the smaller ones "Content-Encoding: Identity".
	compressionThreshold = 64 * 1024

	// sendTimeout bounds a send to New Relic, including the last one when a stream ends.
	sendTimeout = 30 * time.Second
)

// spanRelay sends the spans of one trace observer stream to New Relic in passthrough mode. An
// agent that streams its spans sends no span_event_data, so New Relic would get no spans. The
// relay builds span_event_data from the sampled ones, which are the ones New Relic would have
// kept from a harvest, and at most as many per harvest as the agent's reservoir holds, the
// highest priority first.
type spanRelay struct {
	forwarder *forwarder
	logger    *zap.Logger
	info      runInfo
	license   string
	limit     int
	period    time.Duration

	mu   sync.Mutex
	kept spanHeap // the highest-priority sampled spans since the last harvest
	seen int      // all sampled spans since the last harvest

	quit chan struct{}
	done chan struct{}
}

func newSpanRelay(f *forwarder, logger *zap.Logger, info runInfo, license string) *spanRelay {
	r := &spanRelay{
		forwarder: f,
		logger:    logger,
		info:      info,
		license:   license,
		limit:     info.SpanHarvestLimit,
		period:    time.Duration(info.SpanReportPeriodMs) * time.Millisecond,
		quit:      make(chan struct{}),
		done:      make(chan struct{}),
	}
	if r.limit <= 0 {
		r.limit = defaultSpanHarvestLimit
	}
	if r.period <= 0 {
		r.period = defaultSpanReportPeriod
	}
	go r.run()
	return r
}

// add keeps the sampled spans for the next harvest.
func (r *spanRelay) add(events []spanEvent) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, event := range events {
		if sampled, _ := event[0]["sampled"].(bool); !sampled {
			continue
		}
		r.seen++
		var priority float64
		if p, ok := event[0]["priority"].(json.Number); ok {
			priority, _ = p.Float64()
		}
		heap.Push(&r.kept, keptSpan{priority, event})
		if len(r.kept) > r.limit {
			heap.Pop(&r.kept)
		}
	}
}

func (r *spanRelay) run() {
	defer close(r.done)
	ticker := time.NewTicker(r.period)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			r.harvest(context.Background())
		case <-r.quit:
			r.harvest(context.Background())
			return
		}
	}
}

// stop sends what is left and waits for it.
func (r *spanRelay) stop() {
	close(r.quit)
	<-r.done
}

// harvest sends the kept spans to New Relic as the agent would have in span_event_data. New
// Relic's status is only logged: unlike the agent, the receiver cannot tell the stream to
// resend, and it drops the spans of a failed harvest.
func (r *spanRelay) harvest(ctx context.Context) {
	r.mu.Lock()
	kept, seen := r.kept, r.seen
	r.kept, r.seen = nil, 0
	r.mu.Unlock()
	if seen == 0 {
		return
	}
	sort.Slice(kept, func(i, j int) bool { return kept[i].priority > kept[j].priority })
	events := make([]spanEvent, len(kept))
	for i, k := range kept {
		events[i] = k.event
	}
	body, err := json.Marshal([]any{
		r.info.NewRelicRunID,
		map[string]int{"reservoir_size": r.limit, "events_seen": seen},
		events,
	})
	if err != nil {
		r.logger.Warn("Failed to build span_event_data for New Relic", zap.Error(err))
		return
	}

	ctx, cancel := context.WithTimeout(ctx, sendTimeout)
	defer cancel()
	reply, err := r.send(ctx, body)
	switch {
	case err != nil:
		r.logger.Warn("Failed to send streamed spans to New Relic", zap.Int("spans", len(events)), zap.Error(err))
	case reply.status < 200 || reply.status >= 300:
		r.logger.Warn("New Relic rejected streamed spans", zap.Int("spans", len(events)), zap.Int("status", reply.status))
	}
}

// send posts a span_event_data payload with the query and headers of the agent's own calls.
func (r *spanRelay) send(ctx context.Context, body []byte) (*upstreamReply, error) {
	query := url.Values{
		"method":           {"span_event_data"},
		"protocol_version": {"17"},
		"marshal_format":   {"json"},
		"license_key":      {r.license},
	}
	encoding := r.info.ContentEncoding
	if (encoding == "" || strings.EqualFold(encoding, "identity")) && len(body) > compressionThreshold {
		encoding = "gzip"
	}
	ctx = context.WithValue(ctx, encodingKey{}, encoding)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, agentListenerPath+"?"+query.Encode(), nil)
	if err != nil {
		return nil, err
	}
	for k, v := range map[string]string{"User-Agent": r.info.UserAgent, "Content-Type": r.info.ContentType, "Accept-Encoding": r.info.AcceptEncoding} {
		if v != "" {
			req.Header.Set(k, v)
		}
	}
	host, err := r.forwarder.redirectHost(ctx, req)
	if err != nil {
		return nil, err
	}
	return r.forwarder.send(ctx, host, req, r.info.NewRelicRunID, body, false)
}

type keptSpan struct {
	priority float64
	event    spanEvent
}

// spanHeap is a min-heap by priority, so the lowest-priority span is the first to go.
type spanHeap []keptSpan

func (h spanHeap) Len() int           { return len(h) }
func (h spanHeap) Less(i, j int) bool { return h[i].priority < h[j].priority }
func (h spanHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *spanHeap) Push(x any)        { *h = append(*h, x.(keptSpan)) }
func (h *spanHeap) Pop() any {
	old := *h
	n := len(old)
	x := old[n-1]
	*h = old[:n-1]
	return x
}
