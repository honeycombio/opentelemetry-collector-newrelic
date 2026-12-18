// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package newrelicreceiver // import "github.com/honeycombio/opentelemetry-collector-newrelic/newrelicreceiver"

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"net/url"
	"strings"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"

	"github.com/honeycombio/opentelemetry-collector-newrelic/newrelicreceiver/internal/metadata"
)

// spanEventsToTraces converts the events array of a span_event_data payload. Each event is
// [intrinsics, user attributes, agent attributes]. Entries that are not spans, such as span
// links, are skipped and counted.
func spanEventsToTraces(info runInfo, events []json.RawMessage) (ptrace.Traces, int) {
	traces := ptrace.NewTraces()
	rs := traces.ResourceSpans().AppendEmpty()
	putResource(rs.Resource().Attributes(), info)
	ss := rs.ScopeSpans().AppendEmpty()
	ss.Scope().SetName(metadata.ScopeName)

	skipped := 0
	for _, raw := range events {
		var parts []map[string]any
		if err := decodeJSON(raw, &parts); err != nil || len(parts) == 0 || parts[0]["type"] != "Span" {
			skipped++
			continue
		}
		span := ptrace.NewSpan()
		if !convertSpan(span, parts) {
			skipped++
			continue
		}
		span.MoveTo(ss.Spans().AppendEmpty())
	}
	return traces, skipped
}

func putResource(attrs pcommon.Map, info runInfo) {
	attrs.PutStr("service.name", info.AppName)
	attrs.PutStr("telemetry.sdk.name", "newrelic")
	if info.Language != "" {
		attrs.PutStr("telemetry.sdk.language", info.Language)
	}
	if info.AgentVersion != "" {
		attrs.PutStr("telemetry.sdk.version", info.AgentVersion)
	}
	if info.Host != "" {
		attrs.PutStr("host.name", info.Host)
	}
	if info.PID != 0 {
		attrs.PutInt("process.pid", int64(info.PID))
	}
}

// convertSpan fills span from the event parts and reports whether its IDs were valid.
func convertSpan(span ptrace.Span, parts []map[string]any) bool {
	intrinsics := parts[0]

	traceID, ok := parseTraceID(stringOf(intrinsics["traceId"]))
	if !ok {
		return false
	}
	spanID, ok := parseSpanID(stringOf(intrinsics["guid"]))
	if !ok {
		return false
	}
	span.SetTraceID(traceID)
	span.SetSpanID(spanID)
	if parentID, ok := parseSpanID(stringOf(intrinsics["parentId"])); ok {
		span.SetParentSpanID(parentID)
	}
	span.SetKind(spanKind(parts))

	start := time.UnixMilli(int64Of(intrinsics["timestamp"]))
	duration := time.Duration(float64Of(intrinsics["duration"]) * float64(time.Second))
	span.SetStartTimestamp(pcommon.NewTimestampFromTime(start))
	span.SetEndTimestamp(pcommon.NewTimestampFromTime(start.Add(duration)))

	user, agent := eventPart(parts, 1), eventPart(parts, 2)
	category := stringOf(intrinsics["category"])

	// Lowest precedence first: user attributes keep their names, intrinsics move to the
	// newrelic namespace, and agent attributes become semantic convention attributes.
	attrs := span.Attributes()
	for k, v := range user {
		putValue(attrs, k, v)
	}
	// Some agents send attributes that have a convention, such as http.method, as intrinsics.
	conventional := map[string]any{}
	for k, v := range intrinsics {
		switch {
		// Agents send only sampled spans, so sampled is always true.
		case k == "type", k == "traceId", k == "guid", k == "parentId", k == "name", k == "span.kind", k == "timestamp", k == "duration", k == "sampled":
		case k == "component" && category == "datastore":
			attrs.PutStr("db.system.name", dbSystemName(stringOf(v)))
		case hasConvention(k):
			conventional[k] = v
		default:
			putValue(attrs, intrinsicName(k), v)
		}
	}
	maps.Copy(conventional, agent)
	putAgentAttributes(attrs, conventional)

	name := stringOf(intrinsics["name"])
	switch {
	case category == "datastore":
		name = datastoreSpanName(attrs, name)
	case category == "http" && span.Kind() == ptrace.SpanKindClient:
		name = httpClientSpanName(attrs, name)
	case span.Kind() == ptrace.SpanKindServer:
		// Agents report no route, so the convention for HTTP server spans is the method alone.
		if method, ok := attrs.Get("http.request.method"); ok {
			name = method.Str()
		}
	}
	span.SetName(name)

	if errClass := stringOf(conventional["error.class"]); errClass != "" {
		msg := stringOf(conventional["error.message"])
		span.Status().SetCode(ptrace.StatusCodeError)
		span.Status().SetMessage(msg)
		event := span.Events().AppendEmpty()
		event.SetName("exception")
		event.SetTimestamp(span.EndTimestamp())
		event.Attributes().PutStr("exception.type", errClass)
		if msg != "" {
			event.Attributes().PutStr("exception.message", msg)
		}
	}
	return true
}

// datastoreSpanName fills database attributes from a New Relic datastore metric name, such as
// Datastore/statement/Postgres/users/SELECT, and returns "{operation} {collection}".
func datastoreSpanName(attrs pcommon.Map, nrName string) string {
	if product, collection, operation, ok := parseDatastoreName(nrName); ok {
		putStrIfAbsent(attrs, "db.system.name", dbSystemName(product))
		putStrIfAbsent(attrs, "db.collection.name", collection)
		putStrIfAbsent(attrs, "db.operation.name", operation)
	}
	operation, _ := attrs.Get("db.operation.name")
	collection, _ := attrs.Get("db.collection.name")
	switch {
	case operation.Str() != "" && collection.Str() != "":
		return operation.Str() + " " + collection.Str()
	case operation.Str() != "":
		return operation.Str()
	}
	if system, ok := attrs.Get("db.system.name"); ok {
		return system.Str()
	}
	return nrName
}

// httpClientSpanName fills HTTP client attributes from the URL and from a New Relic external
// metric name, such as External/example.com/http/GET, and returns the request method.
func httpClientSpanName(attrs pcommon.Map, nrName string) string {
	if full, ok := attrs.Get("url.full"); ok {
		if u, err := url.Parse(full.Str()); err == nil && u.Host != "" {
			if _, hasAddr := attrs.Get("server.address"); !hasAddr {
				putHostPort(attrs, u.Host)
			}
			if _, hasPort := attrs.Get("server.port"); !hasPort {
				if port := defaultPort(u.Scheme); port != 0 {
					attrs.PutInt("server.port", port)
				}
			}
		}
	}
	if host, method, ok := parseExternalName(nrName); ok {
		putStrIfAbsent(attrs, "server.address", host)
		putStrIfAbsent(attrs, "http.request.method", method)
	}
	if method, ok := attrs.Get("http.request.method"); ok {
		return method.Str()
	}
	return nrName
}

func defaultPort(scheme string) int64 {
	switch scheme {
	case "http":
		return 80
	case "https":
		return 443
	}
	return 0
}

func putStrIfAbsent(attrs pcommon.Map, key, value string) {
	if value == "" {
		return
	}
	if _, ok := attrs.Get(key); !ok {
		attrs.PutStr(key, value)
	}
}

func eventPart(parts []map[string]any, i int) map[string]any {
	if i < len(parts) {
		return parts[i]
	}
	return nil
}

func spanKind(parts []map[string]any) ptrace.SpanKind {
	switch stringOf(parts[0]["span.kind"]) {
	case "server":
		return ptrace.SpanKindServer
	case "client":
		return ptrace.SpanKindClient
	case "producer":
		return ptrace.SpanKindProducer
	case "consumer":
		return ptrace.SpanKindConsumer
	case "internal":
		return ptrace.SpanKindInternal
	}
	// Agents mark the root span of a transaction as the entry point instead of setting
	// span.kind. A web transaction's entry point carries the request method; other
	// transactions, such as background jobs, are internal.
	if parts[0]["nr.entryPoint"] == true {
		for _, attrs := range parts[1:] {
			if _, ok := attrs["request.method"]; ok {
				return ptrace.SpanKindServer
			}
		}
		return ptrace.SpanKindInternal
	}
	return ptrace.SpanKindUnspecified
}

func parseTraceID(s string) (pcommon.TraceID, bool) {
	var id pcommon.TraceID
	ok := parseHexID(s, id[:])
	return id, ok
}

func parseSpanID(s string) (pcommon.SpanID, bool) {
	var id pcommon.SpanID
	ok := parseHexID(s, id[:])
	return id, ok
}

// parseHexID decodes a hex ID into dst, left-padding short IDs with zeros and keeping the
// low-order bytes of long ones. New Relic trace IDs can be shorter than 32 hex characters.
// It reports false for an empty, invalid, or all-zero ID.
func parseHexID(s string, dst []byte) bool {
	width := len(dst) * 2
	if s == "" {
		return false
	}
	if len(s) < width {
		s = strings.Repeat("0", width-len(s)) + s
	} else {
		s = s[len(s)-width:]
	}
	if _, err := hex.Decode(dst, []byte(s)); err != nil {
		return false
	}
	return !bytes.Equal(dst, make([]byte, len(dst)))
}

func putValue(attrs pcommon.Map, key string, v any) {
	switch val := v.(type) {
	case nil:
	case string:
		attrs.PutStr(key, val)
	case bool:
		attrs.PutBool(key, val)
	case json.Number:
		if i, err := val.Int64(); err == nil {
			attrs.PutInt(key, i)
		} else if f, err := val.Float64(); err == nil {
			attrs.PutDouble(key, f)
		}
	default:
		// New Relic attributes are scalar; keep anything else as its JSON text.
		b, _ := json.Marshal(val)
		attrs.PutStr(key, string(b))
	}
}

func stringOf(v any) string {
	switch val := v.(type) {
	case string:
		return val
	case nil:
		return ""
	default:
		return fmt.Sprint(val)
	}
}

func int64Of(v any) int64 {
	n, ok := v.(json.Number)
	if !ok {
		return 0
	}
	if i, err := n.Int64(); err == nil {
		return i
	}
	f, _ := n.Float64()
	return int64(math.Round(f))
}

func float64Of(v any) float64 {
	n, ok := v.(json.Number)
	if !ok {
		return 0
	}
	f, _ := n.Float64()
	return f
}

func decodeJSON(raw []byte, v any) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	return dec.Decode(v)
}
