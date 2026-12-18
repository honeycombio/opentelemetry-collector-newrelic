// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package newrelicreceiver // import "github.com/honeycombio/opentelemetry-collector-newrelic/newrelicreceiver"

import (
	"encoding/json"
	"strings"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"

	"github.com/honeycombio/opentelemetry-collector-newrelic/newrelicreceiver/internal/metadata"
)

// timeslice is one metric_data entry: a metric name and transaction scope, with
// [call count, total time, exclusive time, min, max, sum of squares] for the harvest period.
type timeslice struct {
	name, scope                                        string
	count, total, exclusive, minimum, maximum, sumSqrs float64
}

func parseTimeslice(raw json.RawMessage) (timeslice, bool) {
	var entry []json.RawMessage
	if json.Unmarshal(raw, &entry) != nil || len(entry) != 2 {
		return timeslice{}, false
	}
	var id struct {
		Name  string `json:"name"`
		Scope string `json:"scope"`
	}
	var values []float64
	if json.Unmarshal(entry[0], &id) != nil || json.Unmarshal(entry[1], &values) != nil || id.Name == "" || len(values) != 6 {
		return timeslice{}, false
	}
	return timeslice{
		name: id.Name, scope: id.Scope,
		count: values[0], total: values[1], exclusive: values[2],
		minimum: values[3], maximum: values[4], sumSqrs: values[5],
	}, true
}

// merge adds other to ts, as a harvest would if both were recorded together.
func (ts timeslice) merge(other timeslice) timeslice {
	if ts.count == 0 {
		return other
	}
	ts.minimum = min(ts.minimum, other.minimum)
	ts.maximum = max(ts.maximum, other.maximum)
	ts.count += other.count
	ts.total += other.total
	ts.exclusive += other.exclusive
	ts.sumSqrs += other.sumSqrs
	return ts
}

type metricsBuilder struct {
	sm         pmetric.ScopeMetrics
	metrics    map[string]pmetric.Metric
	start, end pcommon.Timestamp
}

// metricDataToMetrics converts the timeslices of a metric_data payload to semantic convention
// metrics where the timeslice matches one, and to newrelic.* metrics for New Relic concepts
// with no convention. It returns the number of timeslices it dropped: agent self-telemetry,
// rollups of other timeslices, and timeslices with no mapping.
func metricDataToMetrics(info runInfo, startSec, endSec float64, entries []json.RawMessage) (pmetric.Metrics, int) {
	md := pmetric.NewMetrics()
	rm := md.ResourceMetrics().AppendEmpty()
	putResource(rm.Resource().Attributes(), info)
	sm := rm.ScopeMetrics().AppendEmpty()
	sm.Scope().SetName(metadata.ScopeName)
	b := &metricsBuilder{
		sm:      sm,
		metrics: map[string]pmetric.Metric{},
		start:   secondsToTimestamp(startSec),
		end:     secondsToTimestamp(endSec),
	}

	var slices []timeslice
	dropped := 0
	for _, raw := range entries {
		ts, ok := parseTimeslice(raw)
		if !ok {
			dropped++
			continue
		}
		slices = append(slices, ts)
	}

	// Datastore and external timeslices come both unscoped and scoped to each transaction.
	// Prefer the unscoped total, and sum the scoped ones only when an agent sends no total.
	dbStatements := map[[2]string]bool{}
	unscoped := map[string]bool{}
	for _, ts := range slices {
		if ts.scope == "" {
			unscoped[ts.name] = true
		}
		if product, _, operation, ok := parseDatastoreName(ts.name); ok && strings.HasPrefix(ts.name, "Datastore/statement/") {
			dbStatements[[2]string{product, operation}] = true
		}
	}
	external := map[string]timeslice{}
	var externalOrder []string

	for _, ts := range slices {
		if host, method, ok := parseExternalName(ts.name); ok {
			if ts.scope != "" && unscoped[ts.name] {
				continue
			}
			key := host + "\x00" + method
			if _, seen := external[key]; !seen {
				externalOrder = append(externalOrder, key)
			}
			external[key] = external[key].merge(ts)
			continue
		}
		if ts.scope != "" {
			// Scoped timeslices break unscoped ones down by transaction; spans carry that detail.
			dropped++
			continue
		}
		if !b.addUnscoped(info, ts, dbStatements) {
			dropped++
		}
	}
	for _, key := range externalOrder {
		host, method, _ := strings.Cut(key, "\x00")
		attrs := b.histogram("http.client.request.duration", "Duration of HTTP client requests.", "s", external[key])
		attrs.PutStr("server.address", host)
		attrs.PutStr("http.request.method", method)
	}
	return md, dropped
}

// addUnscoped records an unscoped timeslice and reports whether it had a mapping.
func (b *metricsBuilder) addUnscoped(info runInfo, ts timeslice, dbStatements map[[2]string]bool) bool {
	name := ts.name
	if product, collection, operation, ok := parseDatastoreName(name); ok {
		// Operation timeslices repeat statement timeslices without the collection; use them
		// only for operations that have no statement timeslice.
		if collection == "" && dbStatements[[2]string{product, operation}] {
			return false
		}
		attrs := b.histogram("db.client.operation.duration", "Duration of database client operations.", "s", ts)
		attrs.PutStr("db.system.name", dbSystemName(product))
		if collection != "" {
			attrs.PutStr("db.collection.name", collection)
		}
		attrs.PutStr("db.operation.name", operation)
		return true
	}
	if txnType, ok := transactionType(name); ok {
		attrs := b.histogram("newrelic.transaction.duration", "Duration of New Relic transactions.", "s", ts)
		attrs.PutStr("newrelic.transaction.name", name)
		attrs.PutStr("newrelic.transaction.type", txnType)
		return true
	}
	if txn, ok := strings.CutPrefix(name, "Errors/"); ok {
		txnType, isTxn := transactionType(txn)
		if !isTxn {
			return false
		}
		attrs := b.sum("newrelic.transaction.errors", "Transactions that recorded an error.", "{error}", ts.count)
		attrs.PutStr("newrelic.transaction.name", txn)
		attrs.PutStr("newrelic.transaction.type", txnType)
		return true
	}
	if rest, ok := strings.CutPrefix(name, "Apdex/"); ok {
		// Apdex timeslices hold zone counts in the count, total, and exclusive fields, and the
		// threshold in min and max. They exist for web transactions only.
		txn := "WebTransaction/" + rest
		zones := []struct {
			name  string
			count float64
		}{{"satisfied", ts.count}, {"tolerating", ts.total}, {"frustrating", ts.exclusive}}
		for _, zone := range zones {
			attrs := b.sum("newrelic.apdex", "Transactions by Apdex zone.", "{transaction}", zone.count)
			attrs.PutStr("newrelic.transaction.name", txn)
			attrs.PutStr("newrelic.apdex.zone", zone.name)
			attrs.PutDouble("newrelic.apdex.threshold", ts.minimum)
		}
		return true
	}
	switch name {
	case "CPU/User Time", "CPU/System Time":
		mode := "user"
		if name == "CPU/System Time" {
			mode = "system"
		}
		b.sum("process.cpu.time", "Total CPU seconds broken down by different CPU modes.", "s", ts.total).PutStr("cpu.mode", mode)
		return true
	case "Memory/Physical":
		if info.Language == "go" {
			// The Go agent reports the live heap (runtime.MemStats.Alloc) under this name,
			// which is not the process's physical memory.
			return false
		}
		// Agents report physical memory in MiB, sampled count times in the period.
		b.upDownCounter("process.memory.usage", "The amount of physical memory in use.", "By", mean(ts)*1024*1024)
		return true
	case "Go/Runtime/Goroutines":
		b.upDownCounter("go.goroutine.count", "Count of live goroutines.", "{goroutine}", mean(ts))
		return true
	}
	return false
}

// transactionType reports "web" or "other" for a per-transaction timeslice name, such as
// WebTransaction/Go/GET /hello. Rollups such as WebTransaction and OtherTransaction/all are not
// per-transaction.
func transactionType(name string) (string, bool) {
	for prefix, txnType := range map[string]string{"WebTransaction/": "web", "OtherTransaction/": "other"} {
		if rest, ok := strings.CutPrefix(name, prefix); ok && rest != "all" && rest != "" {
			return txnType, true
		}
	}
	return "", false
}

func (b *metricsBuilder) metric(name, description, unit string) (pmetric.Metric, bool) {
	if m, ok := b.metrics[name]; ok {
		return m, true
	}
	m := b.sm.Metrics().AppendEmpty()
	m.SetName(name)
	m.SetDescription(description)
	m.SetUnit(unit)
	b.metrics[name] = m
	return m, false
}

// histogram records a timeslice as a delta histogram data point with a single bucket. Timeslices
// carry no distribution, and the sum of squares has no place in OTLP.
func (b *metricsBuilder) histogram(name, description, unit string, ts timeslice) pcommon.Map {
	m, ok := b.metric(name, description, unit)
	if !ok {
		m.SetEmptyHistogram().SetAggregationTemporality(pmetric.AggregationTemporalityDelta)
	}
	dp := m.Histogram().DataPoints().AppendEmpty()
	dp.SetStartTimestamp(b.start)
	dp.SetTimestamp(b.end)
	dp.SetCount(uint64(ts.count))
	dp.SetSum(ts.total)
	if ts.count > 0 {
		dp.SetMin(ts.minimum)
		dp.SetMax(ts.maximum)
	}
	dp.BucketCounts().Append(uint64(ts.count))
	return dp.Attributes()
}

// sum records a monotonic delta sum data point.
func (b *metricsBuilder) sum(name, description, unit string, value float64) pcommon.Map {
	m, ok := b.metric(name, description, unit)
	if !ok {
		s := m.SetEmptySum()
		s.SetAggregationTemporality(pmetric.AggregationTemporalityDelta)
		s.SetIsMonotonic(true)
	}
	dp := m.Sum().DataPoints().AppendEmpty()
	dp.SetStartTimestamp(b.start)
	dp.SetTimestamp(b.end)
	dp.SetDoubleValue(value)
	return dp.Attributes()
}

// upDownCounter records a sampled current value as a cumulative, non-monotonic sum, the OTLP
// form of the up-down counter that semantic conventions define for these metrics. The start
// time is unset because agents do not report when counting began.
func (b *metricsBuilder) upDownCounter(name, description, unit string, value float64) {
	m, ok := b.metric(name, description, unit)
	if !ok {
		s := m.SetEmptySum()
		s.SetAggregationTemporality(pmetric.AggregationTemporalityCumulative)
		s.SetIsMonotonic(false)
	}
	dp := m.Sum().DataPoints().AppendEmpty()
	dp.SetTimestamp(b.end)
	dp.SetDoubleValue(value)
}

func mean(ts timeslice) float64 {
	if ts.count == 0 {
		return 0
	}
	return ts.total / ts.count
}

func secondsToTimestamp(sec float64) pcommon.Timestamp {
	return pcommon.NewTimestampFromTime(time.Unix(0, int64(sec*float64(time.Second))))
}
