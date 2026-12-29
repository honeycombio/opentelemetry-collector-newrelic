// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package newrelicreceiver

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pmetric"
)

// metricsFromFixture converts a captured metric_data payload and returns its metrics by name.
func metricsFromFixture(t *testing.T, name string) map[string]pmetric.Metric {
	var payload []json.RawMessage
	require.NoError(t, json.Unmarshal(readFixture(t, name), &payload))
	var start, end float64
	var entries []json.RawMessage
	require.NoError(t, json.Unmarshal(payload[1], &start))
	require.NoError(t, json.Unmarshal(payload[2], &end))
	require.NoError(t, json.Unmarshal(payload[3], &entries))
	return metricsByName(metricDataToMetrics(runInfo{AppName: "checkout"}, start, end, entries))
}

func metricsByName(md pmetric.Metrics, _ int) map[string]pmetric.Metric {
	out := map[string]pmetric.Metric{}
	ms := md.ResourceMetrics().At(0).ScopeMetrics().At(0).Metrics()
	for i := 0; i < ms.Len(); i++ {
		out[ms.At(i).Name()] = ms.At(i)
	}
	return out
}

func TestMetricDataFromGoAgent(t *testing.T) {
	metrics := metricsFromFixture(t, "go_metric_data.json")

	// The Go agent sends statement and operation timeslices for the same three queries;
	// only the statement timeslice is kept, so the queries are counted once.
	db := metrics["db.client.operation.duration"]
	assert.Equal(t, "s", db.Unit())
	assert.Equal(t, pmetric.AggregationTemporalityDelta, db.Histogram().AggregationTemporality())
	require.Equal(t, 1, db.Histogram().DataPoints().Len())
	dp := db.Histogram().DataPoints().At(0)
	assert.Equal(t, uint64(3), dp.Count())
	assert.InDelta(t, 0.015714639, dp.Sum(), 1e-12)
	assert.InDelta(t, 0.005227701, dp.Min(), 1e-12)
	assert.InDelta(t, 0.005245108, dp.Max(), 1e-12)
	assert.Equal(t, map[string]any{
		"db.system.name":     "postgresql",
		"db.collection.name": "users",
		"db.operation.name":  "SELECT",
	}, dp.Attributes().AsRaw())
	assert.Equal(t, time.Unix(1797347434, 0).UTC(), dp.Timestamp().AsTime())

	// The Go agent sends external calls by method only scoped to a transaction.
	external := metrics["http.client.request.duration"].Histogram().DataPoints()
	require.Equal(t, 1, external.Len())
	assert.Equal(t, uint64(3), external.At(0).Count())
	assert.InDelta(t, 0.00975567, external.At(0).Sum(), 1e-12)
	assert.Equal(t, map[string]any{"server.address": "downstream.local", "http.request.method": "GET"}, external.At(0).Attributes().AsRaw())

	txn := metrics["newrelic.transaction.duration"].Histogram().DataPoints()
	require.Equal(t, 1, txn.Len())
	assert.Equal(t, uint64(3), txn.At(0).Count())
	assert.Equal(t, map[string]any{
		"newrelic.transaction.name": "WebTransaction/Go/GET /hello",
		"newrelic.transaction.type": "web",
	}, txn.At(0).Attributes().AsRaw())

	assert.NotContains(t, metrics, "newrelic.timeslice")
	assert.Len(t, metrics, 5)
}

func TestMetricDataFromPythonAgent(t *testing.T) {
	metrics := metricsFromFixture(t, "py_metric_data.json")

	// The Python agent sends the unscoped external total as well as the per-transaction
	// breakdown; counting both would double the three calls.
	external := metrics["http.client.request.duration"].Histogram().DataPoints()
	require.Equal(t, 1, external.Len())
	assert.Equal(t, uint64(3), external.At(0).Count())
	assert.InDelta(t, 0.009305953979492188, external.At(0).Sum(), 1e-12)

	// Python reports fractional harvest times in seconds.
	assert.Equal(t, time.Unix(1797347434, 424210000).UTC(), external.At(0).StartTimestamp().AsTime().Round(time.Microsecond))

	memory := metrics["process.memory.usage"]
	assert.Equal(t, "By", memory.Unit())
	assert.False(t, memory.Sum().IsMonotonic())
	assert.Equal(t, pmetric.AggregationTemporalityCumulative, memory.Sum().AggregationTemporality())
	assert.InDelta(t, 35.3671875*1024*1024, memory.Sum().DataPoints().At(0).DoubleValue(), 1e-6)

	cpu := metrics["process.cpu.time"].Sum().DataPoints()
	require.Equal(t, 2, cpu.Len())
	assert.Equal(t, "user", cpu.At(0).Attributes().AsRaw()["cpu.mode"])
	assert.Equal(t, "system", cpu.At(1).Attributes().AsRaw()["cpu.mode"])

	// The /fail transaction errored, which makes it frustrating.
	zones := map[string]float64{}
	apdex := metrics["newrelic.apdex"].Sum().DataPoints()
	for i := 0; i < apdex.Len(); i++ {
		attrs := apdex.At(i).Attributes().AsRaw()
		if attrs["newrelic.transaction.name"] == "WebTransaction/Uri/fail" {
			zones[attrs["newrelic.apdex.zone"].(string)] = apdex.At(i).DoubleValue()
			assert.Equal(t, 0.5, attrs["newrelic.apdex.threshold"])
		}
	}
	assert.Equal(t, map[string]float64{"satisfied": 0, "tolerating": 0, "frustrating": 1}, zones)

	errs := metrics["newrelic.transaction.errors"].Sum().DataPoints()
	require.Equal(t, 1, errs.Len())
	assert.Equal(t, "WebTransaction/Uri/fail", errs.At(0).Attributes().AsRaw()["newrelic.transaction.name"])
}

func TestDatastoreOperationWithoutStatement(t *testing.T) {
	entries := []json.RawMessage{
		json.RawMessage(`[{"name":"Datastore/operation/Redis/get"},[4,0.02,0.02,0.004,0.006,0.0001]]`),
		json.RawMessage(`[{"name":"Datastore/operation/Postgres/SELECT"},[1,0.01,0.01,0.01,0.01,0.0001]]`),
		json.RawMessage(`[{"name":"Datastore/statement/Postgres/users/SELECT"},[1,0.01,0.01,0.01,0.01,0.0001]]`),
	}
	metrics := metricsByName(metricDataToMetrics(runInfo{}, 0, 60, entries))
	dps := metrics["db.client.operation.duration"].Histogram().DataPoints()
	require.Equal(t, 2, dps.Len())
	assert.Equal(t, map[string]any{"db.system.name": "redis", "db.operation.name": "get"}, dps.At(0).Attributes().AsRaw())
	assert.Equal(t, uint64(4), dps.At(0).Count())
	assert.Equal(t, "users", dps.At(1).Attributes().AsRaw()["db.collection.name"])
}

func TestGoAgentHeapIsNotProcessMemory(t *testing.T) {
	entries := []json.RawMessage{json.RawMessage(`[{"name":"Memory/Physical"},[1,5.4,5.4,5.4,5.4,29.16]]`)}
	goMetrics, dropped := metricDataToMetrics(runInfo{Language: "go"}, 0, 60, entries)
	assert.Equal(t, 1, dropped)
	assert.Zero(t, goMetrics.DataPointCount())

	pyMetrics, _ := metricDataToMetrics(runInfo{Language: "python"}, 0, 60, entries)
	assert.Equal(t, 1, pyMetrics.DataPointCount())
}

func TestExternalMetricHostPort(t *testing.T) {
	entries := []json.RawMessage{
		json.RawMessage(`[{"name":"External/api.internal:8080/requests/GET"},[3,0.03,0.03,0.01,0.01,0.0003]]`),
		json.RawMessage(`[{"name":"External/api.internal/requests/POST"},[1,0.01,0.01,0.01,0.01,0.0001]]`),
	}
	metrics := metricsByName(metricDataToMetrics(runInfo{Language: "python"}, 0, 60, entries))
	dps := metrics["http.client.request.duration"].Histogram().DataPoints()
	require.Equal(t, 2, dps.Len())
	assert.Equal(t, map[string]any{
		"server.address":      "api.internal",
		"server.port":         int64(8080),
		"http.request.method": "GET",
	}, dps.At(0).Attributes().AsRaw())
	assert.Equal(t, map[string]any{
		"server.address":      "api.internal",
		"http.request.method": "POST",
	}, dps.At(1).Attributes().AsRaw())
}
