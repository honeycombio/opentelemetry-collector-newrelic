// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package newrelicreceiver // import "github.com/honeycombio/opentelemetry-collector-newrelic/newrelicreceiver"

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
)

// preconnectReply omits security_policies: the Go agent rejects a present but incomplete set.
type preconnectReply struct {
	RedirectHost string `json:"redirect_host"`
}

// connectRequest holds the fields of an agent's connect payload that become resource attributes.
type connectRequest struct {
	PID          int      `json:"pid"`
	Language     string   `json:"language"`
	AgentVersion string   `json:"agent_version"`
	Host         string   `json:"host"`
	AppName      []string `json:"app_name"`
}

// runInfo is the agent metadata carried by the run ID. Agents send only the run ID with later
// calls, so encoding the metadata in it keeps the receiver stateless across restarts and replicas.
type runInfo struct {
	AppName      string `json:"a,omitempty"`
	Host         string `json:"h,omitempty"`
	Language     string `json:"l,omitempty"`
	AgentVersion string `json:"v,omitempty"`
	PID          int    `json:"p,omitempty"`
	// NewRelicRunID is New Relic's run ID for the agent when the receiver forwards to New Relic.
	NewRelicRunID string `json:"n,omitempty"`

	// The rest is set only when the receiver forwards to New Relic. The trace observer stream
	// carries no HTTP request, so what the receiver needs to send the agent's streamed spans to
	// New Relic as the agent would travels in the run ID too: the span harvest settings from
	// New Relic's connect reply, and the headers of the agent's connect call.
	SpanHarvestLimit   int    `json:"hl,omitempty"`
	SpanReportPeriodMs int    `json:"hp,omitempty"`
	UserAgent          string `json:"ua,omitempty"`
	ContentType        string `json:"ct,omitempty"`
	AcceptEncoding     string `json:"ae,omitempty"`
	ContentEncoding    string `json:"ce,omitempty"`
}

func newRunInfo(req connectRequest) runInfo {
	info := runInfo{Host: req.Host, Language: req.Language, AgentVersion: req.AgentVersion, PID: req.PID}
	if len(req.AppName) > 0 {
		// An app name can list rollup names after semicolons; the first one is the app itself.
		info.AppName, _, _ = strings.Cut(req.AppName[0], ";")
	}
	return info
}

func encodeRunID(info runInfo) (string, error) {
	b, err := json.Marshal(info)
	if err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(b), nil
}

func decodeRunID(runID string) (runInfo, error) {
	var info runInfo
	if runID == "" {
		return info, errors.New("missing run_id")
	}
	b, err := base64.RawURLEncoding.DecodeString(runID)
	if err != nil {
		return info, err
	}
	err = json.Unmarshal(b, &info)
	return info, err
}

type connectReply struct {
	AgentRunID           string `json:"agent_run_id"`
	AccountID            string `json:"account_id,omitempty"`
	TrustedAccountKey    string `json:"trusted_account_key,omitempty"`
	PrimaryApplicationID string `json:"primary_application_id,omitempty"`

	SamplingTarget                int `json:"sampling_target"`
	SamplingTargetPeriodInSeconds int `json:"sampling_target_period_in_seconds"`

	// Ask agents only for the data the receiver converts.
	CollectSpanEvents      bool `json:"collect_span_events"`
	CollectAnalyticsEvents bool `json:"collect_analytics_events"`
	CollectCustomEvents    bool `json:"collect_custom_events"`
	CollectErrors          bool `json:"collect_errors"`
	CollectErrorEvents     bool `json:"collect_error_events"`
	CollectTraces          bool `json:"collect_traces"`

	ApdexT           float64 `json:"apdex_t"`
	DataReportPeriod int     `json:"data_report_period"`

	SpanEventHarvestConfig harvestConfig `json:"span_event_harvest_config"`
}

type harvestConfig struct {
	ReportPeriodMs int `json:"report_period_ms"`
	HarvestLimit   int `json:"harvest_limit"`
}

func newConnectReply(cfg *Config, runID string) connectReply {
	return connectReply{
		AgentRunID:                    runID,
		AccountID:                     cfg.AccountID,
		TrustedAccountKey:             cfg.TrustedAccountKey,
		PrimaryApplicationID:          cfg.PrimaryApplicationID,
		SamplingTarget:                cfg.SamplingTarget,
		SamplingTargetPeriodInSeconds: 60,
		CollectSpanEvents:             true,
		// The PHP agent records errors, including on spans, only when error collection is on.
		CollectErrors:          true,
		ApdexT:                 0.5,
		DataReportPeriod:       60,
		SpanEventHarvestConfig: harvestConfig{ReportPeriodMs: 60000, HarvestLimit: 2000},
	}
}
