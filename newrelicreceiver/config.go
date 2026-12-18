// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package newrelicreceiver // import "github.com/honeycombio/opentelemetry-collector-newrelic/newrelicreceiver"

import (
	"errors"
	"fmt"
	"net/url"

	"go.opentelemetry.io/collector/config/configgrpc"
	"go.opentelemetry.io/collector/config/confighttp"
	"go.opentelemetry.io/collector/config/configoptional"
)

// Config defines the configuration for the New Relic receiver.
type Config struct {
	// ServerConfig is a named field: embedding it would promote its Unmarshal method to Config,
	// which would then ignore the receiver's own settings.
	ServerConfig confighttp.ServerConfig `mapstructure:",squash"`

	// RedirectHost is the host the receiver tells agents to use after preconnect.
	// When empty, the receiver derives it from the Host header of the preconnect request.
	RedirectHost string `mapstructure:"redirect_host"`

	// AccountID, TrustedAccountKey, and PrimaryApplicationID are returned to agents in the
	// connect reply. Agents use them to build distributed tracing headers, and accept inbound
	// New Relic trace context only from TrustedAccountKey.
	AccountID            string `mapstructure:"account_id"`
	TrustedAccountKey    string `mapstructure:"trusted_account_key"`
	PrimaryApplicationID string `mapstructure:"primary_application_id"`

	// SamplingTarget is the number of transactions per minute each agent samples
	// for distributed tracing. Only sampled transactions send spans.
	SamplingTarget int `mapstructure:"sampling_target"`

	// Upstream, when set, makes the receiver a passthrough proxy: it forwards every agent call
	// to New Relic, answers the agent with New Relic's reply, and converts a copy of what New
	// Relic accepted. New Relic's connect reply then sets sampling and the account IDs, so the
	// settings above are not used. An empty endpoint picks New Relic's collector from each
	// license key, as agents do.
	Upstream configoptional.Optional[confighttp.ClientConfig] `mapstructure:"upstream"`

	// Observer, when set, makes the receiver also serve New Relic's Infinite Tracing trace
	// observer protocol over gRPC. Agents whose trace observer host points here stream every
	// span to it, and the receiver converts the spans like the ones in span_event_data. Agents
	// still connect over HTTP first, so the HTTP server above is needed as well, and the
	// agent's run ID from that connect names the service.
	Observer configoptional.Optional[configgrpc.ServerConfig] `mapstructure:"observer"`

	// prevent unkeyed literal initialization
	_ struct{}
}

func (cfg *Config) Validate() error {
	if cfg.SamplingTarget < 0 {
		return errors.New("sampling_target must not be negative")
	}
	if cfg.Upstream.HasValue() && cfg.Upstream.Get().Endpoint != "" {
		u, err := url.Parse(cfg.Upstream.Get().Endpoint)
		if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" {
			return fmt.Errorf("upstream endpoint %q must be an http or https URL with a host", cfg.Upstream.Get().Endpoint)
		}
	}
	return nil
}
