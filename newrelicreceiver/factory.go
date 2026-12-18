// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package newrelicreceiver // import "github.com/honeycombio/opentelemetry-collector-newrelic/newrelicreceiver"

import (
	"context"
	"time"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/config/configgrpc"
	"go.opentelemetry.io/collector/config/confighttp"
	"go.opentelemetry.io/collector/config/configoptional"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/receiver"

	"github.com/honeycombio/opentelemetry-collector-newrelic/newrelicreceiver/internal/metadata"
	"github.com/honeycombio/opentelemetry-collector-newrelic/newrelicreceiver/internal/sharedcomponent"
)

const (
	defaultEndpoint         = "localhost:8443"
	defaultObserverEndpoint = "localhost:4443"
)

// NewFactory creates a factory for the New Relic receiver.
func NewFactory() receiver.Factory {
	return receiver.NewFactory(
		metadata.Type,
		createDefaultConfig,
		receiver.WithTraces(createTraces, metadata.TracesStability),
		receiver.WithMetrics(createMetrics, metadata.MetricsStability),
	)
}

func createDefaultConfig() component.Config {
	serverConfig := confighttp.NewDefaultServerConfig()
	serverConfig.NetAddr.Endpoint = defaultEndpoint
	return &Config{
		ServerConfig: serverConfig,
		Observer:     configoptional.Default(defaultObserverConfig()),
		// Agents send trace context headers only when the connect reply has account IDs. Any
		// value works while every service reports to this receiver.
		AccountID:            "1",
		TrustedAccountKey:    "1",
		PrimaryApplicationID: "1",
		// New Relic's default adaptive sampling target.
		SamplingTarget: 10,
		Upstream:       configoptional.Default(defaultUpstreamConfig()),
	}
}

func defaultObserverConfig() configgrpc.ServerConfig {
	cfg := configgrpc.NewDefaultServerConfig()
	cfg.NetAddr.Endpoint = defaultObserverEndpoint
	return cfg
}

func defaultUpstreamConfig() confighttp.ClientConfig {
	cfg := confighttp.NewDefaultClientConfig()
	cfg.Timeout = 30 * time.Second
	return cfg
}

// receivers shares one receiver, and so one HTTP server, between the signals of a config.
var receivers = sharedcomponent.NewSharedComponents()

func getReceiver(cfg component.Config, set receiver.Settings) (*newRelicReceiver, *sharedcomponent.SharedComponent, error) {
	var err error
	shared := receivers.GetOrAdd(cfg, func() component.Component {
		var r *newRelicReceiver
		r, err = newReceiver(cfg.(*Config), set)
		return r
	})
	if err != nil {
		return nil, nil, err
	}
	return shared.Unwrap().(*newRelicReceiver), shared, nil
}

func createTraces(_ context.Context, set receiver.Settings, cfg component.Config, next consumer.Traces) (receiver.Traces, error) {
	r, shared, err := getReceiver(cfg, set)
	if err != nil {
		return nil, err
	}
	r.nextTraces = next
	return shared, nil
}

func createMetrics(_ context.Context, set receiver.Settings, cfg component.Config, next consumer.Metrics) (receiver.Metrics, error) {
	r, shared, err := getReceiver(cfg, set)
	if err != nil {
		return nil, err
	}
	r.nextMetrics = next
	return shared, nil
}
