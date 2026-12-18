// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package newrelicreceiver

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/config/configoptional"
	"go.opentelemetry.io/collector/confmap/confmaptest"

	"github.com/honeycombio/opentelemetry-collector-newrelic/newrelicreceiver/internal/metadata"
)

func TestLoadConfig(t *testing.T) {
	cm, err := confmaptest.LoadConf(filepath.Join("testdata", "config.yaml"))
	require.NoError(t, err)

	custom := createDefaultConfig().(*Config)
	custom.ServerConfig.NetAddr.Endpoint = "0.0.0.0:443"
	custom.RedirectHost = "collector.example.com"
	custom.AccountID = "12345"
	custom.TrustedAccountKey = "12345"
	custom.PrimaryApplicationID = "67890"
	custom.SamplingTarget = 100

	passthrough := createDefaultConfig().(*Config)
	upstream := defaultUpstreamConfig()
	upstream.Endpoint = "https://collector.eu01.nr-data.net"
	passthrough.Upstream = configoptional.Some(upstream)

	observer := createDefaultConfig().(*Config)
	observerServer := defaultObserverConfig()
	observerServer.NetAddr.Endpoint = "0.0.0.0:4443"
	observerServer.MaxRecvMsgSizeMiB = 8
	observer.Observer = configoptional.Some(observerServer)

	observerDefaults := createDefaultConfig().(*Config)
	observerDefaults.Observer = configoptional.Some(defaultObserverConfig())

	tests := []struct {
		id       component.ID
		expected component.Config
	}{
		{id: component.NewID(metadata.Type), expected: createDefaultConfig()},
		{id: component.NewIDWithName(metadata.Type, "custom"), expected: custom},
		{id: component.NewIDWithName(metadata.Type, "passthrough"), expected: passthrough},
		{id: component.NewIDWithName(metadata.Type, "observer"), expected: observer},
		{id: component.NewIDWithName(metadata.Type, "observer-defaults"), expected: observerDefaults},
	}
	for _, tt := range tests {
		t.Run(tt.id.String(), func(t *testing.T) {
			cfg := createDefaultConfig()
			sub, err := cm.Sub(tt.id.String())
			require.NoError(t, err)
			require.NoError(t, sub.Unmarshal(cfg))
			require.NoError(t, cfg.(*Config).Validate())
			assert.Equal(t, tt.expected, cfg)
		})
	}
}

func TestUpstreamEndpointNeedsScheme(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	upstream := defaultUpstreamConfig()
	upstream.Endpoint = "collector.newrelic.com"
	cfg.Upstream = configoptional.Some(upstream)
	assert.ErrorContains(t, cfg.Validate(), "must be an http or https URL")
}
