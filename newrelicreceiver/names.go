// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package newrelicreceiver // import "github.com/honeycombio/opentelemetry-collector-newrelic/newrelicreceiver"

import "strings"

// parseDatastoreName parses the New Relic datastore names
// Datastore/statement/{product}/{collection}/{operation} and
// Datastore/operation/{product}/{operation}, which agents use for both span and metric names.
func parseDatastoreName(name string) (product, collection, operation string, ok bool) {
	parts := strings.Split(name, "/")
	if len(parts) < 4 || parts[0] != "Datastore" {
		return "", "", "", false
	}
	switch {
	case parts[1] == "statement" && len(parts) >= 5:
		return parts[2], strings.Join(parts[3:len(parts)-1], "/"), parts[len(parts)-1], true
	case parts[1] == "operation" && len(parts) == 4:
		return parts[2], "", parts[3], true
	}
	return "", "", "", false
}

// parseExternalName parses the New Relic external call name External/{host}/{library}/{method}.
func parseExternalName(name string) (host, method string, ok bool) {
	parts := strings.Split(name, "/")
	if len(parts) != 4 || parts[0] != "External" {
		return "", "", false
	}
	return parts[1], parts[3], true
}
