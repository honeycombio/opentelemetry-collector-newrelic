// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package newrelicreceiver // import "github.com/honeycombio/opentelemetry-collector-newrelic/newrelicreceiver"

import (
	"net"
	"net/url"
	"strconv"
	"strings"

	"go.opentelemetry.io/collector/pdata/pcommon"
)

// unknownValue is the placeholder New Relic agents send when they cannot determine a value. The
// PHP agent sends it in lowercase.
const unknownValue = "unknown"

// dbSystems maps New Relic datastore product names to db.system.name values.
var dbSystems = map[string]string{
	"Cassandra":     "cassandra",
	"Couchbase":     "couchbase",
	"CouchDB":       "couchdb",
	"Derby":         "derby",
	"DynamoDB":      "aws.dynamodb",
	"Elasticsearch": "elasticsearch",
	"Firebird":      "firebirdsql",
	"IBMDB2":        "ibm.db2",
	"Informix":      "ibm.informix",
	"Memcached":     "memcached",
	"MongoDB":       "mongodb",
	"MSSQL":         "microsoft.sql_server",
	"MySQL":         "mysql",
	"Oracle":        "oracle.db",
	"Postgres":      "postgresql",
	"Redis":         "redis",
	"SQLite":        "sqlite",
}

// dbSystemName returns the db.system.name value for a New Relic datastore product.
func dbSystemName(product string) string {
	if system, ok := dbSystems[product]; ok {
		return system
	}
	return strings.ToLower(product)
}

// agentAttributeRenames maps New Relic agent attribute names to semantic convention names.
// Attributes that need parsing or a type change are handled in putAgentAttribute.
var agentAttributeRenames = map[string]string{
	"http.url":                      "url.full",
	"http.method":                   "http.request.method",
	"request.method":                "http.request.method",
	"db.statement":                  "db.query.text",
	"db.instance":                   "db.namespace",
	"db.collection":                 "db.collection.name",
	"db.operation":                  "db.operation.name",
	"code.filepath":                 "code.file.path",
	"code.lineno":                   "code.line.number",
	"request.headers.userAgent":     "user_agent.original",
	"request.headers.User-Agent":    "user_agent.original",
	"peer.hostname":                 "server.address",
	"server.address":                "server.address",
	"error.expected":                "newrelic.error.expected",
	"response.headers.contentType":  "http.response.header.content-type",
	"request.headers.contentType":   "http.request.header.content-type",
	"request.headers.accept":        "http.request.header.accept",
	"request.headers.contentLength": "http.request.header.content-length",
}

// headerAttributes are semantic convention header attributes, which are string arrays.
var headerAttributes = map[string]bool{
	"http.response.header.content-type":  true,
	"http.request.header.content-type":   true,
	"http.request.header.accept":         true,
	"http.request.header.content-length": true,
}

// parsedAttributes are agent attributes that putAgentAttributes converts by parsing them.
var parsedAttributes = map[string]bool{
	"http.statusCode":      true,
	"response.status":      true,
	"response.statusCode":  true,
	"httpResponseCode":     true,
	"request.uri":          true,
	"request.headers.host": true,
	"peer.address":         true,
	"db.system":            true,
	"code.function":        true,
	"code.namespace":       true,
	"error.class":          true,
	"error.message":        true,
}

// hasConvention reports whether putAgentAttributes maps a New Relic attribute to a semantic
// convention attribute.
func hasConvention(k string) bool {
	_, renamed := agentAttributeRenames[k]
	return renamed || parsedAttributes[k]
}

// putAgentAttributes writes New Relic agent attributes as semantic convention attributes.
// Attributes without a convention keep their New Relic name.
func putAgentAttributes(attrs pcommon.Map, agent map[string]any) {
	for k, v := range agent {
		if s, ok := v.(string); ok && (strings.EqualFold(s, unknownValue) || strings.EqualFold(s, unknownValue+":"+unknownValue)) {
			continue
		}
		switch k {
		case "http.statusCode", "response.status", "response.statusCode", "httpResponseCode":
			// The PHP agent sends the status under all of these names.
			if code, ok := intValue(v); ok {
				attrs.PutInt("http.response.status_code", code)
			}
		case "request.uri":
			putRequestURI(attrs, stringOf(v))
		case "request.headers.host":
			putHostPort(attrs, stringOf(v))
		case "peer.address":
			putHostPort(attrs, stringOf(v))
		case "db.system":
			attrs.PutStr("db.system.name", dbSystemName(stringOf(v)))
		case "code.function", "code.namespace":
			// Combined below into code.function.name.
		case "error.class":
			attrs.PutStr("error.type", stringOf(v))
		case "error.message":
			// Recorded on the span status and exception event.
		default:
			name, renamed := agentAttributeRenames[k]
			if !renamed {
				name = k
			}
			if headerAttributes[name] {
				attrs.PutEmptySlice(name).AppendEmpty().SetStr(stringOf(v))
				continue
			}
			putValue(attrs, name, v)
		}
	}
	if fn := stringOf(agent["code.function"]); fn != "" {
		if ns := stringOf(agent["code.namespace"]); ns != "" {
			fn = ns + "." + fn
		}
		attrs.PutStr("code.function.name", fn)
	}
}

// putRequestURI records an inbound request URI, which agents send either as a path or as a
// URL without its query string.
func putRequestURI(attrs pcommon.Map, uri string) {
	u, err := url.Parse(uri)
	if err != nil || uri == "" {
		return
	}
	if u.Scheme != "" {
		attrs.PutStr("url.scheme", u.Scheme)
	}
	if u.Host != "" {
		putHostPort(attrs, u.Host)
	}
	attrs.PutStr("url.path", u.Path)
}

// putHostPort sets server.address, and server.port when hostport has one.
func putHostPort(attrs pcommon.Map, hostport string) {
	host, portStr, err := net.SplitHostPort(hostport)
	if err != nil {
		if hostport != "" && hostport != unknownValue {
			attrs.PutStr("server.address", hostport)
		}
		return
	}
	if host != "" && host != unknownValue {
		attrs.PutStr("server.address", host)
	}
	if port, err := strconv.ParseInt(portStr, 10, 64); err == nil {
		attrs.PutInt("server.port", port)
	}
}

// putHostPortIfAbsent sets server.address and server.port from hostport when not already present.
// If server.address is already set to a different host, server.port is not populated from hostport.
func putHostPortIfAbsent(attrs pcommon.Map, hostport string) {
	host, portStr, err := net.SplitHostPort(hostport)
	if err != nil {
		if hostport != "" && hostport != unknownValue {
			putStrIfAbsent(attrs, "server.address", hostport)
		}
		return
	}
	if host != "" && host != unknownValue {
		putStrIfAbsent(attrs, "server.address", host)
	}
	if addr, ok := attrs.Get("server.address"); ok && !strings.EqualFold(addr.Str(), host) {
		return
	}
	if _, hasPort := attrs.Get("server.port"); !hasPort {
		if port, err := strconv.ParseInt(portStr, 10, 64); err == nil {
			attrs.PutInt("server.port", port)
		}
	}
}

// intrinsicNames maps span intrinsics that have no semantic convention to names in the
// newrelic namespace. Intrinsics not listed get a "newrelic." prefix.
var intrinsicNames = map[string]string{
	"transactionId":    "newrelic.transaction.id",
	"transaction.name": "newrelic.transaction.name",
	"nr.entryPoint":    "newrelic.entry_point",
	"trustedParentId":  "newrelic.trusted_parent_id",
	"tracingVendors":   "newrelic.tracing_vendors",
}

func intrinsicName(k string) string {
	if name, ok := intrinsicNames[k]; ok {
		return name
	}
	return "newrelic." + k
}

func intValue(v any) (int64, bool) {
	switch val := v.(type) {
	case string:
		i, err := strconv.ParseInt(val, 10, 64)
		return i, err == nil
	default:
		return int64Of(v), v != nil
	}
}
