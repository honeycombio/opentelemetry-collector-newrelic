// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

// Package nrtrace is the Go code for New Relic's Infinite Tracing ingest protocol, which agents
// use to stream spans to a trace observer. v1.proto is New Relic's, from its agent repositories
// (Apache-2.0), with the go_package changed. Regenerate the Go code, from this directory, with
// protoc 35.1, protoc-gen-go v1.36.12 and protoc-gen-go-grpc v1.6.2:
//
//	protoc -I. --go_out=. --go_opt=paths=source_relative --go-grpc_out=. --go-grpc_opt=paths=source_relative v1.proto
package nrtrace // import "github.com/honeycombio/opentelemetry-collector-newrelic/newrelicreceiver/internal/nrtrace"
