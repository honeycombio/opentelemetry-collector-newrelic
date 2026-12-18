# AGENTS.md

Guidance for coding agents working in this repo.

## What this repo is

OpenTelemetry Collector components that accept telemetry from New Relic APM language agents.
Each component is its own Go module in its own directory, listed in `go.work`. Today there is one:
`newrelicreceiver`, which stands in for the New Relic collector that agents report to, and for the
Infinite Tracing trace observer they stream spans to. The receiver README describes the agent
protocol it handles and how each field maps to OpenTelemetry; keep it accurate when behavior
changes.

The components may later be donated to opentelemetry-collector-contrib, so they keep contrib's
layout: `metadata.yaml` with generated files from mdatagen, `config.go`, `factory.go`, tests next
to the code, and fixtures in `testdata/`. Do not import contrib's `internal/` packages; they cannot
be imported from outside contrib.

## Commands

- `make test` runs the unit tests with the race detector.
- `make generate` regenerates mdatagen output. Run it after changing a `metadata.yaml`, and commit
  the result; CI fails on drift.
- `make build` builds a development collector in `otelcol-dev/` with the Collector Builder.
- Run `gofmt` and `go vet` in each component directory before committing.

The Collector Builder, mdatagen, and every `go.opentelemetry.io/collector` dependency use the same
release (see `BUILDER_VERSION` in the `Makefile`). Upgrade them together.

## Conventions

- Map New Relic data to the [OpenTelemetry semantic conventions](https://opentelemetry.io/docs/specs/semconv/)
  where the values mean the same thing. New Relic fields with no convention go under the
  `newrelic.` prefix, so a difference stays visible.
- Fixtures in `testdata/` are payloads captured from real agents. Name the agent and version in
  the test that uses them, and strip local paths and license keys before committing.
- The receiver keeps no shared state: agent metadata travels in the run ID it returns from
  `connect`. Keep it that way so replicas and restarts need no coordination.
- In passthrough mode, New Relic must receive exactly what the agent sent, apart from the run ID
  and `redirect_host`. The exceptions, all for the trace observer, are the blanked trace observer
  settings in connect and the `span_event_data` the receiver builds from streamed spans. Do not
  change what is forwarded without saying so in the README.
- Add a line to the component's `CHANGELOG.md` under "Unreleased" for every user-visible change.

## Commits and pull requests

- Commit subjects follow Conventional Commits, such as `feat(newrelicreceiver): ...`.
- Do not add AI attribution or `Co-authored-by` trailers for AI tools.
- Never post comments on issues or pull requests on a person's behalf.
