# OpenTelemetry Collector components for New Relic agents

OpenTelemetry Collector components that accept telemetry from New Relic APM language agents, so
their data can go to any OpenTelemetry backend without changing the instrumented applications.

| Component | Description |
| --- | --- |
| [`newrelicreceiver`](newrelicreceiver) | Stands in for the New Relic collector that APM agents report to. Converts span events to traces and timeslice metrics to metrics, following the OpenTelemetry semantic conventions. It also serves the Infinite Tracing trace observer protocol, so agents can stream every span to it. In passthrough mode it forwards every agent call to New Relic and converts a copy. |

The components are in development. They have been tested with the Go 3.46, Python 14.4 and PHP
12.15 agents, against a stand-in for New Relic's collector.

## Use it in your collector

Add the receiver to the builder config of your collector distribution:

```yaml
receivers:
  - gomod: github.com/honeycombio/opentelemetry-collector-newrelic/newrelicreceiver v0.0.0
```

See the [receiver README](newrelicreceiver/README.md) for its configuration.

## Develop

| Command | |
| --- | --- |
| `make test` | Run the unit tests |
| `make build` | Build a development collector into `otelcol-dev/` with the Collector Builder |
| `make run` | Build and run it with [`config.yaml`](config.yaml); set `NR_TLS_CERT` and `NR_TLS_KEY` to a certificate the agents trust |
| `make generate` | Regenerate the files mdatagen makes from each `metadata.yaml` |

The components target OpenTelemetry Collector v0.167.0.

## License

Apache-2.0. See [LICENSE](LICENSE).

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) for how we work, [RELEASING.md](RELEASING.md) for releases,
and [AGENTS.md](AGENTS.md) for guidance for coding agents.
