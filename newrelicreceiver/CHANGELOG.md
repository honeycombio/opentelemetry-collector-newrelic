# newrelicreceiver changelog

## Unreleased

- Split `host:port` into `server.address` and `server.port` for external HTTP metrics and spans
  when the port is present in the New Relic external metric name or URL.
- Add the New Relic receiver: converts `span_event_data` to traces and `metric_data` to metrics,
  with a passthrough mode that forwards agent calls to New Relic.
- Add the trace observer: with `observer` set, the receiver serves New Relic's Infinite Tracing
  gRPC protocol, converts every streamed span like a `span_event_data` span, and keeps `sampled`
  and `priority`. In passthrough mode it sends the sampled spans to New Relic as `span_event_data`.
