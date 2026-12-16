# FeatureTrace Go SDK

JSON logs with the trace id and the feature, W3C `traceparent` propagation, and spans and metrics sent to the FeatureTrace Agent over OTLP/HTTP. Standard library only.

```bash
go get featuretrace.io/sdk@latest
```

```go
import "featuretrace.io/sdk"

logger := sdk.NewLogger("payments-api")

mux := http.NewServeMux()
mux.Handle("POST /charges", sdk.Feature("charge-card", http.HandlerFunc(charge)))

http.ListenAndServe(":3000", logger.Middleware(mux))

// In a handler: one JSON line on stdout, on the request's trace.
logger.Info(r.Context(), "card authorized", map[string]any{"amount_cents": 1299})
```

Spans and metrics are sent when `OTEL_EXPORTER_OTLP_ENDPOINT` points at the agent (for example `http://featuretrace-agent:4318`). Logs go to stdout, where the agent tails them.

## Metrics

Make an instrument once and record on the request's context. The value then carries the request's feature, and the chart links to a trace it was measured on.

```go
var (
	orders  = sdk.NewCounter("orders.placed", sdk.Unit("{order}"), sdk.Description("Orders accepted."))
	amounts = sdk.NewHistogram("orders.amount", sdk.Unit("USD"), sdk.Buckets(5, 10, 25, 50, 100, 250, 500))
)

func place(w http.ResponseWriter, r *http.Request) {
	orders.Add(r.Context(), 1, sdk.Labels{"plan": "pro"})
	amounts.Record(r.Context(), 42.50, nil)
}
```

| Instrument | For |
| --- | --- |
| `NewCounter` | What only adds up: orders, bytes |
| `NewUpDownCounter` | A level known by its changes: jobs running |
| `NewGauge`, `NewGaugeFunc` | A level known as a whole: the length of a queue. The second reads it at each export |
| `NewHistogram` | How values are spread: durations, sizes. Choose `Buckets` around the values that matter |

Labels are dimensions, not details: each distinct set is a series, so use a plan or a status, never an id. Past 2,000 sets per instrument, values are added up under `otel.metric.overflow`.

The SDK measures these by itself, with OpenTelemetry's names:

- `http.server.request.duration`, `http.server.active_requests` (through `Middleware`)
- `http.client.request.duration` (through `Transport`)
- `go.memory.*`, `go.goroutine.count`, `go.processor.limit`, `process.cpu.time`, `process.uptime`

Metrics are OTLP, so they also work with any OpenTelemetry Collector. These variables are read:

| Variable | Meaning |
| --- | --- |
| `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` | Where metrics go, when not to the endpoint above plus `/v1/metrics` |
| `OTEL_METRIC_EXPORT_INTERVAL` | Milliseconds between exports (15000) |
| `OTEL_METRICS_EXPORTER=none` | No metrics |

Call `logger.Shutdown(ctx)` before the process exits to send the last values.

A full example is the demo shop: https://github.com/featuretrace-io/demos

## Releasing

`featuretrace.io/sdk` is a vanity import path: featuretrace.io answers `?go-get=1` with this repository. A release is a tag. Set `Version` in `exporter.go`, commit, then:

```bash
git tag v0.2.0 && git push origin v0.2.0
```

`.github/workflows/release.yml` checks the tag against `Version` and asks proxy.golang.org to fetch it, so it is listed on pkg.go.dev.

## License

Apache 2.0
