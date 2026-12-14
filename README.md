# FeatureTrace Go SDK

JSON logs with the trace id and the feature, W3C `traceparent` propagation, and spans sent to the FeatureTrace Agent over OTLP/HTTP. Standard library only.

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

Spans are sent when `OTEL_EXPORTER_OTLP_ENDPOINT` points at the agent (for example `http://featuretrace-agent:4318`). Logs go to stdout, where the agent tails them.

A full example is the demo shop: https://github.com/featuretrace-io/demos

## Releasing

`featuretrace.io/sdk` is a vanity import path: featuretrace.io answers `?go-get=1` with this repository. A release is a tag. Set `Version` in `exporter.go`, commit, then:

```bash
git tag v0.2.0 && git push origin v0.2.0
```

`.github/workflows/release.yml` checks the tag against `Version` and asks proxy.golang.org to fetch it, so it is listed on pkg.go.dev.

## License

Apache 2.0
