// Package sdk is the FeatureTrace instrumentation for Go HTTP services.
//
// It writes one OpenTelemetry log record per line to stdout, the format the
// FeatureTrace agent parses, and carries the same trace marks as the
// JavaScript SDK: a finished success or failure, and an explicit long process.
//
// With OTEL_EXPORTER_OTLP_ENDPOINT set (the agent's OTLP/HTTP address, for
// example http://featuretrace-agent:4318), it also sends spans: one server
// span per request, one client span per call made through Transport, and the
// spans started with StartSpan. Calls carry the W3C traceparent header, so a
// trace's spans nest across services. The agent judges a trace's spans and
// logs together. Metrics go the same way: HTTP requests and the Go runtime by
// themselves, and the ones made with NewCounter, NewGauge and NewHistogram.
package sdk

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"net/http"
	"regexp"
)

const (
	// TraceIDHeader is the caller's trace id. A service that receives it joins
	// that trace instead of starting a new one.
	TraceIDHeader = "x-trace-id"
	// FeatureHeader names the product feature for the whole call chain.
	FeatureHeader = "x-feature"

	EventTraceFinished    = "featuretrace.trace.finished"
	EventTraceLongProcess = "featuretrace.trace.long_process"

	AttrTraceOutcome     = "featuretrace.trace.outcome"
	AttrTraceDisposition = "featuretrace.trace.disposition"
	AttrFeature          = "featuretrace.feature"

	OutcomeSuccess         = "success"
	OutcomeFailure         = "failure"
	DispositionLongProcess = "long_process"
)

// Trace is the correlation for the request currently being handled.
type Trace struct {
	TraceID string
	SpanID  string
	Feature string
	Service string
	// LongProcess tells the agent to forward the trace and let the backend
	// filter it after it is stored.
	LongProcess bool
	// ParentSpanID is the caller's span, from its traceparent header.
	ParentSpanID string

	// exporter sends this trace's spans; nil when spans are off or the trace
	// id is not a W3C id.
	exporter *exporter
	// meter takes the metrics of the calls this trace makes.
	meter *meter
}

type traceKey struct{}

var idPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

// NewTraceID returns a W3C trace id: 16 random bytes, hex encoded.
func NewTraceID() string {
	return randomHex(16)
}

// NewSpanID returns a W3C span id: 8 random bytes, hex encoded.
func NewSpanID() string {
	return randomHex(8)
}

func randomHex(n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		return ""
	}
	return hex.EncodeToString(b)
}

// WithTrace stores t on ctx. Later logs and MarkLongProcess see the same value.
func WithTrace(ctx context.Context, t *Trace) context.Context {
	if t == nil {
		return ctx
	}
	return context.WithValue(ctx, traceKey{}, t)
}

// FromContext returns the trace stored by Middleware or WithTrace.
func FromContext(ctx context.Context) (*Trace, bool) {
	t, ok := ctx.Value(traceKey{}).(*Trace)
	return t, ok && t != nil
}

// SetFeature names the feature when the caller did not send x-feature.
func SetFeature(ctx context.Context, feature string) {
	t, ok := FromContext(ctx)
	if ok && t.Feature == "" {
		t.Feature = feature
	}
}

// MarkLongProcess marks the current trace and writes the event the agent
// watches for. It does nothing when ctx has no trace.
func MarkLongProcess(ctx context.Context, log *Logger) {
	t, ok := FromContext(ctx)
	if !ok {
		return
	}
	t.LongProcess = true
	if log == nil {
		return
	}
	log.Log(ctx, Event{
		Level:     "info",
		Message:   "trace marked as long process",
		EventName: EventTraceLongProcess,
		Attrs: map[string]any{
			AttrTraceDisposition: DispositionLongProcess,
		},
	})
}

// PropagationHeaders returns the headers an outgoing call needs to join this
// trace: x-trace-id and x-feature, and traceparent naming the current span as
// the parent. Transport sets them for you, with a client span.
func PropagationHeaders(ctx context.Context) http.Header {
	h := make(http.Header)
	t, ok := FromContext(ctx)
	if !ok {
		return h
	}
	h.Set(TraceIDHeader, t.TraceID)
	if t.Feature != "" {
		h.Set(FeatureHeader, t.Feature)
	}
	if validTraceID(t.TraceID) {
		h.Set(TraceparentHeader, formatTraceparent(t.TraceID, currentSpanID(ctx, t)))
	}
	return h
}

func acceptID(v string) string {
	if idPattern.MatchString(v) {
		return v
	}
	return ""
}
