package sdk

import (
	"context"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"time"
)

// SpanKind is the OpenTelemetry span kind, numbered as OTLP numbers it.
type SpanKind int

const (
	SpanKindInternal SpanKind = 1
	SpanKindServer   SpanKind = 2
	SpanKindClient   SpanKind = 3
)

// TraceparentHeader is the W3C trace context header. It carries the trace id
// and the caller's span id, so the next service's span becomes its child.
const TraceparentHeader = "traceparent"

// Span is one timed operation of a trace: a request handled (server), a call
// made (client), or a step inside either (internal). End sends it to the
// FeatureTrace Agent over OTLP. A Span is safe for concurrent use.
type Span struct {
	TraceID      string
	SpanID       string
	ParentSpanID string
	Name         string
	Kind         SpanKind
	Start        time.Time

	mu            sync.Mutex
	end           time.Time
	attrs         map[string]string
	statusError   bool
	statusMessage string
	ended         bool
	trace         *Trace
}

// SetAttr sets an attribute. Non-string values are JSON-encoded, like log
// attributes.
func (s *Span) SetAttr(key string, value any) {
	if s == nil || value == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.attrs == nil {
		s.attrs = map[string]string{}
	}
	s.attrs[key] = stringify(value)
}

// SetError marks the span failed. The agent keeps traces with error spans
// when its policy keeps errors.
func (s *Span) SetError(message string) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.statusError = true
	s.statusMessage = message
}

// End records the end time and hands the span to the exporter. A second End
// does nothing.
func (s *Span) End() {
	if s == nil {
		return
	}
	s.mu.Lock()
	if s.ended {
		s.mu.Unlock()
		return
	}
	s.ended = true
	s.end = time.Now()
	t := s.trace
	s.mu.Unlock()
	if t != nil && t.Feature != "" {
		s.SetAttr(AttrFeature, t.Feature)
	}
	if t != nil && t.exporter != nil {
		t.exporter.add(s)
	}
}

type spanKey struct{}

// SpanFromContext returns the span that is current on ctx: the one started
// last by StartSpan, or the request's server span.
func SpanFromContext(ctx context.Context) (*Span, bool) {
	s, ok := ctx.Value(spanKey{}).(*Span)
	return s, ok && s != nil
}

func withSpan(ctx context.Context, s *Span) context.Context {
	return context.WithValue(ctx, spanKey{}, s)
}

// StartSpan starts a child of the current span, on the request's trace.
// Call End on it when the work is done. Outside a request it returns a span
// that is never exported.
func StartSpan(ctx context.Context, name string) (context.Context, *Span) {
	return startSpan(ctx, name, SpanKindInternal)
}

func startSpan(ctx context.Context, name string, kind SpanKind) (context.Context, *Span) {
	t, _ := FromContext(ctx)
	s := &Span{SpanID: NewSpanID(), Name: name, Kind: kind, Start: time.Now(), trace: t}
	if t != nil {
		s.TraceID = t.TraceID
		s.ParentSpanID = t.SpanID
	}
	if parent, ok := SpanFromContext(ctx); ok {
		s.ParentSpanID = parent.SpanID
	}
	return withSpan(ctx, s), s
}

// currentSpanID is the span id log lines carry: the current span's, else the
// request's.
func currentSpanID(ctx context.Context, t *Trace) string {
	if s, ok := SpanFromContext(ctx); ok {
		return s.SpanID
	}
	return t.SpanID
}

var (
	hexTraceID = regexp.MustCompile(`^[0-9a-f]{32}$`)
	hexSpanID  = regexp.MustCompile(`^[0-9a-f]{16}$`)
)

// validTraceID reports whether id is a W3C trace id (32 hex, not all zero).
// Only those can travel on spans; other ids still work for logs.
func validTraceID(id string) bool {
	return hexTraceID.MatchString(id) && id != strings.Repeat("0", 32)
}

// parseTraceparent reads "00-<trace id>-<parent span id>-<flags>".
func parseTraceparent(v string) (traceID, parentSpanID string, ok bool) {
	parts := strings.Split(strings.TrimSpace(strings.ToLower(v)), "-")
	if len(parts) < 4 || len(parts[0]) != 2 || parts[0] == "ff" {
		return "", "", false
	}
	if !validTraceID(parts[1]) || !hexSpanID.MatchString(parts[2]) || parts[2] == strings.Repeat("0", 16) {
		return "", "", false
	}
	return parts[1], parts[2], true
}

func formatTraceparent(traceID, spanID string) string {
	return fmt.Sprintf("00-%s-%s-01", traceID, spanID)
}
