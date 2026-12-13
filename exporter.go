package sdk

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Version is reported as the instrumentation scope of exported spans.
const Version = "0.2.0"

const (
	exportInterval = 500 * time.Millisecond
	exportBatch    = 256
	// Spans past this are dropped while the agent is unreachable, so a down
	// agent never grows the service's memory.
	exportBuffer = 4096
)

// exporter sends finished spans to the FeatureTrace Agent as OTLP/HTTP JSON,
// in batches, from one goroutine. Sending never blocks a request.
type exporter struct {
	url     string
	service string
	client  *http.Client

	mu      sync.Mutex
	buf     []*Span
	dropped int
	kick    chan struct{}
	done    chan struct{}
	stopped chan struct{}
	once    sync.Once
}

// tracesEndpoint reads the standard OpenTelemetry variables:
// OTEL_EXPORTER_OTLP_TRACES_ENDPOINT (used as is) or OTEL_EXPORTER_OTLP_ENDPOINT
// (plus /v1/traces). OTEL_SDK_DISABLED=true or OTEL_TRACES_EXPORTER=none turn
// spans off. Empty means off.
func tracesEndpoint() string {
	if strings.EqualFold(os.Getenv("OTEL_SDK_DISABLED"), "true") || os.Getenv("OTEL_TRACES_EXPORTER") == "none" {
		return ""
	}
	if v := strings.TrimSpace(os.Getenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT")); v != "" {
		return v
	}
	if v := strings.TrimSpace(os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT")); v != "" {
		return strings.TrimRight(v, "/") + "/v1/traces"
	}
	return ""
}

func newExporter(url, service string) *exporter {
	e := &exporter{
		url:     url,
		service: service,
		client:  &http.Client{Timeout: 5 * time.Second},
		kick:    make(chan struct{}, 1),
		done:    make(chan struct{}),
		stopped: make(chan struct{}),
	}
	go e.run()
	return e
}

func (e *exporter) add(s *Span) {
	e.mu.Lock()
	if len(e.buf) >= exportBuffer {
		e.dropped++
		e.mu.Unlock()
		return
	}
	e.buf = append(e.buf, s)
	full := len(e.buf) >= exportBatch
	e.mu.Unlock()
	if full {
		select {
		case e.kick <- struct{}{}:
		default:
		}
	}
}

func (e *exporter) run() {
	defer close(e.stopped)
	tick := time.NewTicker(exportInterval)
	defer tick.Stop()
	for {
		select {
		case <-tick.C:
		case <-e.kick:
		case <-e.done:
			e.flush()
			return
		}
		e.flush()
	}
}

// flush sends everything buffered, a batch at a time. A batch the agent
// refuses or cannot take is dropped: spans are telemetry, not data to retry
// forever.
func (e *exporter) flush() {
	for {
		e.mu.Lock()
		n := min(len(e.buf), exportBatch)
		batch := e.buf[:n:n]
		e.buf = e.buf[n:]
		dropped := e.dropped
		e.dropped = 0
		e.mu.Unlock()
		if dropped > 0 {
			fmt.Fprintf(os.Stderr, "featuretrace sdk: %d spans dropped (agent too slow or unreachable)\n", dropped)
		}
		if n == 0 {
			return
		}
		if err := e.send(batch); err != nil {
			fmt.Fprintf(os.Stderr, "featuretrace sdk: %d spans not sent to %s: %v\n", n, e.url, err)
		}
	}
}

func (e *exporter) send(spans []*Span) error {
	body, err := json.Marshal(otlpRequest(e.service, spans))
	if err != nil {
		return err
	}
	req, err := http.NewRequest(http.MethodPost, e.url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := e.client.Do(req)
	if err != nil {
		return err
	}
	res.Body.Close()
	if res.StatusCode >= 300 {
		return fmt.Errorf("status %d", res.StatusCode)
	}
	return nil
}

// shutdown sends what is buffered and stops the goroutine.
func (e *exporter) shutdown(ctx context.Context) error {
	e.once.Do(func() { close(e.done) })
	select {
	case <-e.stopped:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// ── OTLP/JSON ───────────────────────────────────────────────────────
// Ids are hex, as the OTLP/JSON encoding requires; times are strings of
// nanoseconds.

type otlpKV struct {
	Key   string        `json:"key"`
	Value otlpAnyString `json:"value"`
}

type otlpAnyString struct {
	StringValue string `json:"stringValue"`
}

type otlpStatus struct {
	Code    int    `json:"code"`
	Message string `json:"message,omitempty"`
}

type otlpSpan struct {
	TraceID           string     `json:"traceId"`
	SpanID            string     `json:"spanId"`
	ParentSpanID      string     `json:"parentSpanId,omitempty"`
	Name              string     `json:"name"`
	Kind              int        `json:"kind"`
	StartTimeUnixNano string     `json:"startTimeUnixNano"`
	EndTimeUnixNano   string     `json:"endTimeUnixNano"`
	Attributes        []otlpKV   `json:"attributes,omitempty"`
	Status            otlpStatus `json:"status"`
}

func otlpRequest(service string, spans []*Span) map[string]any {
	out := make([]otlpSpan, 0, len(spans))
	for _, s := range spans {
		out = append(out, s.otlp())
	}
	return map[string]any{
		"resourceSpans": []any{map[string]any{
			"resource": map[string]any{"attributes": []otlpKV{kv("service.name", service)}},
			"scopeSpans": []any{map[string]any{
				"scope": map[string]string{"name": "featuretrace.io/sdk", "version": Version},
				"spans": out,
			}},
		}},
	}
}

func (s *Span) otlp() otlpSpan {
	s.mu.Lock()
	defer s.mu.Unlock()
	keys := make([]string, 0, len(s.attrs))
	for k := range s.attrs {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	attrs := make([]otlpKV, 0, len(keys))
	for _, k := range keys {
		attrs = append(attrs, kv(k, s.attrs[k]))
	}
	status := otlpStatus{}
	if s.statusError {
		status = otlpStatus{Code: 2, Message: s.statusMessage}
	}
	return otlpSpan{
		TraceID:           s.TraceID,
		SpanID:            s.SpanID,
		ParentSpanID:      s.ParentSpanID,
		Name:              s.Name,
		Kind:              int(s.Kind),
		StartTimeUnixNano: strconv.FormatInt(s.Start.UnixNano(), 10),
		EndTimeUnixNano:   strconv.FormatInt(s.end.UnixNano(), 10),
		Attributes:        attrs,
		Status:            status,
	}
}

func kv(key, value string) otlpKV {
	return otlpKV{Key: key, Value: otlpAnyString{StringValue: value}}
}
