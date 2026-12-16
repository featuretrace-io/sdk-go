package sdk

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"strconv"
	"sync"
	"time"
)

// severityNumber is the smallest OpenTelemetry SeverityNumber of each range.
var severityNumber = map[string]int{
	"debug": 5,
	"info":  9,
	"warn":  13,
	"error": 17,
	"fatal": 21,
}

// Event is one log line. Attrs are copied onto the OpenTelemetry attributes
// object. Non-string values are JSON-encoded, which is what the agent stores.
type Event struct {
	Level     string
	Message   string
	EventName string
	Attrs     map[string]any
}

// Logger writes OpenTelemetry log records to stdout, one JSON object per line.
// It also owns the span exporter of the service (see the package comment).
type Logger struct {
	service  string
	out      io.Writer
	exporter *exporter
	// meter takes the HTTP metrics; ownsMeter when Shutdown ends it.
	meter     *meter
	ownsMeter bool

	mu sync.Mutex
}

// NewLogger returns a logger for service. Lines go to stdout. Spans and
// metrics go to OTEL_EXPORTER_OTLP_ENDPOINT when it is set. Metrics are sent
// once per process, under the service of the first logger.
func NewLogger(service string) *Logger {
	l := &Logger{service: service, out: os.Stdout, meter: defaultMeter}
	l.ownsMeter = defaultMeter.begin(metricsEndpoint(), service)
	if url := tracesEndpoint(); url != "" {
		l.exporter = newExporter(url, service)
	}
	return l
}

// Shutdown sends the spans still buffered and the last metrics. Call it
// before the process exits.
func (l *Logger) Shutdown(ctx context.Context) error {
	if l == nil {
		return nil
	}
	var spans, metrics error
	if l.exporter != nil {
		spans = l.exporter.shutdown(ctx)
	}
	if l.ownsMeter {
		metrics = l.meter.shutdown(ctx)
	}
	return errors.Join(spans, metrics)
}

func (l *Logger) Debug(ctx context.Context, message string, attrs map[string]any) {
	l.Log(ctx, Event{Level: "debug", Message: message, Attrs: attrs})
}

func (l *Logger) Info(ctx context.Context, message string, attrs map[string]any) {
	l.Log(ctx, Event{Level: "info", Message: message, Attrs: attrs})
}

func (l *Logger) Warn(ctx context.Context, message string, attrs map[string]any) {
	l.Log(ctx, Event{Level: "warn", Message: message, Attrs: attrs})
}

func (l *Logger) Error(ctx context.Context, message string, attrs map[string]any) {
	l.Log(ctx, Event{Level: "error", Message: message, Attrs: attrs})
}

// Log writes one record. A nil Logger is ignored so callers can pass a missing logger.
func (l *Logger) Log(ctx context.Context, ev Event) {
	if l == nil {
		return
	}
	level := ev.Level
	if _, ok := severityNumber[level]; !ok {
		level = "info"
	}
	body := ev.Message
	if body == "" {
		body = level
	}

	attrs := map[string]string{}
	for k, v := range ev.Attrs {
		if v == nil {
			continue
		}
		attrs[k] = stringify(v)
	}

	now := time.Now().UTC().Format(time.RFC3339Nano)
	line := map[string]any{
		"timestamp":          now,
		"observed_timestamp": now,
		"severity_text":      upperLevel(level),
		"severity_number":    severityNumber[level],
		"body":               body,
		"message":            body,
		"level":              level,
		"attributes":         attrs,
	}
	if l.service != "" {
		line["service"] = l.service
		line["resource"] = map[string]string{"service.name": l.service}
	} else {
		line["resource"] = map[string]string{}
	}
	if ev.EventName != "" {
		line["event_name"] = ev.EventName
	}

	if t, ok := FromContext(ctx); ok {
		if l.service != "" {
			t.Service = l.service
		}
		line["trace_id"] = t.TraceID
		line["span_id"] = currentSpanID(ctx, t)
		line["trace_flags"] = 1
		if t.Feature != "" {
			attrs[AttrFeature] = t.Feature
		}
		if t.LongProcess {
			if _, exists := attrs[AttrTraceDisposition]; !exists {
				attrs[AttrTraceDisposition] = DispositionLongProcess
			}
		}
	}

	buf, err := json.Marshal(line)
	if err != nil {
		return
	}
	buf = append(buf, '\n')

	l.mu.Lock()
	_, _ = l.out.Write(buf)
	l.mu.Unlock()
}

func stringify(v any) string {
	switch t := v.(type) {
	case string:
		return t
	case error:
		return t.Error()
	default:
		b, err := json.Marshal(t)
		if err != nil {
			return ""
		}
		return string(b)
	}
}

func upperLevel(level string) string {
	switch level {
	case "debug":
		return "DEBUG"
	case "info":
		return "INFO"
	case "warn":
		return "WARN"
	case "error":
		return "ERROR"
	case "fatal":
		return "FATAL"
	default:
		return "INFO"
	}
}

// statusCode is a tiny helper used by the HTTP middleware.
func statusCode(n int) string {
	return strconv.Itoa(n)
}
