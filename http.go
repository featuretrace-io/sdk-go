package sdk

import (
	"fmt"
	"net/http"
	"time"
)

// Middleware opens a trace for every request and logs its outcome when the
// handler returns. /health is not logged. A caller-supplied x-trace-id and
// x-feature are kept when they look like ids.
func (l *Logger) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tr := &Trace{
			TraceID: acceptID(r.Header.Get(TraceIDHeader)),
			SpanID:  NewSpanID(),
			Feature: acceptID(r.Header.Get(FeatureHeader)),
			Service: l.service,
		}
		if tr.TraceID == "" {
			tr.TraceID = NewTraceID()
		}
		w.Header().Set(TraceIDHeader, tr.TraceID)

		ctx := WithTrace(r.Context(), tr)
		sw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
		start := time.Now()

		next.ServeHTTP(sw, r.WithContext(ctx))

		if r.URL.Path == "/health" {
			return
		}
		status := sw.status
		outcome := OutcomeSuccess
		level := "info"
		if status >= 500 {
			outcome = OutcomeFailure
			level = "error"
		} else if status >= 400 {
			outcome = OutcomeFailure
			level = "warn"
		}
		l.Log(ctx, Event{
			Level:     level,
			Message:   fmt.Sprintf("%s %s %d", r.Method, r.URL.RequestURI(), status),
			EventName: EventTraceFinished,
			Attrs: map[string]any{
				AttrTraceOutcome:            outcome,
				"http.request.method":       r.Method,
				"url.path":                  r.URL.RequestURI(),
				"http.response.status_code": statusCode(status),
				"duration_ms":               fmt.Sprintf("%.1f", float64(time.Since(start).Microseconds())/1000),
			},
		})
	})
}

// Feature sets the trace feature when the caller did not send one.
// Use it inside Middleware.
func Feature(name string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		SetFeature(r.Context(), name)
		next.ServeHTTP(w, r)
	})
}

type statusWriter struct {
	http.ResponseWriter
	status int
	wrote  bool
}

func (s *statusWriter) WriteHeader(code int) {
	if s.wrote {
		return
	}
	s.wrote = true
	s.status = code
	s.ResponseWriter.WriteHeader(code)
}

func (s *statusWriter) Write(b []byte) (int, error) {
	if !s.wrote {
		s.WriteHeader(http.StatusOK)
	}
	return s.ResponseWriter.Write(b)
}
