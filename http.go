package sdk

import (
	"fmt"
	"net/http"
	"strings"
	"time"
)

// Middleware opens a trace for every request and logs its outcome when the
// handler returns. /health is not logged and has no span.
//
// The trace id comes from the caller's traceparent header, else its
// x-trace-id (kept when it looks like an id), else a new one. With spans on,
// each request is one server span named after its route pattern
// ("POST /charges"); its parent is the caller's span from traceparent.
func (l *Logger) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tr := &Trace{
			TraceID: acceptID(r.Header.Get(TraceIDHeader)),
			SpanID:  NewSpanID(),
			Feature: acceptID(r.Header.Get(FeatureHeader)),
			Service: l.service,
			meter:   l.meter,
		}
		if traceID, parent, ok := parseTraceparent(r.Header.Get(TraceparentHeader)); ok {
			tr.TraceID, tr.ParentSpanID = traceID, parent
		}
		if tr.TraceID == "" {
			tr.TraceID = NewTraceID()
		}
		health := r.URL.Path == "/health"
		if l.exporter != nil && !health {
			// Spans need a W3C id: a caller's x-trace-id of another shape
			// still names the logs, but sends no spans.
			if id := strings.ToLower(tr.TraceID); validTraceID(id) {
				tr.TraceID = id
				tr.exporter = l.exporter
			}
		}
		w.Header().Set(TraceIDHeader, tr.TraceID)

		span := &Span{
			TraceID:      tr.TraceID,
			SpanID:       tr.SpanID,
			ParentSpanID: tr.ParentSpanID,
			Name:         r.Method + " " + r.URL.Path,
			Kind:         SpanKindServer,
			Start:        time.Now(),
			trace:        tr,
		}
		ctx := withSpan(WithTrace(r.Context(), tr), span)
		inner := r.WithContext(ctx)
		sw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
		start := time.Now()
		finished := func(string, int) {}
		if !health {
			finished = l.meter.requestStarted(ctx, r)
		}
		served := false
		defer func() {
			if !served { // the handler panicked: net/http closes the connection
				finished(routeOf(inner.Pattern), http.StatusInternalServerError)
			}
		}()
		next.ServeHTTP(sw, inner)
		served = true
		if health {
			return
		}

		status := sw.status
		finished(routeOf(inner.Pattern), status)
		outcome := OutcomeSuccess
		level := "info"
		if status >= 500 {
			outcome = OutcomeFailure
			level = "error"
		} else if status >= 400 {
			outcome = OutcomeFailure
			level = "warn"
		}

		// ServeMux sets the matched pattern on the request it routed.
		if route := routeOf(inner.Pattern); route != "" {
			span.Name = r.Method + " " + route
			span.SetAttr("http.route", route)
		}
		span.SetAttr("http.request.method", r.Method)
		span.SetAttr("url.path", r.URL.Path)
		span.SetAttr("http.response.status_code", statusCode(status))
		if status >= 500 {
			span.SetError(fmt.Sprintf("HTTP %d", status))
		}

		// The finish mark goes out after the span, so the agent, which decides
		// a trace once it has been quiet after this mark, has the span first.
		span.End()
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

// routeOf turns a ServeMux pattern ("POST /reservations/{id}") into a route
// ("/reservations/{id}").
func routeOf(pattern string) string {
	if pattern == "" {
		return ""
	}
	if i := strings.IndexByte(pattern, ' '); i >= 0 {
		pattern = pattern[i+1:]
	}
	if i := strings.IndexByte(pattern, '/'); i > 0 { // a host before the path
		pattern = pattern[i:]
	}
	return pattern
}

// Feature sets the trace feature when the caller did not send one.
// Use it inside Middleware.
func Feature(name string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		SetFeature(r.Context(), name)
		next.ServeHTTP(w, r)
	})
}

// Transport wraps base (http.DefaultTransport when nil) so every call made on
// a request's context joins its trace: a client span around the call, and the
// propagation headers (traceparent, x-trace-id, x-feature) on the request.
//
//	client := &http.Client{Transport: sdk.Transport(nil), Timeout: 5 * time.Second}
//	req, _ := http.NewRequestWithContext(r.Context(), "GET", url, nil)
//	res, err := client.Do(req)
func Transport(base http.RoundTripper) http.RoundTripper {
	if base == nil {
		base = http.DefaultTransport
	}
	return roundTripper{base: base}
}

type roundTripper struct{ base http.RoundTripper }

func (rt roundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	t, ok := FromContext(req.Context())
	if !ok {
		return rt.base.RoundTrip(req)
	}
	start := time.Now()
	ctx, span := startSpan(req.Context(), req.Method+" "+req.URL.Host, SpanKindClient)
	span.SetAttr("http.request.method", req.Method)
	span.SetAttr("server.address", req.URL.Host)
	span.SetAttr("url.full", req.URL.Redacted())

	out := req.Clone(ctx)
	for k, v := range PropagationHeaders(ctx) {
		out.Header[k] = v
	}
	res, err := rt.base.RoundTrip(out)
	if err != nil {
		t.meter.callMade(ctx, req.Method, req.URL, start, 0)
		span.SetError(err.Error())
		span.End()
		return nil, err
	}
	t.meter.callMade(ctx, req.Method, req.URL, start, res.StatusCode)
	span.SetAttr("http.response.status_code", statusCode(res.StatusCode))
	if res.StatusCode >= 500 {
		span.SetError(fmt.Sprintf("HTTP %d", res.StatusCode))
	}
	span.End()
	return res, nil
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
