package sdk

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

// otlpSink is a fake agent: it keeps every span posted to /v1/traces.
type otlpSink struct {
	mu    sync.Mutex
	spans []map[string]any
	types []string
}

func (s *otlpSink) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/v1/metrics" {
		return
	}
	body, _ := io.ReadAll(r.Body)
	var req struct {
		ResourceSpans []struct {
			Resource struct {
				Attributes []map[string]any `json:"attributes"`
			} `json:"resource"`
			ScopeSpans []struct {
				Spans []map[string]any `json:"spans"`
			} `json:"scopeSpans"`
		} `json:"resourceSpans"`
	}
	if r.URL.Path != "/v1/traces" || json.Unmarshal(body, &req) != nil {
		http.Error(w, "bad", http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.types = append(s.types, r.Header.Get("Content-Type"))
	for _, rs := range req.ResourceSpans {
		for _, ss := range rs.ScopeSpans {
			s.spans = append(s.spans, ss.Spans...)
		}
	}
}

func (s *otlpSink) byName() map[string]map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := map[string]map[string]any{}
	for _, sp := range s.spans {
		out[sp["name"].(string)] = sp
	}
	return out
}

func attr(span map[string]any, key string) string {
	for _, a := range span["attributes"].([]any) {
		kv := a.(map[string]any)
		if kv["key"] == key {
			return kv["value"].(map[string]any)["stringValue"].(string)
		}
	}
	return ""
}

// Two services: orders calls payments through Transport. The spans nest
// server → client → server on one trace id, carry the feature, and the log
// lines name the span they were written in.
func TestSpansNestAcrossServices(t *testing.T) {
	sink := &otlpSink{}
	agent := httptest.NewServer(sink)
	defer agent.Close()
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", agent.URL)

	var paymentsLog, ordersLog bytes.Buffer
	payments := NewLogger("payments-api")
	payments.out = &paymentsLog
	pmux := http.NewServeMux()
	pmux.Handle("POST /charges", Feature("charge-card", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		payments.Info(r.Context(), "card authorized", nil)
		w.WriteHeader(http.StatusServiceUnavailable)
	})))
	paymentsSrv := httptest.NewServer(payments.Middleware(pmux))
	defer paymentsSrv.Close()

	orders := NewLogger("orders-api")
	orders.out = &ordersLog
	client := &http.Client{Transport: Transport(nil)}
	omux := http.NewServeMux()
	omux.Handle("POST /orders/{id}", Feature("checkout", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		req, _ := http.NewRequestWithContext(r.Context(), http.MethodPost, paymentsSrv.URL+"/charges", nil)
		res, err := client.Do(req)
		if err != nil {
			t.Error(err)
			return
		}
		res.Body.Close()
		w.WriteHeader(http.StatusBadGateway)
	})))
	ordersSrv := httptest.NewServer(orders.Middleware(omux))
	defer ordersSrv.Close()

	const traceID = "4bf92f3577b34da6a3ce929d0e0e4736"
	req, _ := http.NewRequest(http.MethodPost, ordersSrv.URL+"/orders/42", nil)
	req.Header.Set(TraceIDHeader, traceID)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := orders.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if err := payments.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}

	spans := sink.byName()
	server, downstream := spans["POST /orders/{id}"], spans["POST /charges"]
	if server == nil || downstream == nil {
		t.Fatalf("spans: %v", keys(spans))
	}
	// The client span is named after the host it calls.
	var client1 map[string]any
	for _, sp := range spans {
		if sp["kind"].(float64) == float64(SpanKindClient) {
			client1 = sp
		}
	}
	if client1 == nil {
		t.Fatalf("no client span: %v", keys(spans))
	}
	for _, sp := range []map[string]any{server, client1, downstream} {
		if sp["traceId"] != traceID {
			t.Errorf("%s trace %v", sp["name"], sp["traceId"])
		}
	}
	if server["parentSpanId"] != nil {
		t.Errorf("root span has parent %v", server["parentSpanId"])
	}
	if client1["parentSpanId"] != server["spanId"] || downstream["parentSpanId"] != client1["spanId"] {
		t.Errorf("nesting: server %v, client %v→%v, downstream %v→%v",
			server["spanId"], client1["parentSpanId"], client1["spanId"], downstream["parentSpanId"], downstream["spanId"])
	}
	if attr(server, "http.route") != "/orders/{id}" || attr(server, "http.response.status_code") != "502" {
		t.Errorf("server attrs %v", server["attributes"])
	}
	// The feature travels with x-feature, so payments keeps checkout.
	if attr(server, AttrFeature) != "checkout" || attr(downstream, AttrFeature) != "checkout" {
		t.Errorf("features %q %q", attr(server, AttrFeature), attr(downstream, AttrFeature))
	}
	if st := downstream["status"].(map[string]any); st["code"].(float64) != 2 {
		t.Errorf("503 span status %v", st)
	}
	if st := client1["status"].(map[string]any); st["code"].(float64) != 2 {
		t.Errorf("client span of a 503 status %v", st)
	}

	// Log lines carry their own span: payments' line is in payments' span.
	var line map[string]any
	if err := json.Unmarshal(bytes.SplitN(paymentsLog.Bytes(), []byte("\n"), 2)[0], &line); err != nil {
		t.Fatal(err)
	}
	if line["trace_id"] != traceID || line["span_id"] != downstream["spanId"] {
		t.Errorf("log line %v %v, span %v", line["trace_id"], line["span_id"], downstream["spanId"])
	}
	for _, ct := range sink.types {
		if ct != "application/json" {
			t.Errorf("content type %q", ct)
		}
	}
}

func TestNoEndpointNoSpans(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "")
	if l := NewLogger("x"); l.exporter != nil {
		t.Fatal("exporter without an endpoint")
	}
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://agent:4318/")
	if got := tracesEndpoint(); got != "http://agent:4318/v1/traces" {
		t.Fatalf("endpoint %s", got)
	}
	t.Setenv("OTEL_SDK_DISABLED", "true")
	if got := tracesEndpoint(); got != "" {
		t.Fatalf("disabled endpoint %s", got)
	}
}

// A caller's id that is not a W3C trace id still names the logs; the
// request sends no spans.
func TestNonW3CTraceIDSendsNoSpans(t *testing.T) {
	sink := &otlpSink{}
	agent := httptest.NewServer(sink)
	defer agent.Close()
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", agent.URL)
	l := NewLogger("svc")
	l.out = io.Discard
	h := l.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	req := httptest.NewRequest(http.MethodGet, "/x", nil)
	req.Header.Set(TraceIDHeader, "caller-trace")
	h.ServeHTTP(httptest.NewRecorder(), req)
	_ = l.Shutdown(context.Background())
	if n := len(sink.byName()); n != 0 {
		t.Fatalf("%d spans sent", n)
	}
}

func TestParseTraceparent(t *testing.T) {
	id, parent, ok := parseTraceparent("00-4BF92F3577B34DA6A3CE929D0E0E4736-00f067aa0ba902b7-01")
	if !ok || id != "4bf92f3577b34da6a3ce929d0e0e4736" || parent != "00f067aa0ba902b7" {
		t.Fatalf("%s %s %v", id, parent, ok)
	}
	for _, bad := range []string{
		"", "00-abc-def-01",
		"00-00000000000000000000000000000000-00f067aa0ba902b7-01",
		"00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01",
		"ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
	} {
		if _, _, ok := parseTraceparent(bad); ok {
			t.Errorf("%q accepted", bad)
		}
	}
}

func keys(m map[string]map[string]any) []string {
	out := []string{}
	for k := range m {
		out = append(out, k)
	}
	return out
}
