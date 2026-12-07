package sdk

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestMiddlewareJoinsCallerTraceAndLogsFailure(t *testing.T) {
	var buf bytes.Buffer
	log := &Logger{service: "audit-api", out: &buf}
	handler := log.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tr, ok := FromContext(r.Context())
		if !ok || tr.TraceID != "caller-trace" || tr.Feature != "create-user" {
			t.Fatalf("trace = %+v ok=%t", tr, ok)
		}
		http.Error(w, "nope", http.StatusInternalServerError)
	}))

	req := httptest.NewRequest(http.MethodPost, "/audits", nil)
	req.Header.Set(TraceIDHeader, "caller-trace")
	req.Header.Set(FeatureHeader, "create-user")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Header().Get(TraceIDHeader) != "caller-trace" {
		t.Fatalf("response trace %s", rec.Header().Get(TraceIDHeader))
	}
	var line map[string]any
	if err := json.Unmarshal(buf.Bytes(), &line); err != nil {
		t.Fatal(err)
	}
	if line["level"] != "error" || line["event_name"] != EventTraceFinished {
		t.Fatalf("line = %+v", line)
	}
	attrs := line["attributes"].(map[string]any)
	if attrs[AttrTraceOutcome] != OutcomeFailure || attrs["http.response.status_code"] != "500" {
		t.Fatalf("attrs = %+v", attrs)
	}
}

func TestFeatureDoesNotOverrideCaller(t *testing.T) {
	log := &Logger{service: "audit-api", out: &bytes.Buffer{}}
	var got string
	handler := log.Middleware(Feature("record-audit", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tr, _ := FromContext(r.Context())
		got = tr.Feature
		w.WriteHeader(http.StatusCreated)
	})))

	req := httptest.NewRequest(http.MethodPost, "/audits", nil)
	req.Header.Set(FeatureHeader, "create-user")
	handler.ServeHTTP(httptest.NewRecorder(), req)
	if got != "create-user" {
		t.Fatalf("feature = %s", got)
	}
}

func TestHealthIsNotLogged(t *testing.T) {
	var buf bytes.Buffer
	log := &Logger{service: "audit-api", out: &buf}
	handler := log.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/health", nil))
	if buf.Len() != 0 {
		t.Fatalf("health wrote a log: %s", buf.String())
	}
}

func TestPropagationHeaders(t *testing.T) {
	ctx := WithTrace(context.Background(), &Trace{TraceID: "t1", Feature: "create-user"})
	h := PropagationHeaders(ctx)
	if h.Get(TraceIDHeader) != "t1" || h.Get(FeatureHeader) != "create-user" {
		t.Fatalf("headers = %v", h)
	}
}
