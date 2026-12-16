package sdk

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// metricSink is a fake agent that keeps the last metrics posted.
type metricSink struct {
	mu       sync.Mutex
	status   int
	posts    int
	resource string
	points   map[string]sentPoint // "name label=value" → point
	types    map[string]string    // name → counter, updown, gauge, histogram
}

type sentPoint struct {
	Attributes []otlpKV       `json:"attributes"`
	Start      string         `json:"startTimeUnixNano"`
	Value      float64        `json:"asDouble"`
	Count      string         `json:"count"`
	Sum        float64        `json:"sum"`
	Buckets    []string       `json:"bucketCounts"`
	Bounds     []float64      `json:"explicitBounds"`
	Exemplars  []otlpExemplar `json:"exemplars"`
}

func (s *metricSink) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.posts++
	if s.status != 0 {
		w.WriteHeader(s.status)
		return
	}
	type data struct {
		Temporality int         `json:"aggregationTemporality"`
		Monotonic   bool        `json:"isMonotonic"`
		Points      []sentPoint `json:"dataPoints"`
	}
	var req struct {
		ResourceMetrics []struct {
			Resource struct {
				Attributes []otlpKV `json:"attributes"`
			} `json:"resource"`
			ScopeMetrics []struct {
				Metrics []struct {
					Name      string `json:"name"`
					Sum       *data  `json:"sum"`
					Gauge     *data  `json:"gauge"`
					Histogram *data  `json:"histogram"`
				} `json:"metrics"`
			} `json:"scopeMetrics"`
		} `json:"resourceMetrics"`
	}
	body, _ := io.ReadAll(r.Body)
	if err := json.Unmarshal(body, &req); err != nil || r.URL.Path != "/v1/metrics" {
		http.Error(w, "bad", http.StatusBadRequest)
		return
	}
	s.points, s.types = map[string]sentPoint{}, map[string]string{}
	for _, rm := range req.ResourceMetrics {
		s.resource = keyOf("", rm.Resource.Attributes)
		for _, m := range rm.ScopeMetrics[0].Metrics {
			d, kind := m.Gauge, "gauge"
			if m.Histogram != nil {
				d, kind = m.Histogram, "histogram"
			} else if m.Sum != nil {
				if d, kind = m.Sum, "updown"; d.Monotonic {
					kind = "counter"
				}
			}
			if kind != "gauge" && d.Temporality != temporalityCumulative {
				kind += " without totals"
			}
			s.types[m.Name] = kind
			for _, p := range d.Points {
				s.points[keyOf(m.Name, p.Attributes)] = p
			}
		}
	}
}

func keyOf(name string, attrs []otlpKV) string {
	for _, a := range attrs {
		name += " " + a.Key + "=" + a.Value.StringValue
	}
	return name
}

// startMeter is a logger whose metrics go to sink when the test asks.
func startMeter(t *testing.T, sink *metricSink) (*Logger, func()) {
	t.Helper()
	srv := httptest.NewServer(sink)
	t.Cleanup(srv.Close)
	m := newMeter()
	m.url, m.service, m.started = srv.URL+"/v1/metrics", "orders-api", true
	return &Logger{service: "orders-api", out: io.Discard, meter: m}, m.export
}

func (m *meter) counter(name string) *Counter { return &Counter{m.instrument(name, kindCounter, nil)} }

func TestMetricsCarryFeatureAndTrace(t *testing.T) {
	sink := &metricSink{}
	l, export := startMeter(t, sink)
	orders := l.meter.counter("orders.placed")
	amount := &Histogram{l.meter.instrument("orders.amount", kindHistogram, []Option{Unit("USD"), Buckets(100, 10)})}
	queue := &UpDownCounter{l.meter.instrument("queue.depth", kindUpDown, nil)}
	temp := &Gauge{l.meter.instrument("temperature", kindGauge, nil)}

	tr := &Trace{TraceID: strings.Repeat("ab", 16), SpanID: strings.Repeat("cd", 8), Feature: "checkout"}
	ctx := WithTrace(context.Background(), tr)
	orders.Add(ctx, 1, Labels{"plan": "pro"})
	orders.Add(ctx, 2, Labels{"plan": "pro"})
	orders.Add(ctx, -5, Labels{"plan": "pro"}) // a counter never goes down
	orders.Add(context.Background(), 1, nil)
	for _, v := range []float64{5, 10, 50, 1000} {
		amount.Record(ctx, v, nil)
	}
	queue.Add(ctx, 3, nil)
	queue.Add(ctx, -1, nil)
	temp.Set(context.Background(), 20, nil)
	temp.Set(context.Background(), 21, nil)
	export()

	p := sink.points["orders.placed featuretrace.feature=checkout plan=pro"]
	if p.Value != 3 || p.Start == "" || len(p.Exemplars) != 2 || p.Exemplars[0].TraceID != tr.TraceID || p.Exemplars[0].SpanID != tr.SpanID {
		t.Errorf("counter %+v in %v", p, sink.points)
	}
	if got := sink.points["orders.placed"]; got.Value != 1 || len(got.Exemplars) != 0 {
		t.Errorf("counter outside a request %+v", got)
	}
	// A bound is the top of its bucket: 10 is in the first.
	if h := sink.points["orders.amount featuretrace.feature=checkout"]; fmt.Sprintf("%v %v %s %v", h.Buckets, h.Bounds, h.Count, h.Sum) != "[2 1 1] [10 100] 4 1065" {
		t.Errorf("histogram %+v", h)
	}
	if sink.points["queue.depth featuretrace.feature=checkout"].Value != 2 || sink.points["temperature"].Value != 21 {
		t.Errorf("levels in %v", sink.points)
	}
	if want := "map[orders.amount:histogram orders.placed:counter queue.depth:updown temperature:gauge]"; fmt.Sprint(sink.types) != want {
		t.Errorf("types %v", sink.types)
	}
	if !strings.Contains(sink.resource, "service.name=orders-api service.instance.id=") {
		t.Errorf("resource %q", sink.resource)
	}

	// Totals go on; examples are only those since the last export.
	orders.Add(ctx, 1, Labels{"plan": "pro"})
	export()
	if p := sink.points["orders.placed featuretrace.feature=checkout plan=pro"]; p.Value != 4 || len(p.Exemplars) != 1 {
		t.Errorf("second export %+v", p)
	}
}

func TestHTTPMetrics(t *testing.T) {
	sink := &metricSink{}
	l, export := startMeter(t, sink)
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusTeapot) }))
	defer other.Close()

	mux := http.NewServeMux()
	client := &http.Client{Transport: Transport(nil)}
	mux.Handle("POST /orders/{id}", Feature("checkout", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		req, _ := http.NewRequestWithContext(r.Context(), "GET", other.URL, nil)
		if res, err := client.Do(req); err == nil {
			res.Body.Close()
		}
		w.WriteHeader(http.StatusInternalServerError)
	})))
	mux.HandleFunc("POST /panic", func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) })
	mux.HandleFunc("GET /health", func(http.ResponseWriter, *http.Request) {})
	srv := httptest.NewServer(l.Middleware(mux))
	defer srv.Close()
	for _, target := range []string{"POST /orders/1", "POST /orders/2", "GET /health", "POST /panic", "BREW /orders/3"} {
		method, path, _ := strings.Cut(target, " ")
		req, _ := http.NewRequest(method, srv.URL+path, nil)
		if res, err := http.DefaultClient.Do(req); err == nil {
			res.Body.Close()
		}
	}
	export()

	server := map[string]string{}
	for k, p := range sink.points {
		if strings.HasPrefix(k, "http.server.request.duration") {
			server[strings.TrimPrefix(k, "http.server.request.duration ")] = p.Count
		}
	}
	// One series for both ids, none for the health check, and a made-up
	// method makes no series of its own.
	want := map[string]string{
		"error.type=500 featuretrace.feature=checkout http.request.method=POST http.response.status_code=500 http.route=/orders/{id} url.scheme=http": "2",
		"error.type=500 http.request.method=POST http.response.status_code=500 http.route=/panic url.scheme=http":                                     "1",
		"http.request.method=_OTHER http.response.status_code=405 url.scheme=http":                                                                    "1",
	}
	if fmt.Sprint(server) != fmt.Sprint(want) {
		t.Errorf("server\n got %v\nwant %v", server, want)
	}
	calls := 0
	for k, p := range sink.points {
		if strings.HasPrefix(k, "http.client.request.duration") && strings.Contains(k, "http.response.status_code=418") && p.Count == "2" {
			calls++
		}
		if strings.HasPrefix(k, "http.server.active_requests") && p.Value != 0 {
			t.Errorf("%s = %v after every request ended", k, p.Value)
		}
	}
	if calls != 1 {
		t.Errorf("client calls missing in %v", sink.points)
	}
}

func TestMetricSeriesAreBounded(t *testing.T) {
	sink := &metricSink{}
	l, export := startMeter(t, sink)
	c := l.meter.counter("logins")
	for i := range maxInstrumentSeries + 50 {
		c.Add(context.Background(), 1, Labels{"user": i})
	}
	export()
	if len(sink.points) != maxInstrumentSeries+1 || sink.points["logins "+overflowAttr+"=true"].Value != 50 {
		t.Errorf("%d series, overflow %v", len(sink.points), sink.points["logins "+overflowAttr+"=true"].Value)
	}
}

// An agent that is down costs nothing: totals arrive with the next export.
func TestFailedExportLosesNothing(t *testing.T) {
	sink := &metricSink{status: http.StatusServiceUnavailable}
	l, export := startMeter(t, sink)
	c := l.meter.counter("orders.placed")
	c.Add(context.Background(), 2, nil)
	export()
	c.Add(context.Background(), 3, nil)
	sink.status = 0
	export()
	if got := sink.points["orders.placed"].Value; got != 5 {
		t.Errorf("total %v, want 5", got)
	}
}

func TestMeterLifecycle(t *testing.T) {
	sink := &metricSink{}
	srv := httptest.NewServer(sink)
	defer srv.Close()
	t.Setenv("OTEL_METRIC_EXPORT_INTERVAL", "3600000")
	m := newMeter()
	early := m.counter("early")
	early.Add(context.Background(), 1, nil) // before there is a logger
	if !m.begin(srv.URL+"/v1/metrics", "a") || m.begin(srv.URL, "b") {
		t.Fatal("only the first logger starts the meter")
	}
	l := &Logger{meter: m, ownsMeter: true, out: io.Discard}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := l.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if sink.points["early"].Value != 1 {
		t.Errorf("the last export has %v", sink.points)
	}
	for _, name := range []string{"go.goroutine.count", "go.memory.allocated", "process.uptime"} {
		if sink.points[name].Value <= 0 {
			t.Errorf("%s = %v", name, sink.points[name].Value)
		}
	}

	off := newMeter()
	c := off.counter("x")
	c.Add(context.Background(), 1, nil)
	off.begin("", "a")
	c.Add(context.Background(), 1, nil)
	if len(c.i.series) != 0 {
		t.Error("with nowhere to send to, nothing is held")
	}
}

func TestMetricsEndpoint(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://agent:4318/")
	if got := metricsEndpoint(); got != "http://agent:4318/v1/metrics" {
		t.Error(got)
	}
	t.Setenv("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", "http://other/m")
	if got := metricsEndpoint(); got != "http://other/m" {
		t.Error(got)
	}
	t.Setenv("OTEL_METRICS_EXPORTER", "none")
	if got := metricsEndpoint(); got != "" {
		t.Error(got)
	}
}
