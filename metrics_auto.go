package sdk

import (
	"context"
	"net/http"
	"net/url"
	"runtime"
	"runtime/metrics"
	"time"
)

// What the SDK measures by itself, named as OpenTelemetry's semantic
// conventions name it, so dashboards made for them work.

type httpMetrics struct {
	server, client, active *instrument
}

// httpMetrics are the HTTP instruments of a meter.
func (m *meter) httpInstruments() *httpMetrics {
	m.mu.Lock()
	h := m.http
	m.mu.Unlock()
	if h != nil {
		return h
	}
	h = &httpMetrics{
		server: m.instrument("http.server.request.duration", kindHistogram, []Option{Unit("s"), Buckets(secondsBounds...),
			Description("Duration of HTTP server requests.")}),
		client: m.instrument("http.client.request.duration", kindHistogram, []Option{Unit("s"), Buckets(secondsBounds...),
			Description("Duration of HTTP client requests.")}),
		active: m.instrument("http.server.active_requests", kindUpDown, []Option{Unit("{request}"),
			Description("Number of active HTTP server requests.")}),
	}
	m.mu.Lock()
	m.http = h
	m.mu.Unlock()
	return h
}

// requestStarted counts a request in, and returns what counts it out. The
// route is only known once the request was routed, and the feature once the
// handler named it, so both are read at the end.
func (m *meter) requestStarted(ctx context.Context, r *http.Request) func(route string, status int) {
	if m == nil || m.isOff() {
		return func(string, int) {}
	}
	h := m.httpInstruments()
	start := time.Now()
	method := methodLabel(r.Method)
	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	}
	active := Labels{"http.request.method": method, "url.scheme": scheme}
	// Counted out with the labels it was counted in with: no context, whose
	// feature may change in between.
	h.active.record(context.Background(), 1, active)
	return func(route string, status int) {
		h.active.record(context.Background(), -1, active)
		labels := Labels{"http.request.method": method, "url.scheme": scheme, "http.response.status_code": statusCode(status)}
		if route != "" {
			labels["http.route"] = route
		}
		if status >= 500 {
			labels["error.type"] = statusCode(status)
		}
		h.server.record(ctx, time.Since(start).Seconds(), labels)
	}
}

// callMade measures one outgoing call. status is 0 when no answer came.
func (m *meter) callMade(ctx context.Context, method string, u *url.URL, start time.Time, status int) {
	if m == nil || m.isOff() {
		return
	}
	port := u.Port()
	if port == "" {
		port = map[string]string{"http": "80", "https": "443"}[u.Scheme]
	}
	labels := Labels{"http.request.method": methodLabel(method), "server.address": u.Hostname(), "server.port": port}
	if status > 0 {
		labels["http.response.status_code"] = statusCode(status)
	}
	if status == 0 {
		labels["error.type"] = "connection_error"
	} else if status >= 400 {
		labels["error.type"] = statusCode(status)
	}
	m.httpInstruments().client.record(ctx, time.Since(start).Seconds(), labels)
}

// methodLabel folds methods a client made up, so it cannot make series.
func methodLabel(method string) string {
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut, http.MethodPatch,
		http.MethodDelete, http.MethodConnect, http.MethodOptions, http.MethodTrace:
		return method
	case "":
		return http.MethodGet
	}
	return "_OTHER"
}

// observeRuntime reads the Go runtime and the process at each export.
func (m *meter) observeRuntime() {
	const (
		total    = "/memory/classes/total:bytes"
		released = "/memory/classes/heap/released:bytes"
		stacks   = "/memory/classes/heap/stacks:bytes"
		goal     = "/gc/heap/goal:bytes"
		bytes    = "/gc/heap/allocs:bytes"
		objects  = "/gc/heap/allocs:objects"
		cycles   = "/gc/cycles/total:gc-cycles"
	)
	read := func(names ...string) []float64 {
		samples := make([]metrics.Sample, len(names))
		for i, n := range names {
			samples[i].Name = n
		}
		metrics.Read(samples)
		out := make([]float64, len(names))
		for i, s := range samples {
			if s.Value.Kind() == metrics.KindUint64 {
				out[i] = float64(s.Value.Uint64())
			}
		}
		return out
	}
	one := func(name string) func(func(float64, Labels)) {
		return func(set func(float64, Labels)) { set(read(name)[0], nil) }
	}
	m.observe("go.memory.used", kindUpDown, func(set func(float64, Labels)) {
		v := read(total, released, stacks)
		set(v[2], Labels{"go.memory.type": "stack"})
		set(v[0]-v[1]-v[2], Labels{"go.memory.type": "other"})
	}, Unit("By"), Description("Memory used by the Go runtime."))
	m.observe("go.memory.gc.goal", kindUpDown, one(goal), Unit("By"), Description("Heap size target for the end of the GC cycle."))
	m.observe("go.memory.allocated", kindCounter, one(bytes), Unit("By"), Description("Memory allocated to the heap by the application."))
	m.observe("go.memory.allocations", kindCounter, one(objects), Unit("{allocation}"), Description("Count of allocations to the heap by the application."))
	m.observe("go.memory.gc.cycles", kindCounter, one(cycles), Unit("{gc_cycle}"), Description("Number of completed GC cycles."))
	m.observe("go.goroutine.count", kindUpDown, func(set func(float64, Labels)) { set(float64(runtime.NumGoroutine()), nil) },
		Unit("{goroutine}"), Description("Count of live goroutines."))
	m.observe("go.processor.limit", kindUpDown, func(set func(float64, Labels)) { set(float64(runtime.GOMAXPROCS(0)), nil) },
		Unit("{thread}"), Description("The number of OS threads that can execute user-level Go code simultaneously."))
	if _, _, ok := cpuTime(); ok {
		m.observe("process.cpu.time", kindCounter, func(set func(float64, Labels)) {
			user, system, _ := cpuTime()
			set(user, Labels{"cpu.mode": "user"})
			set(system, Labels{"cpu.mode": "system"})
		}, Unit("s"), Description("Total CPU seconds broken down by different CPU modes."))
	}
	m.observe("process.uptime", kindGauge, func(set func(float64, Labels)) { set(time.Since(m.start).Seconds(), nil) },
		Unit("s"), Description("The time the process has been running."))
}
