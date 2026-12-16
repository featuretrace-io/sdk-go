package sdk

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Metrics. Instruments are made once, usually as package variables, and
// recorded on a request's context, which gives each value its feature and an
// example trace:
//
//	var orders = sdk.NewCounter("orders.placed", sdk.Unit("{order}"))
//
//	orders.Add(ctx, 1, sdk.Labels{"plan": "pro"})
//
// They are sent as OTLP metrics to the FeatureTrace Agent, with those the SDK
// measures itself: HTTP requests handled and made, and the Go runtime. Metrics
// are never sampled.

// Labels are a value's dimensions. Each distinct set is a series: use values
// from a short list (a plan, a status), never ids.
type Labels map[string]any

const (
	defaultMetricInterval = 15 * time.Second
	// maxInstrumentSeries is OpenTelemetry's limit per instrument. Values of
	// further label sets are added up under otel.metric.overflow.
	maxInstrumentSeries = 2000
	overflowAttr        = "otel.metric.overflow"
	seriesExemplars     = 5
)

// secondsBounds are OpenTelemetry's bounds for HTTP durations, in seconds.
var secondsBounds = []float64{0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1, 2.5, 5, 7.5, 10}

// defaultBounds are OpenTelemetry's bounds for a histogram that names none.
var defaultBounds = []float64{0, 5, 10, 25, 50, 75, 100, 250, 500, 750, 1000, 2500, 5000, 7500, 10000}

// Option describes an instrument.
type Option func(*instrument)

// Unit of the values, as OpenTelemetry writes it: "s", "ms", "By", "{order}".
func Unit(unit string) Option { return func(i *instrument) { i.unit = unit } }

// Description says what the instrument measures, for the people who read it.
func Description(text string) Option { return func(i *instrument) { i.description = text } }

// Buckets sets a histogram's upper bounds. Choose them around the values that
// matter: percentiles are read from them.
func Buckets(bounds ...float64) Option {
	return func(i *instrument) {
		i.bounds = append([]float64(nil), bounds...)
		sort.Float64s(i.bounds)
	}
}

// Counter counts things that only add up: orders placed, bytes sent.
type Counter struct{ i *instrument }

// NewCounter returns the counter of that name.
func NewCounter(name string, opts ...Option) *Counter {
	return &Counter{defaultMeter.instrument(name, kindCounter, opts)}
}

// Add counts n more. A negative n is ignored.
func (c *Counter) Add(ctx context.Context, n float64, labels Labels) {
	if n >= 0 {
		c.i.record(ctx, n, labels)
	}
}

// UpDownCounter follows a level by its changes: jobs running, items queued.
type UpDownCounter struct{ i *instrument }

// NewUpDownCounter returns the up-down counter of that name.
func NewUpDownCounter(name string, opts ...Option) *UpDownCounter {
	return &UpDownCounter{defaultMeter.instrument(name, kindUpDown, opts)}
}

// Add moves the level by n, up or down.
func (c *UpDownCounter) Add(ctx context.Context, n float64, labels Labels) {
	c.i.record(ctx, n, labels)
}

// Gauge is a level that is known as a whole: a temperature, a queue's length.
type Gauge struct{ i *instrument }

// NewGauge returns the gauge of that name.
func NewGauge(name string, opts ...Option) *Gauge {
	return &Gauge{defaultMeter.instrument(name, kindGauge, opts)}
}

// Set says what the level is now.
func (g *Gauge) Set(ctx context.Context, v float64, labels Labels) { g.i.record(ctx, v, labels) }

// NewGaugeFunc is a gauge read when metrics are sent. read must be quick and
// safe to call from another goroutine.
func NewGaugeFunc(name string, read func() float64, opts ...Option) {
	defaultMeter.observe(name, kindGauge, func(set func(float64, Labels)) { set(read(), nil) }, opts...)
}

// Histogram measures how values are spread: durations, sizes, amounts.
type Histogram struct{ i *instrument }

// NewHistogram returns the histogram of that name. Set Buckets for values that
// are not milliseconds up to 10 seconds.
func NewHistogram(name string, opts ...Option) *Histogram {
	return &Histogram{defaultMeter.instrument(name, kindHistogram, opts)}
}

// Record adds one observation.
func (h *Histogram) Record(ctx context.Context, v float64, labels Labels) { h.i.record(ctx, v, labels) }

// ── Aggregation ─────────────────────────────────────────────────────

type metricKind int

const (
	kindCounter metricKind = iota
	kindUpDown
	kindGauge
	kindHistogram
)

type instrument struct {
	meter             *meter
	name              string
	kind              metricKind
	unit, description string
	bounds            []float64

	mu     sync.Mutex
	series map[string]*series
}

// series is the running total of one label set.
type series struct {
	attrs     []otlpKV
	value     float64
	count     uint64
	buckets   []uint64
	exemplars []otlpExemplar // since the last export
	next      int            // the exemplar a counter replaces
}

func (i *instrument) record(ctx context.Context, v float64, labels Labels) {
	if i == nil || i.meter.isOff() || math.IsNaN(v) || math.IsInf(v, 0) {
		return
	}
	feature, traceID, spanID := "", "", ""
	if t, ok := FromContext(ctx); ok {
		feature = t.Feature
		if validTraceID(t.TraceID) {
			traceID, spanID = t.TraceID, currentSpanID(ctx, t)
		}
	}
	attrs := attributesOf(labels, feature)
	i.mu.Lock()
	defer i.mu.Unlock()
	s := i.get(attrs)
	switch i.kind {
	case kindGauge:
		s.value = v
		return
	case kindHistogram:
		if s.buckets == nil {
			s.buckets = make([]uint64, len(i.bounds)+1)
		}
		s.buckets[sort.SearchFloat64s(i.bounds, v)]++
		s.count++
	}
	s.value += v
	if traceID != "" && i.kind != kindUpDown {
		s.exemplar(otlpExemplar{TraceID: traceID, SpanID: spanID, TimeUnixNano: nanos(time.Now()), AsDouble: v}, i.kind == kindHistogram)
	}
}

// get is the series of the attributes. Called under the lock.
func (i *instrument) get(attrs []otlpKV) *series {
	key := attrsKey(attrs)
	s := i.series[key]
	if s == nil && len(i.series) >= maxInstrumentSeries {
		attrs = []otlpKV{kv(overflowAttr, "true")}
		key = attrsKey(attrs)
		s = i.series[key]
	}
	if s == nil {
		s = &series{attrs: attrs}
		i.series[key] = s
	}
	return s
}

// exemplar keeps a few traces per export: a histogram's largest values, a
// counter's latest.
func (s *series) exemplar(e otlpExemplar, largest bool) {
	if len(s.exemplars) < seriesExemplars {
		s.exemplars = append(s.exemplars, e)
		return
	}
	at := s.next % seriesExemplars
	if largest {
		for j := range s.exemplars {
			if s.exemplars[j].AsDouble < s.exemplars[at].AsDouble {
				at = j
			}
		}
		if s.exemplars[at].AsDouble >= e.AsDouble {
			return
		}
	}
	s.exemplars[at] = e
	s.next++
}

func attributesOf(labels Labels, feature string) []otlpKV {
	attrs := make([]otlpKV, 0, len(labels)+1)
	for k, v := range labels {
		if k != "" && v != nil && (k != AttrFeature || feature == "") {
			attrs = append(attrs, kv(k, stringify(v)))
		}
	}
	if feature != "" {
		attrs = append(attrs, kv(AttrFeature, feature))
	}
	sort.Slice(attrs, func(a, b int) bool { return attrs[a].Key < attrs[b].Key })
	return attrs
}

func attrsKey(attrs []otlpKV) string {
	var b strings.Builder
	for _, a := range attrs {
		b.WriteString(a.Key)
		b.WriteByte(0)
		b.WriteString(a.Value.StringValue)
		b.WriteByte(0)
	}
	return b.String()
}

// ── Meter ───────────────────────────────────────────────────────────

// meter holds a process's instruments and sends them. The first NewLogger
// starts it, or turns it off when there is no agent to send to; what was
// recorded before is kept until then.
type meter struct {
	start time.Time

	mu        sync.Mutex
	off       bool
	started   bool
	byName    map[string]*instrument
	order     []*instrument
	observers []func()
	http      *httpMetrics

	url, service, instance string
	client                 *http.Client
	failing                bool
	done, stopped          chan struct{}
	once                   sync.Once
}

var defaultMeter = newMeter()

func newMeter() *meter {
	return &meter{start: time.Now(), byName: map[string]*instrument{}, instance: instanceID(),
		client: &http.Client{Timeout: 5 * time.Second}, done: make(chan struct{}), stopped: make(chan struct{})}
}

// instanceID names this process among the replicas of its service.
func instanceID() string {
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = NewSpanID()
	}
	return fmt.Sprintf("%s:%d", host, os.Getpid())
}

func (m *meter) instrument(name string, kind metricKind, opts []Option) *instrument {
	m.mu.Lock()
	defer m.mu.Unlock()
	key := fmt.Sprintf("%d/%s", kind, name)
	if i := m.byName[key]; i != nil {
		return i
	}
	i := &instrument{meter: m, name: name, kind: kind, series: map[string]*series{}}
	for _, opt := range opts {
		opt(i)
	}
	if kind == kindHistogram && i.bounds == nil {
		i.bounds = defaultBounds
	}
	m.byName[key] = i
	m.order = append(m.order, i)
	return i
}

// observe registers an instrument that is read at each export. Counters
// give their running total.
func (m *meter) observe(name string, kind metricKind, read func(set func(float64, Labels)), opts ...Option) {
	i := m.instrument(name, kind, opts)
	m.mu.Lock()
	defer m.mu.Unlock()
	m.observers = append(m.observers, func() {
		read(func(v float64, labels Labels) {
			if math.IsNaN(v) || math.IsInf(v, 0) {
				return
			}
			i.mu.Lock()
			defer i.mu.Unlock()
			i.get(attributesOf(labels, "")).value = v
		})
	})
}

func (m *meter) isOff() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.off
}

// begin starts sending to url, or turns the meter off without one. Only the
// first call counts; it answers whether this was it.
func (m *meter) begin(url, service string) bool {
	m.mu.Lock()
	if m.started || m.off {
		m.mu.Unlock()
		return false
	}
	if url == "" {
		m.off = true
		for _, i := range m.order {
			i.mu.Lock()
			i.series = map[string]*series{}
			i.mu.Unlock()
		}
		m.mu.Unlock()
		return false
	}
	m.started, m.url, m.service = true, url, service
	m.mu.Unlock()
	m.observeRuntime()
	go m.run(metricInterval())
	return true
}

func (m *meter) run(every time.Duration) {
	defer close(m.stopped)
	tick := time.NewTicker(every)
	defer tick.Stop()
	for {
		select {
		case <-tick.C:
			m.export()
		case <-m.done:
			m.export()
			return
		}
	}
}

func (m *meter) shutdown(ctx context.Context) error {
	m.once.Do(func() { close(m.done) })
	select {
	case <-m.stopped:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// export sends every series' running total. A failed export loses nothing:
// the next one carries the same totals, grown. It is said once.
func (m *meter) export() {
	body, err := json.Marshal(m.collect(time.Now()))
	if err == nil {
		err = m.post(body)
	}
	if err != nil && !m.failing {
		fmt.Fprintf(os.Stderr, "featuretrace sdk: metrics not sent to %s, trying again at each interval: %v\n", m.url, err)
	} else if err == nil && m.failing {
		fmt.Fprintf(os.Stderr, "featuretrace sdk: metrics are sent again\n")
	}
	m.failing = err != nil
}

func (m *meter) post(body []byte) error {
	res, err := m.client.Post(m.url, "application/json", bytes.NewReader(body))
	if err != nil {
		return err
	}
	res.Body.Close()
	if res.StatusCode >= 300 {
		return fmt.Errorf("status %d", res.StatusCode)
	}
	return nil
}

// metricsEndpoint reads the standard OpenTelemetry variables, as
// tracesEndpoint does: OTEL_EXPORTER_OTLP_METRICS_ENDPOINT, or
// OTEL_EXPORTER_OTLP_ENDPOINT plus /v1/metrics. OTEL_METRICS_EXPORTER=none
// turns metrics off.
func metricsEndpoint() string {
	if strings.EqualFold(os.Getenv("OTEL_SDK_DISABLED"), "true") || os.Getenv("OTEL_METRICS_EXPORTER") == "none" {
		return ""
	}
	if v := strings.TrimSpace(os.Getenv("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT")); v != "" {
		return v
	}
	if v := strings.TrimSpace(os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT")); v != "" {
		return strings.TrimRight(v, "/") + "/v1/metrics"
	}
	return ""
}

// metricInterval is OTEL_METRIC_EXPORT_INTERVAL in milliseconds, or 15 s: the
// agent's own interval. OpenTelemetry's default is 60 s.
func metricInterval() time.Duration {
	if ms, err := strconv.Atoi(os.Getenv("OTEL_METRIC_EXPORT_INTERVAL")); err == nil && ms > 0 {
		return max(time.Duration(ms)*time.Millisecond, 100*time.Millisecond)
	}
	return defaultMetricInterval
}

// ── OTLP/JSON ───────────────────────────────────────────────────────

type otlpExemplar struct {
	TraceID      string  `json:"traceId"`
	SpanID       string  `json:"spanId"`
	TimeUnixNano string  `json:"timeUnixNano"`
	AsDouble     float64 `json:"asDouble"`
}

type otlpNumber struct {
	Attributes        []otlpKV       `json:"attributes,omitempty"`
	StartTimeUnixNano string         `json:"startTimeUnixNano,omitempty"`
	TimeUnixNano      string         `json:"timeUnixNano"`
	AsDouble          float64        `json:"asDouble"`
	Exemplars         []otlpExemplar `json:"exemplars,omitempty"`
}

type otlpHistogramPoint struct {
	Attributes        []otlpKV       `json:"attributes,omitempty"`
	StartTimeUnixNano string         `json:"startTimeUnixNano"`
	TimeUnixNano      string         `json:"timeUnixNano"`
	Count             string         `json:"count"`
	Sum               float64        `json:"sum"`
	BucketCounts      []string       `json:"bucketCounts"`
	ExplicitBounds    []float64      `json:"explicitBounds"`
	Exemplars         []otlpExemplar `json:"exemplars,omitempty"`
}

// temporalityCumulative: values are totals since the start, OTLP's default.
const temporalityCumulative = 2

func (m *meter) collect(now time.Time) map[string]any {
	m.mu.Lock()
	observers, instruments := m.observers, m.order
	m.mu.Unlock()
	for _, read := range observers {
		read()
	}
	start, at := nanos(m.start), nanos(now)
	metrics := []any{}
	for _, i := range instruments {
		if data := i.collect(start, at); data != nil {
			metrics = append(metrics, data)
		}
	}
	return map[string]any{
		"resourceMetrics": []any{map[string]any{
			"resource": map[string]any{"attributes": []otlpKV{
				kv("service.name", m.service), kv("service.instance.id", m.instance),
			}},
			"scopeMetrics": []any{map[string]any{
				"scope":   map[string]string{"name": "featuretrace.io/sdk", "version": Version},
				"metrics": metrics,
			}},
		}},
	}
}

func (i *instrument) collect(start, at string) map[string]any {
	i.mu.Lock()
	defer i.mu.Unlock()
	if len(i.series) == 0 {
		return nil
	}
	out := map[string]any{"name": i.name, "unit": i.unit, "description": i.description}
	if i.kind == kindHistogram {
		points := make([]otlpHistogramPoint, 0, len(i.series))
		for _, s := range i.series {
			counts := make([]string, len(s.buckets))
			for b, c := range s.buckets {
				counts[b] = strconv.FormatUint(c, 10)
			}
			points = append(points, otlpHistogramPoint{Attributes: s.attrs, StartTimeUnixNano: start, TimeUnixNano: at,
				Count: strconv.FormatUint(s.count, 10), Sum: s.value, BucketCounts: counts, ExplicitBounds: i.bounds, Exemplars: s.exemplars})
			s.exemplars = nil
		}
		out["histogram"] = map[string]any{"aggregationTemporality": temporalityCumulative, "dataPoints": points}
		return out
	}
	points := make([]otlpNumber, 0, len(i.series))
	for _, s := range i.series {
		p := otlpNumber{Attributes: s.attrs, TimeUnixNano: at, AsDouble: s.value, Exemplars: s.exemplars}
		if i.kind != kindGauge {
			p.StartTimeUnixNano = start
		}
		points = append(points, p)
		s.exemplars = nil
	}
	if i.kind == kindGauge {
		out["gauge"] = map[string]any{"dataPoints": points}
	} else {
		out["sum"] = map[string]any{"aggregationTemporality": temporalityCumulative, "isMonotonic": i.kind == kindCounter, "dataPoints": points}
	}
	return out
}

func nanos(t time.Time) string { return strconv.FormatInt(t.UnixNano(), 10) }
