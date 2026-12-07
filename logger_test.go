package sdk

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"
)

func TestLogCarriesTraceAndFeature(t *testing.T) {
	var buf bytes.Buffer
	log := &Logger{service: "audit-api", out: &buf}
	ctx := WithTrace(context.Background(), &Trace{
		TraceID: "abc123",
		SpanID:  "span1",
		Feature: "create-user",
	})

	log.Info(ctx, "audit recorded", map[string]any{"user_id": "u1"})

	var line map[string]any
	if err := json.Unmarshal(buf.Bytes(), &line); err != nil {
		t.Fatal(err)
	}
	if line["body"] != "audit recorded" || line["level"] != "info" || line["severity_number"] != float64(9) {
		t.Fatalf("record = %+v", line)
	}
	if line["trace_id"] != "abc123" || line["span_id"] != "span1" || line["trace_flags"] != float64(1) {
		t.Fatalf("trace fields = %+v", line)
	}
	attrs := line["attributes"].(map[string]any)
	if attrs["featuretrace.feature"] != "create-user" || attrs["user_id"] != "u1" {
		t.Fatalf("attrs = %+v", attrs)
	}
	resource := line["resource"].(map[string]any)
	if resource["service.name"] != "audit-api" {
		t.Fatalf("resource = %+v", resource)
	}
}

func TestMarkLongProcessEmitsDisposition(t *testing.T) {
	var buf bytes.Buffer
	log := &Logger{service: "audit-api", out: &buf}
	ctx := WithTrace(context.Background(), &Trace{TraceID: "t", SpanID: "s"})

	MarkLongProcess(ctx, log)

	var line map[string]any
	if err := json.Unmarshal(buf.Bytes(), &line); err != nil {
		t.Fatal(err)
	}
	if line["event_name"] != EventTraceLongProcess {
		t.Fatalf("event = %v", line["event_name"])
	}
	attrs := line["attributes"].(map[string]any)
	if attrs[AttrTraceDisposition] != DispositionLongProcess {
		t.Fatalf("attrs = %+v", attrs)
	}
	tr, _ := FromContext(ctx)
	if !tr.LongProcess {
		t.Fatal("trace was not marked long")
	}
}
