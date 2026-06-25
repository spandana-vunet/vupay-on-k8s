package transform_test

import (
	"encoding/json"
	"testing"

	"github.com/vunet/rum-es-ingestor/internal/transform"
)

func TestTransformTrace_RenamesTimestamp(t *testing.T) {
	raw := `{"timestamp":"2024-01-01T00:00:00Z","name":"test-span"}`
	doc, err := transform.TransformTrace([]byte(raw))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if _, ok := doc["@timestamp"]; !ok {
		t.Error("expected @timestamp key to be present")
	}
	if _, ok := doc["timestamp"]; ok {
		t.Error("expected 'timestamp' key to be removed")
	}
}

func TestTransformTrace_LiftGeoFields(t *testing.T) {
	raw := `{
		"timestamp":"2024-01-01T00:00:00Z",
		"attributes": {
			"geo.location.lat": 12.97,
			"geo.location.lon": 77.59,
			"service.name": "frontend"
		}
	}`
	doc, err := transform.TransformTrace([]byte(raw))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	geo, ok := doc["geo"].(map[string]interface{})
	if !ok {
		t.Fatal("expected 'geo' key in doc")
	}
	loc, ok := geo["location"].(map[string]interface{})
	if !ok {
		t.Fatal("expected 'geo.location' map")
	}
	if loc["lat"] != 12.97 {
		t.Errorf("expected lat=12.97, got %v", loc["lat"])
	}
	if loc["lon"] != 77.59 {
		t.Errorf("expected lon=77.59, got %v", loc["lon"])
	}

	// geo fields should be removed from attributes
	attrs, _ := doc["attributes"].(map[string]interface{})
	if _, ok := attrs["geo.location.lat"]; ok {
		t.Error("geo.location.lat should be removed from attributes")
	}
}

func TestTransformTrace_CastDurationNano(t *testing.T) {
	raw := `{"timestamp":"2024-01-01T00:00:00Z","durationNano":123456789}`
	doc, err := transform.TransformTrace([]byte(raw))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	dn := doc["durationNano"]
	if _, ok := dn.(int64); !ok {
		t.Errorf("expected durationNano to be int64, got %T", dn)
	}
}

func TestTransformTrace_CastIsRootSpan(t *testing.T) {
	raw := `{"timestamp":"2024-01-01T00:00:00Z","is_root_span":"true"}`
	doc, err := transform.TransformTrace([]byte(raw))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	irs, ok := doc["is_root_span"].(bool)
	if !ok || !irs {
		t.Errorf("expected is_root_span to be true bool, got %v (%T)", doc["is_root_span"], doc["is_root_span"])
	}
}

func TestTransformLog_RenamesTimestampAndGroupsAttributes(t *testing.T) {
	raw := `{
		"timestamp":"2024-01-01T00:00:00Z",
		"message":"log line",
		"logs_attributes_level":"error",
		"logs_attributes_service":"frontend",
		"resource_attributes_host":"vm-001"
	}`
	doc, err := transform.TransformLog([]byte(raw))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if _, ok := doc["@timestamp"]; !ok {
		t.Error("expected @timestamp")
	}
	if _, ok := doc["timestamp"]; ok {
		t.Error("timestamp should be removed")
	}

	la, ok := doc["logs_attributes"].(map[string]interface{})
	if !ok {
		t.Fatal("expected logs_attributes map")
	}
	if la["level"] != "error" {
		t.Errorf("expected level=error, got %v", la["level"])
	}

	ra, ok := doc["resource_attributes"].(map[string]interface{})
	if !ok {
		t.Fatal("expected resource_attributes map")
	}
	if ra["host"] != "vm-001" {
		t.Errorf("expected host=vm-001, got %v", ra["host"])
	}
}

func TestTransformSession_KeepsMessageRaw(t *testing.T) {
	inner := `{"events":[{"type":2,"data":{}}]}`
	input := map[string]interface{}{
		"timestamp": "2024-01-01T00:00:00Z",
		"message":   inner,
	}
	rawBytes, _ := json.Marshal(input)

	doc, err := transform.TransformSession(rawBytes)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	msg, ok := doc["message"].(string)
	if !ok {
		t.Fatalf("expected message to be a string, got %T", doc["message"])
	}
	if msg != inner {
		t.Errorf("expected raw message string, got %q", msg)
	}
}

func TestTransform_Dispatcher(t *testing.T) {
	raw := `{"timestamp":"2024-01-01T00:00:00Z"}`

	doc, err := transform.Transform("vunet-rum-traces-input", 1, 100, []byte(raw))
	if err != nil {
		t.Fatalf("vunet-rum-traces-input: %v", err)
	}
	if doc["topic"] != "vunet-rum-traces-input" || doc["partition"] != 1 || doc["offset"] != int64(100) {
		t.Errorf("metadata not injected correctly: %v", doc)
	}

	_, err = transform.Transform("rum-logs-input", 0, 0, []byte(raw))
	if err != nil {
		t.Errorf("rum-logs-input: %v", err)
	}
	_, err = transform.Transform("session-replay-input", 0, 0, []byte(raw))
	if err != nil {
		t.Errorf("session-replay-input: %v", err)
	}
	_, err = transform.Transform("unknown-topic", 0, 0, []byte(raw))
	if err == nil {
		t.Error("expected error for unknown topic")
	}
}
