package transform

import (
	"encoding/json"
	"fmt"
)

// TransformSession handles messages from the "session-replay-input" topic.
// Rules:
//   - Rename "timestamp" → "@timestamp"
//   - Group attributes_* → attributes{}
//   - Keep "message" field raw (do NOT parse inner JSON)
func TransformSession(raw []byte) (map[string]interface{}, error) {
	var doc map[string]interface{}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, fmt.Errorf("session: json unmarshal: %w", err)
	}

	// 1. timestamp → @timestamp
	renameKey(doc, "timestamp", "@timestamp")

	// 2. Save "message" before grouping (must remain as-is)
	msgVal, hasMsg := doc["message"]

	// 3. Group attributes_* (any flat attributes prefixed with "attributes_")
	groupPrefix(doc, "attributes_", "attributes")

	// 4. Also group logs_attributes_* and resource_attributes_* if present
	groupPrefix(doc, "logs_attributes_", "logs_attributes")
	groupPrefix(doc, "resource_attributes_", "resource_attributes")

	// 5. Restore message (groupPrefix should not touch it, but be defensive)
	if hasMsg {
		switch v := msgVal.(type) {
		case string:
			doc["message"] = v // Keep as raw string
		default:
			// If it somehow got kept as-is, serialize back to string
			b, err := json.Marshal(v)
			if err == nil {
				doc["message"] = string(b)
			}
		}
	}

	return doc, nil
}

// renameKey renames a key in a map if it exists.
// Shared utility for all transformers.
func renameKey(doc map[string]interface{}, from, to string) {
	if v, ok := doc[from]; ok {
		doc[to] = v
		delete(doc, from)
	}
}

// Transform dispatches to the correct transformer based on the Kafka topic name.
// It also enriches the document with Kafka metadata (topic, partition, offset).
func Transform(topic string, partition int, offset int64, raw []byte) (map[string]interface{}, error) {
	var doc map[string]interface{}
	var err error

	switch topic {
	case "vunet-rum-traces-input":
		doc, err = TransformTrace(raw)
	case "rum-logs-input":
		doc, err = TransformLog(raw)
	case "session-replay-input":
		doc, err = TransformSession(raw)
	default:
		return nil, fmt.Errorf("unknown topic: %s", topic)
	}

	if err != nil {
		return nil, err
	}

	// Inject Kafka metadata fields
	doc["topic"] = topic
	doc["partition"] = partition
	doc["offset"] = offset

	return doc, nil
}
