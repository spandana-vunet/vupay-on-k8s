package transform

import (
	"encoding/json"
	"fmt"
	"strings"
)

// TransformLog handles messages from the "rum-logs-input" topic.
// Rules:
//   - Rename "timestamp" → "@timestamp"
//   - Group logs_attributes_* → logs_attributes{}
//   - Group resource_attributes_* → resource_attributes{}
//   - Keep message as text
func TransformLog(raw []byte) (map[string]interface{}, error) {
	var doc map[string]interface{}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, fmt.Errorf("log: json unmarshal: %w", err)
	}

	// 1. timestamp → @timestamp
	renameKey(doc, "timestamp", "@timestamp")

	// 2. Group logs_attributes_* and resource_attributes_*
	groupPrefix(doc, "logs_attributes_", "logs_attributes")
	groupPrefix(doc, "resource_attributes_", "resource_attributes")

	return doc, nil
}

// groupPrefix collects all keys with a given prefix, places their values into
// a nested map under destKey, and removes the original flat keys.
func groupPrefix(doc map[string]interface{}, prefix, destKey string) {
	grouped := make(map[string]interface{})

	// Collect keys first to avoid modifying map while iterating.
	var toDelete []string
	for k, v := range doc {
		if strings.HasPrefix(k, prefix) {
			shortKey := strings.TrimPrefix(k, prefix)
			grouped[shortKey] = v
			toDelete = append(toDelete, k)
		}
	}

	for _, k := range toDelete {
		delete(doc, k)
	}

	if len(grouped) > 0 {
		// Merge with existing destKey map if present.
		if existing, ok := doc[destKey].(map[string]interface{}); ok {
			for k, v := range grouped {
				existing[k] = v
			}
		} else {
			doc[destKey] = grouped
		}
	}
}
