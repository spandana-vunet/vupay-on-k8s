package transform

import (
	"encoding/json"
	"fmt"
)

// TransformTrace handles messages from the "vunet-rum-traces-input" topic.
// Rules:
//   - Rename "timestamp" → "@timestamp"
//   - Lift geo fields from attributes["geo.location.lat/lon"] to top-level geo.location.*
//   - Cast durationNano to int64, is_root_span to bool
func TransformTrace(raw []byte) (map[string]interface{}, error) {
	var doc map[string]interface{}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, fmt.Errorf("trace: json unmarshal: %w", err)
	}

	// 1. timestamp → @timestamp
	renameKey(doc, "timestamp", "@timestamp")

	// 2. Lift geo fields from attributes
	if attrs, ok := doc["attributes"].(map[string]interface{}); ok {
		if lat, ok := attrs["geo.location.lat"]; ok {
			setNested(doc, "geo", "location", "lat", lat)
			delete(attrs, "geo.location.lat")
		}
		if lon, ok := attrs["geo.location.lon"]; ok {
			setNested(doc, "geo", "location", "lon", lon)
			delete(attrs, "geo.location.lon")
		}
	}

	// 3. Ensure durationNano is int64
	if v, ok := doc["durationNano"]; ok {
		doc["durationNano"] = toInt64(v)
	}

	// 4. Ensure is_root_span is bool
	if v, ok := doc["is_root_span"]; ok {
		doc["is_root_span"] = toBool(v)
	}

	return doc, nil
}

// setNested sets doc[topKey][midKey][leafKey] = val, creating intermediate maps as needed.
func setNested(doc map[string]interface{}, topKey, midKey, leafKey string, val interface{}) {
	top, ok := doc[topKey].(map[string]interface{})
	if !ok {
		top = make(map[string]interface{})
		doc[topKey] = top
	}
	mid, ok := top[midKey].(map[string]interface{})
	if !ok {
		mid = make(map[string]interface{})
		top[midKey] = mid
	}
	mid[leafKey] = val
}

func toInt64(v interface{}) interface{} {
	switch n := v.(type) {
	case float64:
		return int64(n)
	case json.Number:
		i, err := n.Int64()
		if err == nil {
			return i
		}
	}
	return v
}

func toBool(v interface{}) interface{} {
	switch b := v.(type) {
	case bool:
		return b
	case string:
		return b == "true" || b == "1"
	case float64:
		return b != 0
	}
	return v
}
