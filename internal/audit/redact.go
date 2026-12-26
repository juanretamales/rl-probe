package audit

import (
	"encoding/json"
	"strings"
)

var sensitiveKeys = []string{
	"authorization",
	"password",
	"secret",
	"token",
	"private_key",
	"connection_string",
	"cookie",
}

const redactedValue = "***REDACTED***"

// RedactHeaders returns a new map of headers with sensitive values redacted
func RedactHeaders(headers map[string][]string) map[string][]string {
	redacted := make(map[string][]string)
	
	for k, v := range headers {
		lowerKey := strings.ToLower(k)
		isSensitive := false
		
		for _, sk := range sensitiveKeys {
			if strings.Contains(lowerKey, sk) {
				isSensitive = true
				break
			}
		}

		if isSensitive {
			redacted[k] = []string{redactedValue}
		} else {
			// Copy the slice to avoid mutating the original
			newV := make([]string, len(v))
			copy(newV, v)
			redacted[k] = newV
		}
	}

	return redacted
}

// RedactJSON parses a JSON payload, redacts sensitive keys, and returns the modified JSON
func RedactJSON(body []byte) []byte {
	if len(body) == 0 {
		return body
	}

	var parsed map[string]any
	if err := json.Unmarshal(body, &parsed); err != nil {
		// If it's not valid JSON object, return as is (could be improved to handle arrays)
		return body
	}

	redactMap(parsed)

	redactedBody, _ := json.Marshal(parsed)
	return redactedBody
}

func redactMap(m map[string]any) {
	for k, v := range m {
		lowerKey := strings.ToLower(k)
		isSensitive := false
		
		for _, sk := range sensitiveKeys {
			if strings.Contains(lowerKey, sk) {
				isSensitive = true
				break
			}
		}

		if isSensitive {
			m[k] = redactedValue
		} else if subMap, ok := v.(map[string]any); ok {
			redactMap(subMap)
		} else if subSlice, ok := v.([]any); ok {
			for _, item := range subSlice {
				if itemMap, ok := item.(map[string]any); ok {
					redactMap(itemMap)
				}
			}
		}
	}
}
