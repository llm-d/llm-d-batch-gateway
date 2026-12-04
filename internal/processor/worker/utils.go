/*
Copyright 2026 The llm-d Authors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package worker

import (
	"bytes"
	"encoding/json"
	"strconv"
)

// jsonStringPrefix reports whether a raw JSON string decodes to a value with prefix.
func jsonStringPrefix(data []byte, prefix string) bool {
	if len(data) < 2 || data[0] != '"' {
		return false
	}
	i := 1
	for j := 0; j < len(prefix); j++ {
		decoded, width, ok := decodeJSONStringByte(data[i:])
		if !ok || decoded != prefix[j] {
			return false
		}
		i += width
	}
	return true
}

// decodeJSONStringByte decodes one ASCII byte from a raw JSON string token.
func decodeJSONStringByte(data []byte) (byte, int, bool) {
	if len(data) == 0 || data[0] == '"' {
		return 0, 0, false
	}
	if data[0] != '\\' {
		return data[0], 1, true
	}
	if len(data) < 2 {
		return 0, 0, false
	}
	switch data[1] {
	case '"', '\\', '/':
		return data[1], 2, true
	case 'b':
		return '\b', 2, true
	case 'f':
		return '\f', 2, true
	case 'n':
		return '\n', 2, true
	case 'r':
		return '\r', 2, true
	case 't':
		return '\t', 2, true
	case 'u':
		if len(data) < 6 {
			return 0, 0, false
		}
		value, err := strconv.ParseUint(string(data[2:6]), 16, 32)
		if err != nil || value > 127 {
			return 0, 0, false
		}
		return byte(value), 6, true
	default:
		return 0, 0, false
	}
}

// jsonStringState reports whether raw JSON is a string and whether it is empty.
func jsonStringState(raw json.RawMessage) (isString, isEmpty bool) {
	raw = bytes.TrimSpace(raw)
	isString = len(raw) > 0 && raw[0] == '"'
	isEmpty = len(raw) == 2 && raw[0] == '"' && raw[1] == '"'
	return isString, isEmpty
}
