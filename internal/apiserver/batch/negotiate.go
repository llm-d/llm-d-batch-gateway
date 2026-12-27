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

package batch

import (
	"net/http"
	"strings"
)

type mediaScore struct {
	matched    bool
	intraSpec  int // matchClass*2 + paramBonus (0..5)
	matchClass int // 2: exact, 1: type/*, 0: */*
	q          int // exact milli-units in [0, 1000]
}

func (s *mediaScore) consider(matchClass, paramBonus, q int) {
	intra := matchClass*2 + paramBonus
	if !s.matched || intra > s.intraSpec || (intra == s.intraSpec && q > s.q) {
		*s = mediaScore{matched: true, intraSpec: intra, matchClass: matchClass, q: q}
	}
}

// addVaryAccept idempotently adds Accept to the Vary response header.
func addVaryAccept(h http.Header) {
	for _, raw := range h.Values("Vary") {
		for pos := 0; pos < len(raw); {
			end := len(raw)
			if rel := strings.IndexByte(raw[pos:], ','); rel >= 0 {
				end = pos + rel
			}
			if asciiEqualFold(strings.Trim(raw[pos:end], " \t"), "Accept") {
				return
			}
			pos = end + 1
		}
	}
	h.Add("Vary", "Accept")
}

// wantsHTML reports whether Accept explicitly selects text/html; charset=utf-8
// over application/json per RFC 9110 §12.5.1. Missing Accept, wildcards,
// malformed syntax, non-UTF-8/unknown media parameters, q=0, and equal-q ties
// with application/json return false.
func wantsHTML(r *http.Request) bool {
	vals := r.Header.Values("Accept")
	if len(vals) == 0 {
		return false
	}
	hasHTML := false
	for _, v := range vals {
		for i := 0; i+len("text/html") <= len(v); i++ {
			if asciiEqualFold(v[i:i+len("text/html")], "text/html") {
				hasHTML = true
				break
			}
		}
		if hasHTML {
			break
		}
	}
	if !hasHTML {
		return false
	}
	var htmlScore, jsonScore mediaScore
	for _, v := range vals {
		for pos := 0; pos < len(v); {
			end, ok := nextTokenOutsideQuotes(v, pos, ',')
			if !ok {
				break
			}
			parseAndScoreRange(v[pos:end], &htmlScore, &jsonScore)
			pos = end + 1
		}
	}
	if !htmlScore.matched || htmlScore.matchClass != 2 || htmlScore.q == 0 {
		return false
	}
	return !jsonScore.matched || htmlScore.q > jsonScore.q || (htmlScore.q == jsonScore.q && htmlScore.matchClass > jsonScore.matchClass)
}

func parseAndScoreRange(raw string, htmlScore, jsonScore *mediaScore) {
	raw = strings.Trim(raw, " \t")
	if raw == "" {
		return
	}
	end, ok := nextTokenOutsideQuotes(raw, 0, ';')
	if !ok {
		return
	}
	typ, sub, hasSlash := strings.Cut(strings.Trim(raw[:end], " \t"), "/")
	if !hasSlash || strings.IndexByte(sub, '/') >= 0 || !isValidToken(typ) || !isValidToken(sub) || (typ == "*" && sub != "*") {
		return
	}
	q, seenQ, paramsMatch, paramBonus := 1000, false, true, 0
	for pos := end + 1; pos < len(raw); {
		segEnd, segOK := nextTokenOutsideQuotes(raw, pos, ';')
		if !segOK {
			return
		}
		seg := strings.Trim(raw[pos:segEnd], " \t")
		pos = segEnd + 1
		if seg == "" {
			continue
		}
		// RFC 9110 §5.6.6: no OWS is allowed immediately adjacent to '='.
		name, val, hasEq := strings.Cut(seg, "=")
		if !hasEq || !isValidToken(name) || !isValidParamValue(val) {
			return
		}
		if asciiEqualFold(name, "q") {
			parsedQ, valid := parseQValue(val)
			if seenQ || !valid {
				return
			}
			q, seenQ = parsedQ, true
			continue
		}
		if asciiEqualFold(name, "charset") && paramValueEqualASCIIFold(val, "utf-8") {
			paramBonus = 1
		} else {
			paramsMatch = false
		}
	}
	if !paramsMatch {
		return
	}
	switch {
	case typ == "*" && sub == "*":
		htmlScore.consider(0, 0, q)
		jsonScore.consider(0, 0, q)
	case asciiEqualFold(typ, "text") && sub == "*":
		htmlScore.consider(1, 0, q)
	case asciiEqualFold(typ, "text") && asciiEqualFold(sub, "html"):
		htmlScore.consider(2, paramBonus, q)
	case asciiEqualFold(typ, "application") && sub == "*":
		jsonScore.consider(1, 0, q)
	case asciiEqualFold(typ, "application") && asciiEqualFold(sub, "json"):
		jsonScore.consider(2, 0, q)
	}
}

func nextTokenOutsideQuotes(s string, start int, sep byte) (int, bool) {
	inQuote, escaped := false, false
	for i := start; i < len(s); i++ {
		c := s[i]
		if inQuote {
			switch {
			case escaped:
				escaped = false
			case c == '\\':
				escaped = true
			case c == '"':
				inQuote = false
			}
			continue
		}
		switch c {
		case '"':
			inQuote = true
		case sep:
			return i, true
		}
	}
	return len(s), !inQuote
}

// parseQValue parses RFC 9110 §12.4.2 qvalue into exact milli-units [0, 1000].
func parseQValue(s string) (int, bool) {
	if len(s) == 0 || len(s) > 5 || (s[0] != '0' && s[0] != '1') {
		return 0, false
	}
	if len(s) == 1 {
		return int(s[0]-'0') * 1000, true
	}
	if s[1] != '.' {
		return 0, false
	}
	if s[0] == '1' {
		for i := 2; i < len(s); i++ {
			if s[i] != '0' {
				return 0, false
			}
		}
		return 1000, true
	}
	q, weight := 0, 100
	for i := 2; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return 0, false
		}
		q, weight = q+int(s[i]-'0')*weight, weight/10
	}
	return q, true
}

func isValidParamValue(s string) bool {
	if len(s) < 2 || s[0] != '"' || s[len(s)-1] != '"' {
		return isValidToken(s)
	}
	for i := 1; i < len(s)-1; i++ {
		c := s[i]
		switch c {
		case '\\':
			if i++; i >= len(s)-1 {
				return false
			}
			c = s[i]
		case '"':
			return false
		}
		if c != '\t' && c != ' ' && (c < 0x21 || c == 0x7f) {
			return false
		}
	}
	return true
}

func paramValueEqualASCIIFold(val, target string) bool {
	if len(val) < 2 || val[0] != '"' || val[len(val)-1] != '"' {
		return asciiEqualFold(val, target)
	}
	j := 0
	for i := 1; i < len(val)-1; i++ {
		c := val[i]
		if c == '\\' {
			i++
			c = val[i]
		}
		if j >= len(target) || lowerASCII(c) != lowerASCII(target[j]) {
			return false
		}
		j++
	}
	return j == len(target)
}

func isValidToken(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		isAlphaNum := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
		if !isAlphaNum && strings.IndexByte("!#$%&'*+-.^_`|~", c) < 0 {
			return false
		}
	}
	return true
}

func asciiEqualFold(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := 0; i < len(a); i++ {
		if lowerASCII(a[i]) != lowerASCII(b[i]) {
			return false
		}
	}
	return true
}

func lowerASCII(c byte) byte {
	if c >= 'A' && c <= 'Z' {
		return c + ('a' - 'A')
	}
	return c
}
