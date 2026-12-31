package main

import (
	"bytes"
	"encoding/json"
	"strconv"
	"strings"

	nteedb "github.com/nickooan/ntee-db/nteedb-core"
)

// jsonOptions mirrors nteedb.Options for the JSON passed across the FFI boundary,
// plus a declarative jsonPath per index (since function extractors can't cross
// the boundary).
type jsonOptions struct {
	Dir            string      `json:"dir"`
	BlobThreshold  int         `json:"blobThreshold"`
	SyncEveryWrite bool        `json:"syncEveryWrite"`
	HintEveryN     int         `json:"hintEveryN"`
	Indexes        []jsonIndex `json:"indexes"`
}

type jsonIndex struct {
	Name        string `json:"name"`
	Kind        string `json:"kind"`        // "string" | "number"
	JSONPath    string `json:"jsonPath"`    // optional dotted path into a JSON value
	MaxPerValue int    `json:"maxPerValue"` // cap on records per distinct value; 0 = unlimited
}

// parseOptions builds nteedb.Options from the dir + an options JSON string.
func parseOptions(dir, optsJSON string) (nteedb.Options, error) {
	opts := nteedb.Options{Dir: dir}
	if optsJSON == "" {
		return opts, nil
	}
	var jo jsonOptions
	if err := json.Unmarshal([]byte(optsJSON), &jo); err != nil {
		return opts, err
	}
	if jo.Dir != "" {
		opts.Dir = jo.Dir
	}
	opts.BlobThreshold = jo.BlobThreshold
	opts.SyncEveryWrite = jo.SyncEveryWrite
	opts.HintEveryN = jo.HintEveryN
	for _, ji := range jo.Indexes {
		kind := nteedb.KindString
		if ji.Kind == "number" {
			kind = nteedb.KindNumber
		}
		def := nteedb.IndexDef{Name: ji.Name, Kind: kind, MaxPerValue: ji.MaxPerValue}
		if ji.JSONPath != "" {
			def.Extract = jsonPathExtractor(ji.JSONPath, kind)
		}
		opts.Indexes = append(opts.Indexes, def)
	}
	return opts, nil
}

// jsonPathExtractor returns an IndexDef.Extract that walks the raw JSON bytes
// along a dotted field path without unmarshaling the entire document into
// maps, returning the value typed per the index kind. Objects only: the path
// cannot traverse arrays (an array element ends the walk).
func jsonPathExtractor(path string, kind nteedb.ValueKind) func(string, []byte) (any, bool) {
	parts := strings.Split(path, ".")
	return func(_ string, value []byte) (any, bool) {
		raw, ok := findJSONPath(value, parts)
		if !ok {
			return nil, false
		}
		if kind == nteedb.KindNumber {
			if len(raw) == 0 || (raw[0] != '-' && (raw[0] < '0' || raw[0] > '9')) {
				return nil, false
			}
			f, err := strconv.ParseFloat(string(raw), 64)
			return f, err == nil
		}
		if len(raw) < 2 || raw[0] != '"' {
			return nil, false
		}
		inner := raw[1 : len(raw)-1]
		if bytes.IndexByte(inner, '\\') < 0 {
			return string(inner), true
		}
		var s string
		if err := json.Unmarshal(raw, &s); err != nil {
			return nil, false
		}
		return s, true
	}
}

func findJSONPath(b []byte, segs []string) ([]byte, bool) {
	cur := b
	last := len(segs) - 1
	for depth, want := range segs {
		val, ok := findJSONObjectField(cur, want, depth == last)
		if !ok {
			return nil, false
		}
		if depth == last {
			return val, true
		}
		cur = val
	}
	return nil, false
}

func skipJSONWS(b []byte, i int) int {
	for i < len(b) {
		switch b[i] {
		case ' ', '\t', '\r', '\n':
			i++
		default:
			return i
		}
	}
	return i
}

func scanJSONStringEnd(b []byte, start int) (end int, hasEsc bool, ok bool) {
	for i := start + 1; i < len(b); i++ {
		c := b[i]
		if c == '"' {
			return i, hasEsc, true
		}
		if c == '\\' {
			hasEsc = true
			i++
			if i >= len(b) {
				return 0, true, false
			}
			continue
		}
		if c < 0x20 {
			return 0, hasEsc, false
		}
	}
	return 0, hasEsc, false
}

func skipJSONToken(b []byte, i int) (int, bool) {
	i = skipJSONWS(b, i)
	n := len(b)
	if i >= n {
		return 0, false
	}
	switch b[i] {
	case '"':
		end, _, ok := scanJSONStringEnd(b, i)
		if !ok {
			return 0, false
		}
		return end + 1, true
	case '{', '[':
		open, closeCh := b[i], byte('}')
		if open == '[' {
			closeCh = ']'
		}
		depth := 1
		i++
		for i < n && depth > 0 {
			switch b[i] {
			case '"':
				end, _, ok := scanJSONStringEnd(b, i)
				if !ok {
					return 0, false
				}
				i = end + 1
			case open:
				depth++
				i++
			case closeCh:
				depth--
				i++
			default:
				i++
			}
		}
		if depth != 0 {
			return 0, false
		}
		return i, true
	case 't':
		if i+4 <= n && string(b[i:i+4]) == "true" {
			return i + 4, true
		}
		return 0, false
	case 'f':
		if i+5 <= n && string(b[i:i+5]) == "false" {
			return i + 5, true
		}
		return 0, false
	case 'n':
		if i+4 <= n && string(b[i:i+4]) == "null" {
			return i + 4, true
		}
		return 0, false
	default:
		start := i
		if b[i] == '-' {
			i++
		}
		for i < n && b[i] >= '0' && b[i] <= '9' {
			i++
		}
		if i < n && b[i] == '.' {
			i++
			for i < n && b[i] >= '0' && b[i] <= '9' {
				i++
			}
		}
		if i < n && (b[i] == 'e' || b[i] == 'E') {
			i++
			if i < n && (b[i] == '+' || b[i] == '-') {
				i++
			}
			for i < n && b[i] >= '0' && b[i] <= '9' {
				i++
			}
		}
		if i == start {
			return 0, false
		}
		return i, true
	}
}

func findJSONObjectField(b []byte, want string, leaf bool) ([]byte, bool) {
	i := skipJSONWS(b, 0)
	n := len(b)
	if i >= n || b[i] != '{' {
		return nil, false
	}
	i = skipJSONWS(b, i+1)
	if i < n && b[i] == '}' {
		return nil, false
	}
	for i < n {
		if b[i] != '"' {
			return nil, false
		}
		kEnd, kEsc, ok := scanJSONStringEnd(b, i)
		if !ok {
			return nil, false
		}
		var match bool
		if !kEsc {
			match = string(b[i+1:kEnd]) == want
		} else {
			var k string
			if json.Unmarshal(b[i:kEnd+1], &k) == nil && k == want {
				match = true
			}
		}
		i = skipJSONWS(b, kEnd+1)
		if i >= n || b[i] != ':' {
			return nil, false
		}
		valStart := skipJSONWS(b, i+1)
		if match && !leaf {
			return b[valStart:], true
		}
		valEnd, ok := skipJSONToken(b, valStart)
		if !ok {
			return nil, false
		}
		if match {
			return b[valStart:valEnd], true
		}
		i = skipJSONWS(b, valEnd)
		if i >= n {
			return nil, false
		}
		if b[i] == ',' {
			i = skipJSONWS(b, i+1)
			continue
		}
		if b[i] == '}' {
			return nil, false
		}
		return nil, false
	}
	return nil, false
}
