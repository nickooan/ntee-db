package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	nteedb "github.com/nickooan/ntee-db/nteedb-core"
)

// Schema is the server's startup description of the store — the same shape the
// JS binding takes in NteeDB.open (dir, blobThreshold, syncEveryWrite,
// hintEveryN, indexes with name/kind/jsonPath/maxPerValue).
type Schema struct {
	Dir            string        `json:"dir"`
	BlobThreshold  int           `json:"blobThreshold"`
	SyncEveryWrite bool          `json:"syncEveryWrite"`
	HintEveryN     int           `json:"hintEveryN"`
	Indexes        []SchemaIndex `json:"indexes"`

	// AutoCompact configures the server's background reclamation. Default off
	// (omitted field): compaction happens only via the manual admin commands.
	AutoCompact AutoCompactConfig `json:"autoCompact"`
}

// AutoCompactConfig is schema.json's "autoCompact" value — either a plain
// bool ("autoCompact": true → enabled with all defaults) or an options
// object tuning the policy. Pointer fields distinguish "unset" (server
// default applies) from an explicit zero, so user-set values always win.
type AutoCompactConfig struct {
	Enabled                bool
	IntervalSeconds        *int     // check cadence (default 30)
	MainRatio              *float64 // main-log dead share triggering Compact (default 0.5)
	MainMinBytes           *int64   // main-log size floor (default 1 MiB)
	BlobsRelieve           *bool    // false disables the automatic BlobsRelieve trigger (default true)
	BlobRatio              *float64 // orphaned blob share triggering BlobsRelieve (default 0.5)
	BlobMinRelieveDataSize *int64   // blob size floor (default 64 MiB)
}

func (c *AutoCompactConfig) UnmarshalJSON(data []byte) error {
	var b bool
	if err := json.Unmarshal(data, &b); err == nil {
		*c = AutoCompactConfig{Enabled: b}
		return nil
	}
	var obj struct {
		Enabled                *bool    `json:"enabled"`
		IntervalSeconds        *int     `json:"intervalSeconds"`
		MainRatio              *float64 `json:"mainRatio"`
		MainMinBytes           *int64   `json:"mainMinBytes"`
		BlobsRelieve           *bool    `json:"blobsRelieve"`
		BlobRatio              *float64 `json:"blobRatio"`
		BlobMinRelieveDataSize *int64   `json:"blobMinRelieveDataSize"`
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&obj); err != nil {
		return fmt.Errorf("autoCompact: expected true/false or an options object: %w", err)
	}
	*c = AutoCompactConfig{
		// The object form implies enabled unless "enabled": false is explicit.
		Enabled:                obj.Enabled == nil || *obj.Enabled,
		IntervalSeconds:        obj.IntervalSeconds,
		MainRatio:              obj.MainRatio,
		MainMinBytes:           obj.MainMinBytes,
		BlobsRelieve:           obj.BlobsRelieve,
		BlobRatio:              obj.BlobRatio,
		BlobMinRelieveDataSize: obj.BlobMinRelieveDataSize,
	}
	return nil
}

// apply resolves the user's auto-compact settings onto a server Config:
// explicitly set values win; unset values are left for NewServer's defaults.
func (c AutoCompactConfig) apply(cfg *Config) {
	cfg.AutoCompact = c.Enabled
	cfg.BlobsRelieve = c.Enabled // blob trigger on by default whenever auto-compact is on
	if c.BlobsRelieve != nil {
		cfg.BlobsRelieve = c.Enabled && *c.BlobsRelieve
	}
	if c.IntervalSeconds != nil && *c.IntervalSeconds > 0 {
		cfg.CompactInterval = time.Duration(*c.IntervalSeconds) * time.Second
	}
	if c.MainRatio != nil {
		cfg.MainRatio = *c.MainRatio
	}
	if c.MainMinBytes != nil {
		cfg.MainMinBytes = *c.MainMinBytes
	}
	if c.BlobRatio != nil {
		cfg.BlobRatio = *c.BlobRatio
	}
	if c.BlobMinRelieveDataSize != nil {
		cfg.BlobMinRelieveDataSize = *c.BlobMinRelieveDataSize
	}
}

type SchemaIndex struct {
	Name        string `json:"name"`
	Kind        string `json:"kind"` // "string" | "number"
	JSONPath    string `json:"jsonPath,omitempty"`
	MaxPerValue int    `json:"maxPerValue,omitempty"`
}

func LoadSchema(path string) (*Schema, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read schema: %w", err)
	}
	var s Schema
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&s); err != nil {
		return nil, fmt.Errorf("parse schema %s: %w", path, err)
	}
	for _, ix := range s.Indexes {
		if ix.Name == "" {
			return nil, fmt.Errorf("schema: index with empty name")
		}
		if _, err := parseKind(ix.Kind); err != nil {
			return nil, fmt.Errorf("schema: index %q: %w", ix.Name, err)
		}
	}
	return &s, nil
}

func parseKind(kind string) (nteedb.ValueKind, error) {
	switch kind {
	case "string":
		return nteedb.KindString, nil
	case "number":
		return nteedb.KindNumber, nil
	default:
		return 0, fmt.Errorf("unknown kind %q (expected \"string\" or \"number\")", kind)
	}
}

// Options converts the schema into core Options. jsonPath indexes get an
// Extract func compiled from the dotted path.
func (s *Schema) Options() (nteedb.Options, error) {
	opts := nteedb.Options{
		Dir:            s.Dir,
		BlobThreshold:  s.BlobThreshold,
		SyncEveryWrite: s.SyncEveryWrite,
		HintEveryN:     s.HintEveryN,
	}
	for _, ix := range s.Indexes {
		kind, err := parseKind(ix.Kind)
		if err != nil {
			return opts, err
		}
		def := nteedb.IndexDef{Name: ix.Name, Kind: kind, MaxPerValue: ix.MaxPerValue}
		if ix.JSONPath != "" {
			def.Extract = jsonPathExtract(ix.JSONPath, kind)
		}
		opts.Indexes = append(opts.Indexes, def)
	}
	return opts, nil
}

// Kinds returns name → kind for the declared indexes, used to parse index
// values arriving as protocol text tokens.
func (s *Schema) Kinds() map[string]nteedb.ValueKind {
	m := make(map[string]nteedb.ValueKind, len(s.Indexes))
	for _, ix := range s.Indexes {
		k, _ := parseKind(ix.Kind) // validated at load
		m[ix.Name] = k
	}
	return m
}

// jsonPathExtract compiles a dotted path ("a.b.c") into an IndexDef.Extract:
// walk the raw JSON bytes directly along the path without unmarshaling the
// entire document into maps, and accept only a value matching the declared
// kind — same semantics the JS binding documents for jsonPath.
func jsonPathExtract(path string, kind nteedb.ValueKind) func(key string, value []byte) (any, bool) {
	segs := strings.Split(path, ".")
	return func(_ string, value []byte) (any, bool) {
		raw, ok := findJSONPath(value, segs)
		if !ok {
			return nil, false
		}
		switch kind {
		case nteedb.KindString:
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
		case nteedb.KindNumber:
			if len(raw) == 0 || (raw[0] != '-' && (raw[0] < '0' || raw[0] > '9')) {
				return nil, false
			}
			f, err := strconv.ParseFloat(string(raw), 64)
			if err != nil {
				return nil, false
			}
			return f, true
		}
		return nil, false
	}
}

// findJSONPath walks a JSON object along segs without allocating intermediate
// maps, returning the raw JSON token slice at the target path.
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
			// Intermediate path segment: descend directly into the nested object
			// without scanning to its closing '}' first.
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
