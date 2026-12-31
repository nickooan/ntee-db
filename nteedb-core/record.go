package nteedb

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"unicode/utf8"
)

// blobRef points at a value stored in a blob side file. Gen selects the file
// generation (0 → "blobs.dat", N → "blobs.N.dat"); Relieve bumps the
// generation when it rewrites the blob file to drop orphans. The ref is
// self-describing so reads never depend on global state, and the main-log
// rename stays the single atomic commit point for a blob rewrite. omitempty
// keeps gen-0 refs byte-identical to the pre-generation format.
type blobRef struct {
	Off  int64 `json:"o"`
	Size int32 `json:"n"`
	Gen  int   `json:"g,omitempty"`
}

// record is one line of the main JSONL log. Exactly one of the following holds:
//
//   - Deleted: a tombstone removing Key.
//   - Blob != nil: the value lives in blobs.dat at the given ref.
//   - otherwise: the inline value (possibly empty) — on disk as EITHER a
//     readable JSON string ("s", valid-UTF-8 values) or base64 ("v", binary).
//
// In memory the canonical form is always Value []byte; Text exists only across
// marshal/unmarshal. The split is decided by utf8.Valid — an exact predicate,
// not a heuristic: a JSON string carries any valid UTF-8 losslessly (escaping
// preserves newlines, quotes, even NUL byte-exactly), and the only bytes it
// CANNOT carry are invalid UTF-8, which is precisely what json.Marshal would
// corrupt (U+FFFD substitution) — so those stay base64. This keeps text
// payloads grep-able in main.jsonl and ~25% smaller.
//
// Version skew: binaries older than the "s" field decode such records as an
// EMPTY value (unknown field ignored) — not corrupted, but invisible.
// Acceptable for a best-effort store; compaction rewrites old "v" text records
// into "s" form as a side effect of its read-transform-write pass.
//
// Counter marks a record written by Incr: its value is the fixed-width
// 20-byte form (sign + 19 zero-padded digits) of an int64, which lets Incr
// overwrite the digits in place at a stable offset. The flag is explicit —
// a user string that merely looks like the format is NOT a counter.
// Version skew: binaries older than the "c" field see a plain 20-char string
// value; their Compact would drop the flag (same posture as the "s" note).
//
// Exp, when non-zero, is the key's expiry as unix milliseconds: past that
// instant the key reads as missing (lazy TTL — see pkGetLive). Version skew:
// binaries older than the "exp" field treat such records as immortal and
// their Compact would drop the stamp (same posture as the "s"/"c" notes).
//
// The JSON keys are kept short ("k","s","v","b","del","c","exp") because every
// record is written to disk; omitempty keeps small records compact.
type record struct {
	Key     string         `json:"k"`
	Text    string         `json:"s,omitempty"` // inline value, valid UTF-8: readable string
	Value   []byte         `json:"v,omitempty"` // inline value, binary: base64 in JSON
	Blob    *blobRef       `json:"b,omitempty"` // set when value is stored as a blob
	Deleted bool           `json:"del,omitempty"`
	IX      map[string]any `json:"ix,omitempty"`  // secondary index values for this key
	Counter bool           `json:"c,omitempty"`   // value is a fixed-width int64 counter (see Incr)
	Exp     int64          `json:"exp,omitempty"` // unix-ms expiry; 0 = no TTL (kept last: layout stays prefix-identical)
}

// isTombstone reports whether the record deletes its key.
func (r record) isTombstone() bool { return r.Deleted }

// marshalRecord encodes a record as a single JSON object with no trailing
// newline. The log layer is responsible for framing (appending "\n").
// Valid-UTF-8 inline values are moved to the readable Text field here (see the
// record doc for why utf8.Valid is exact, not heuristic).
func marshalRecord(r record) ([]byte, error) {
	est := 32 + len(r.Key) + len(r.Value) + len(r.Text)
	return appendRecordJSON(make([]byte, 0, est), r)
}

// appendRecordJSON appends the JSON encoding of r (with no trailing newline)
// directly to dst without encoding/json reflection or intermediate string
// copies of r.Value.
func appendRecordJSON(dst []byte, r record) ([]byte, error) {
	dst = append(dst, `{"k":`...)
	dst = appendJSONString(dst, r.Key)

	if len(r.Value) > 0 {
		saved := dst
		dst = append(dst, `,"s":`...)
		var ok bool
		dst, ok = appendJSONBytesStringChecked(dst, r.Value)
		if !ok {
			dst = append(saved, `,"v":"`...)
			dst = base64.StdEncoding.AppendEncode(dst, r.Value)
			dst = append(dst, '"')
		}
	} else if r.Text != "" {
		dst = append(dst, `,"s":`...)
		dst = appendJSONString(dst, r.Text)
	}

	if r.Blob != nil {
		dst = append(dst, `,"b":{"o":`...)
		dst = strconv.AppendInt(dst, r.Blob.Off, 10)
		dst = append(dst, `,"n":`...)
		dst = strconv.AppendInt(dst, int64(r.Blob.Size), 10)
		if r.Blob.Gen != 0 {
			dst = append(dst, `,"g":`...)
			dst = strconv.AppendInt(dst, int64(r.Blob.Gen), 10)
		}
		dst = append(dst, '}')
	}

	if r.Deleted {
		dst = append(dst, `,"del":true`...)
	}

	if len(r.IX) > 0 {
		var err error
		dst = append(dst, `,"ix":`...)
		dst, err = appendIXJSON(dst, r.IX)
		if err != nil {
			return nil, err
		}
	}

	if r.Counter {
		dst = append(dst, `,"c":true`...)
	}
	if r.Exp != 0 {
		dst = append(dst, `,"exp":`...)
		dst = strconv.AppendInt(dst, r.Exp, 10)
	}
	dst = append(dst, '}')
	return dst, nil
}

// appendIXJSON appends a secondary-index map as a compact JSON object.
func appendIXJSON(dst []byte, ix map[string]any) ([]byte, error) {
	dst = append(dst, '{')
	first := true
	for k, v := range ix {
		if !first {
			dst = append(dst, ',')
		}
		first = false
		dst = appendJSONString(dst, k)
		dst = append(dst, ':')
		switch val := v.(type) {
		case string:
			dst = appendJSONString(dst, val)
		case float64:
			if math.IsNaN(val) || math.IsInf(val, 0) {
				return nil, fmt.Errorf("nteedb: unsupported float value %v", val)
			}
			dst = strconv.AppendFloat(dst, val, 'g', -1, 64)
		case float32:
			f := float64(val)
			if math.IsNaN(f) || math.IsInf(f, 0) {
				return nil, fmt.Errorf("nteedb: unsupported float value %v", val)
			}
			dst = strconv.AppendFloat(dst, f, 'g', -1, 32)
		case int:
			dst = strconv.AppendInt(dst, int64(val), 10)
		case int64:
			dst = strconv.AppendInt(dst, val, 10)
		case int32:
			dst = strconv.AppendInt(dst, int64(val), 10)
		default:
			b, err := json.Marshal(v)
			if err != nil {
				return nil, err
			}
			dst = append(dst, b...)
		}
	}
	dst = append(dst, '}')
	return dst, nil
}

const hexDigits = "0123456789abcdef"

// appendJSONString appends s as a JSON string literal (RFC 8259).
func appendJSONString(dst []byte, s string) []byte {
	dst = append(dst, '"')
	start := 0
	for i := 0; i < len(s); {
		b := s[i]
		if b < utf8.RuneSelf {
			if b >= 0x20 && b != '"' && b != '\\' {
				i++
				continue
			}
			if start < i {
				dst = append(dst, s[start:i]...)
			}
			switch b {
			case '"':
				dst = append(dst, '\\', '"')
			case '\\':
				dst = append(dst, '\\', '\\')
			case '\n':
				dst = append(dst, '\\', 'n')
			case '\r':
				dst = append(dst, '\\', 'r')
			case '\t':
				dst = append(dst, '\\', 't')
			default:
				dst = append(dst, '\\', 'u', '0', '0', hexDigits[b>>4], hexDigits[b&0x0f])
			}
			i++
			start = i
			continue
		}
		c, size := utf8.DecodeRuneInString(s[i:])
		if c == utf8.RuneError && size == 1 {
			if start < i {
				dst = append(dst, s[start:i]...)
			}
			dst = append(dst, `\ufffd`...)
			i++
			start = i
			continue
		}
		if c == '\u2028' || c == '\u2029' {
			if start < i {
				dst = append(dst, s[start:i]...)
			}
			dst = append(dst, `\u202`...)
			dst = append(dst, hexDigits[c&0x0f])
			i += size
			start = i
			continue
		}
		i += size
	}
	if start < len(s) {
		dst = append(dst, s[start:]...)
	}
	dst = append(dst, '"')
	return dst
}

// appendJSONBytesStringChecked validates that b is valid UTF-8 and appends it
// as a JSON string literal in a single pass without converting b to a string.
// If b contains invalid UTF-8, it returns (dst, false) so the caller can fall
// back to base64 encoding.
func appendJSONBytesStringChecked(dst []byte, b []byte) ([]byte, bool) {
	origLen := len(dst)
	dst = append(dst, '"')
	start := 0
	for i := 0; i < len(b); {
		c := b[i]
		if c < utf8.RuneSelf {
			if c >= 0x20 && c != '"' && c != '\\' {
				i++
				continue
			}
			if start < i {
				dst = append(dst, b[start:i]...)
			}
			switch c {
			case '"':
				dst = append(dst, '\\', '"')
			case '\\':
				dst = append(dst, '\\', '\\')
			case '\n':
				dst = append(dst, '\\', 'n')
			case '\r':
				dst = append(dst, '\\', 'r')
			case '\t':
				dst = append(dst, '\\', 't')
			default:
				dst = append(dst, '\\', 'u', '0', '0', hexDigits[c>>4], hexDigits[c&0x0f])
			}
			i++
			start = i
			continue
		}
		r, size := utf8.DecodeRune(b[i:])
		if r == utf8.RuneError && size == 1 {
			return dst[:origLen], false
		}
		if r == '\u2028' || r == '\u2029' {
			if start < i {
				dst = append(dst, b[start:i]...)
			}
			dst = append(dst, `\u202`...)
			dst = append(dst, hexDigits[r&0x0f])
			i += size
			start = i
			continue
		}
		i += size
	}
	if start < len(b) {
		dst = append(dst, b[start:]...)
	}
	dst = append(dst, '"')
	return dst, true
}

// unmarshalRecord decodes a single JSON record line, normalizing the value back
// to the canonical Value []byte form regardless of which on-disk field carried
// it. The caller must strip any trailing newline first.
func unmarshalRecord(line []byte) (record, error) {
	var r record
	if err := json.Unmarshal(line, &r); err != nil {
		return record{}, err
	}
	if r.Text != "" {
		r.Value, r.Text = []byte(r.Text), ""
	}
	return r, nil
}

// unmarshalRecordValue extracts ONLY the value (or blob ref) from a JSON
// record line, skipping "k", "ix", "del", "c", and "exp" without allocating
// strings or maps. Any line containing \u escapes or non-compact formatting
// falls back cleanly to unmarshalRecord.
func unmarshalRecordValue(line []byte) (val []byte, blob *blobRef, err error) {
	n := len(line)
	if n < 2 || line[0] != '{' || line[n-1] != '}' {
		r, err := unmarshalRecord(line)
		return r.Value, r.Blob, err
	}
	i := 1
	var sRaw, vRaw []byte
	var hasS, hasV bool
	for i < n-1 {
		if line[i] != '"' {
			r, err := unmarshalRecord(line)
			return r.Value, r.Blob, err
		}
		kEnd, kEsc, ok := scanJSONString(line, i)
		if !ok || kEsc || kEnd+1 >= n || line[kEnd+1] != ':' {
			r, err := unmarshalRecord(line)
			return r.Value, r.Blob, err
		}
		key := line[i+1 : kEnd]
		i = kEnd + 2
		if i >= n {
			r, err := unmarshalRecord(line)
			return r.Value, r.Blob, err
		}

		switch {
		case len(key) == 1 && key[0] == 's':
			if line[i] != '"' {
				r, err := unmarshalRecord(line)
				return r.Value, r.Blob, err
			}
			vEnd, _, ok := scanJSONString(line, i)
			if !ok {
				r, err := unmarshalRecord(line)
				return r.Value, r.Blob, err
			}
			sRaw = line[i+1 : vEnd]
			hasS = true
			i = vEnd + 1
		case len(key) == 1 && key[0] == 'v':
			if line[i] != '"' {
				r, err := unmarshalRecord(line)
				return r.Value, r.Blob, err
			}
			vEnd, vEsc, ok := scanJSONString(line, i)
			if !ok || vEsc {
				r, err := unmarshalRecord(line)
				return r.Value, r.Blob, err
			}
			vRaw = line[i+1 : vEnd]
			hasV = true
			i = vEnd + 1
		case len(key) == 1 && key[0] == 'b':
			br, nextI, ok := parseBlobRefFast(line, i)
			if !ok {
				r, err := unmarshalRecord(line)
				return r.Value, r.Blob, err
			}
			blob = &br
			i = nextI
		default:
			nextI, ok := skipJSONValue(line, i)
			if !ok {
				r, err := unmarshalRecord(line)
				return r.Value, r.Blob, err
			}
			i = nextI
		}

		if i < n-1 {
			if line[i] != ',' {
				r, err := unmarshalRecord(line)
				return r.Value, r.Blob, err
			}
			i++
		}
	}
	if i != n-1 {
		r, err := unmarshalRecord(line)
		return r.Value, r.Blob, err
	}
	if blob != nil {
		return nil, blob, nil
	}
	if hasS {
		if len(sRaw) == 0 {
			return nil, nil, nil
		}
		out, ok := unescapeJSONStringBytes(sRaw)
		if !ok {
			r, err := unmarshalRecord(line)
			return r.Value, r.Blob, err
		}
		return out, nil, nil
	}
	if hasV {
		out := make([]byte, base64.StdEncoding.DecodedLen(len(vRaw)))
		dn, err := base64.StdEncoding.Decode(out, vRaw)
		if err != nil {
			r, err := unmarshalRecord(line)
			return r.Value, r.Blob, err
		}
		return out[:dn], nil, nil
	}
	return nil, nil, nil
}

// scanCounterLine performs a zero-allocation top-level scan of a raw main-log
// line (without trailing newline) for counterUpdate's in-place fast path.
// On ok == true, valStart/valLen locate the raw bytes inside "s":"...",
// isCounter reports "c":true, hasBlob reports presence of "b", and hasV reports
// presence of "v". Any non-standard syntax returns ok == false so the caller
// falls back to full unmarshalRecord.
func scanCounterLine(line []byte) (valStart, valLen int, isCounter, hasBlob, hasV, ok bool) {
	n := len(line)
	if n < 2 || line[0] != '{' || line[n-1] != '}' {
		return 0, 0, false, false, false, false
	}
	i := 1
	for i < n-1 {
		if line[i] != '"' {
			return 0, 0, false, false, false, false
		}
		kEnd, kEsc, sok := scanJSONString(line, i)
		if !sok || kEsc || kEnd+1 >= n || line[kEnd+1] != ':' {
			return 0, 0, false, false, false, false
		}
		key := line[i+1 : kEnd]
		i = kEnd + 2
		if i >= n {
			return 0, 0, false, false, false, false
		}
		switch {
		case len(key) == 1 && key[0] == 's':
			if line[i] != '"' {
				return 0, 0, false, false, false, false
			}
			vEnd, vEsc, sok := scanJSONString(line, i)
			if !sok || vEsc {
				return 0, 0, false, false, false, false
			}
			valStart = i + 1
			valLen = vEnd - valStart
			i = vEnd + 1
		case len(key) == 1 && key[0] == 'c':
			if i+4 <= n && string(line[i:i+4]) == "true" {
				isCounter = true
				i += 4
			} else if i+5 <= n && string(line[i:i+5]) == "false" {
				i += 5
			} else {
				return 0, 0, false, false, false, false
			}
		case len(key) == 1 && key[0] == 'b':
			hasBlob = true
			nextI, sok := skipJSONValue(line, i)
			if !sok {
				return 0, 0, false, false, false, false
			}
			i = nextI
		case len(key) == 1 && key[0] == 'v':
			hasV = true
			nextI, sok := skipJSONValue(line, i)
			if !sok {
				return 0, 0, false, false, false, false
			}
			i = nextI
		default:
			nextI, sok := skipJSONValue(line, i)
			if !sok {
				return 0, 0, false, false, false, false
			}
			i = nextI
		}
		if i < n-1 {
			if line[i] != ',' {
				return 0, 0, false, false, false, false
			}
			i++
		}
	}
	return valStart, valLen, isCounter, hasBlob, hasV, i == n-1
}

// scanJSONString scans a JSON string starting at b[start] == '"', returning
// the index of the closing quote, whether any backslash escape appeared, and
// whether the string was syntactically well-formed.
func scanJSONString(b []byte, start int) (end int, hasEsc bool, ok bool) {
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

// unescapeJSONStringBytes decodes the interior bytes of a JSON string directly
// into a newly allocated []byte using SIMD bytes.IndexByte + chunk copies.
// Returns ok == false if a \uXXXX escape or invalid escape is encountered
// (caller falls back to encoding/json).
func unescapeJSONStringBytes(src []byte) ([]byte, bool) {
	idx := bytes.IndexByte(src, '\\')
	if idx < 0 {
		out := make([]byte, len(src))
		copy(out, src)
		return out, true
	}
	out := make([]byte, len(src))
	w := copy(out, src[:idx])
	i := idx
	for i < len(src) {
		i++
		if i >= len(src) {
			return nil, false
		}
		switch src[i] {
		case '"', '\\', '/':
			out[w] = src[i]
		case 'b':
			out[w] = '\b'
		case 'f':
			out[w] = '\f'
		case 'n':
			out[w] = '\n'
		case 'r':
			out[w] = '\r'
		case 't':
			out[w] = '\t'
		default:
			// Includes \uXXXX (surrogates, control chars): fall back to encoding/json.
			return nil, false
		}
		w++
		i++
		if i >= len(src) {
			break
		}
		next := bytes.IndexByte(src[i:], '\\')
		if next < 0 {
			w += copy(out[w:], src[i:])
			break
		}
		if next > 0 {
			w += copy(out[w:], src[i:i+next])
			i += next
		}
	}
	return out[:w], true
}

// parseRecordMetaFast decodes ONLY the metadata fields needed for log replay
// (Key, Deleted, Blob, IX, Exp) without reflection or allocating/unescaping
// the value payload ("s" or "v"). String fields are still syntax-checked so
// torn/corrupt lines fall back to unmarshalRecord (which rejects them).
func parseRecordMetaFast(line []byte) (record, bool) {
	n := len(line)
	if n < 2 || line[0] != '{' || line[n-1] != '}' {
		return record{}, false
	}
	var r record
	i := 1
	for i < n-1 {
		if line[i] != '"' {
			return record{}, false
		}
		kEnd, kEsc, ok := scanJSONString(line, i)
		if !ok || kEsc || kEnd+1 >= n || line[kEnd+1] != ':' {
			return record{}, false
		}
		key := line[i+1 : kEnd]
		i = kEnd + 2
		if i >= n {
			return record{}, false
		}
		switch string(key) {
		case "k":
			if line[i] != '"' {
				return record{}, false
			}
			vEnd, vEsc, ok := scanJSONString(line, i)
			if !ok {
				return record{}, false
			}
			if !vEsc {
				r.Key = string(line[i+1 : vEnd])
			} else {
				ub, uok := unescapeJSONStringBytes(line[i+1 : vEnd])
				if !uok {
					return record{}, false
				}
				r.Key = string(ub)
			}
			i = vEnd + 1
		case "s", "v":
			// Skip payload without unescaping or allocating.
			if line[i] != '"' {
				return record{}, false
			}
			vEnd, _, ok := scanJSONString(line, i)
			if !ok {
				return record{}, false
			}
			i = vEnd + 1
		case "b":
			br, nextI, ok := parseBlobRefFast(line, i)
			if !ok {
				return record{}, false
			}
			r.Blob = &br
			i = nextI
		case "del":
			if i+4 <= n && string(line[i:i+4]) == "true" {
				r.Deleted = true
				i += 4
			} else if i+5 <= n && string(line[i:i+5]) == "false" {
				i += 5
			} else {
				return record{}, false
			}
		case "ix":
			ix, nextI, ok := parseHintIXFast(line, i)
			if !ok {
				return record{}, false
			}
			r.IX = ix
			i = nextI
		case "exp":
			v, nextI, ok := parseJSONInt64(line, i)
			if !ok {
				return record{}, false
			}
			r.Exp = v
			i = nextI
		case "c":
			if i+4 <= n && string(line[i:i+4]) == "true" {
				r.Counter = true
				i += 4
			} else if i+5 <= n && string(line[i:i+5]) == "false" {
				i += 5
			} else {
				return record{}, false
			}
		default:
			nextI, ok := skipJSONValue(line, i)
			if !ok {
				return record{}, false
			}
			i = nextI
		}
		if i < n-1 {
			if line[i] != ',' {
				return record{}, false
			}
			i++
		}
	}
	return r, i == n-1
}

// canRawCopyLine checks in O(len(key)) whether a compact JSONL line can be
// copied verbatim during Compact without scanning the inline value payload for
// legacy "v", stray "ix", or unknown-size "b" fields.
func canRawCopyLine(line []byte, hasIX, blobSizesKnown bool) bool {
	n := len(line)
	if n < 7 || line[n-1] != '}' || string(line[:6]) != `{"k":"` {
		return false
	}
	kEnd, _, ok := scanJSONString(line, 5)
	if !ok {
		return false
	}
	i := kEnd + 1
	if i == n-1 {
		return true // empty value: {"k":"..."}
	}
	if line[i] != ',' {
		return false
	}
	i++
	// Immediately after "k", compact records emitted by appendRecordJSON or
	// json.Marshal(record) place "s", "v", "b", "ix", "c", or "exp" in order.
	if i+5 <= n && string(line[i:i+5]) == `"s":"` {
		if !blobSizesKnown {
			// Cannot have both "s" and "b" in a valid record; safe.
		}
		if hasIX {
			// Caller already verified allIXKnown(e.ix); no "v" can follow "s".
			return true
		}
		// No active ix: verify the line ends right after "s" (with only
		// optional "c":true and/or "exp":<digits> trailing), so no stray "ix"
		// field is hidden after the value.
		end := n - 1 // points at closing '}'
		// Strip optional trailing ,"exp":<digits>
		if end > i+5 {
			j := end
			for j > i+5 && line[j-1] >= '0' && line[j-1] <= '9' {
				j--
			}
			if j < end && j >= 7 && string(line[j-7:j]) == `,"exp":` {
				end = j - 7
			}
		}
		// Strip optional trailing ,"c":true
		if end >= 9 && string(line[end-9:end]) == `,"c":true` {
			end -= 9
		}
		return end > i+5 && line[end-1] == '"'
	}
	if i+5 <= n && string(line[i:i+5]) == `"b":{` {
		if !blobSizesKnown {
			return false
		}
		if hasIX {
			return true
		}
		return !bytes.Contains(line[i:], []byte(`"ix":`))
	}
	// Legacy "v": or unusual field order falls back to full decode/encode.
	return false
}

// parseBlobRefFast parses a compact {"o":...,"n":...,"g":...} object at b[i].
func parseBlobRefFast(b []byte, i int) (blobRef, int, bool) {
	n := len(b)
	if i >= n || b[i] != '{' {
		return blobRef{}, 0, false
	}
	i++
	var br blobRef
	for i < n && b[i] != '}' {
		if b[i] != '"' {
			return blobRef{}, 0, false
		}
		kEnd, kEsc, ok := scanJSONString(b, i)
		if !ok || kEsc || kEnd+1 >= n || b[kEnd+1] != ':' {
			return blobRef{}, 0, false
		}
		key := b[i+1 : kEnd]
		i = kEnd + 2
		v, nextI, ok := parseJSONInt64(b, i)
		if !ok {
			return blobRef{}, 0, false
		}
		if len(key) == 1 {
			switch key[0] {
			case 'o':
				br.Off = v
			case 'n':
				br.Size = int32(v)
			case 'g':
				br.Gen = int(v)
			}
		}
		i = nextI
		if i < n && b[i] == ',' {
			i++
		} else if i >= n || b[i] != '}' {
			return blobRef{}, 0, false
		}
	}
	if i >= n || b[i] != '}' {
		return blobRef{}, 0, false
	}
	return br, i + 1, true
}

// parseJSONInt64 parses a base-10 signed integer starting at b[i].
func parseJSONInt64(b []byte, i int) (int64, int, bool) {
	n := len(b)
	if i >= n {
		return 0, 0, false
	}
	neg := false
	if b[i] == '-' {
		neg = true
		i++
		if i >= n {
			return 0, 0, false
		}
	}
	start := i
	var v uint64
	for i < n {
		c := b[i]
		if c < '0' || c > '9' {
			break
		}
		d := uint64(c - '0')
		if v > (math.MaxUint64-d)/10 {
			return 0, 0, false
		}
		v = v*10 + d
		i++
	}
	if i == start {
		return 0, 0, false
	}
	if neg {
		if v > uint64(math.MaxInt64)+1 {
			return 0, 0, false
		}
		return -int64(v-1) - 1, i, true
	}
	if v > math.MaxInt64 {
		return 0, 0, false
	}
	return int64(v), i, true
}

// skipJSONValue advances past one compact JSON value starting at b[i].
func skipJSONValue(b []byte, i int) (int, bool) {
	n := len(b)
	if i >= n {
		return 0, false
	}
	switch b[i] {
	case '"':
		end, _, ok := scanJSONString(b, i)
		if !ok {
			return 0, false
		}
		return end + 1, true
	case '{':
		i++
		if i < n && b[i] == '}' {
			return i + 1, true
		}
		for i < n {
			if b[i] != '"' {
				return 0, false
			}
			kEnd, _, ok := scanJSONString(b, i)
			if !ok || kEnd+1 >= n || b[kEnd+1] != ':' {
				return 0, false
			}
			nextI, ok := skipJSONValue(b, kEnd+2)
			if !ok || nextI >= n {
				return 0, false
			}
			i = nextI
			if b[i] == ',' {
				i++
				continue
			}
			if b[i] == '}' {
				return i + 1, true
			}
			return 0, false
		}
		return 0, false
	case '[':
		i++
		if i < n && b[i] == ']' {
			return i + 1, true
		}
		for i < n {
			nextI, ok := skipJSONValue(b, i)
			if !ok || nextI >= n {
				return 0, false
			}
			i = nextI
			if b[i] == ',' {
				i++
				continue
			}
			if b[i] == ']' {
				return i + 1, true
			}
			return 0, false
		}
		return 0, false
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
		// Number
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
