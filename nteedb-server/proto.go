package main

import (
	"bufio"
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"unicode/utf8"
)

// Wire format: requests are single lines of space-separated tokens (\r\n or
// \n), optionally followed by length-prefixed raw data blocks (put/putx).
// Every response is exactly one line of JSON:
//
//	{"ok":true,"result":…}            success
//	{"ok":true,"found":…,"result":…}  get
//	{"ok":false,"err":"…"}            failure
var (
	errLineTooLong = errors.New("protocol: line too long")
	errValueTooBig = errors.New("protocol: value exceeds size limit")
	errBadDataEnd  = errors.New("protocol: data block not terminated by newline")
)

// readLine reads one command line bounded by r's buffer size, tolerating \r\n
// or \n. The returned slice is only valid until the next read on r.
func readLine(r *bufio.Reader) ([]byte, error) {
	line, err := r.ReadSlice('\n')
	if errors.Is(err, bufio.ErrBufferFull) {
		return nil, errLineTooLong
	}
	if err != nil {
		return nil, err // io.EOF and friends: connection is done
	}
	line = line[:len(line)-1] // strip \n
	line = bytes.TrimSuffix(line, []byte{'\r'})
	return line, nil
}

// readLineLimit reads one command line up to maxLen bytes (including the
// trailing newline), allowing a small per-connection bufio.Reader (e.g. 8 KiB)
// while still accepting longer inline lines up to maxLen.
func readLineLimit(r *bufio.Reader, maxLen int) ([]byte, error) {
	frag, err := r.ReadSlice('\n')
	if err == nil {
		if len(frag) > maxLen {
			return nil, errLineTooLong
		}
		frag = frag[:len(frag)-1]
		return bytes.TrimSuffix(frag, []byte{'\r'}), nil
	}
	if !errors.Is(err, bufio.ErrBufferFull) {
		return nil, err
	}
	if len(frag) >= maxLen {
		return nil, errLineTooLong
	}
	acc := make([]byte, len(frag), min(len(frag)*2, maxLen))
	copy(acc, frag)
	for {
		frag, err = r.ReadSlice('\n')
		if len(acc)+len(frag) > maxLen {
			return nil, errLineTooLong
		}
		acc = append(acc, frag...)
		if err == nil {
			acc = acc[:len(acc)-1]
			return bytes.TrimSuffix(acc, []byte{'\r'}), nil
		}
		if !errors.Is(err, bufio.ErrBufferFull) {
			return nil, err
		}
		if len(acc) >= maxLen {
			return nil, errLineTooLong
		}
	}
}

const maxConnDataBuf = 64 << 10

// readData reads an n-byte raw data block plus its trailing newline.
func readData(r *bufio.Reader, n, max int) ([]byte, error) {
	return readDataBuf(r, n, max, nil)
}

// readDataBuf reads an n-byte raw data block plus its trailing newline,
// reusing *scratch when non-nil and n <= maxConnDataBuf. The caller must not
// retain the returned slice past the next call using the same scratch buffer.
func readDataBuf(r *bufio.Reader, n, max int, scratch *[]byte) ([]byte, error) {
	if n < 0 || n > max {
		return nil, errValueTooBig
	}
	var buf []byte
	if scratch != nil && n <= maxConnDataBuf {
		if cap(*scratch) < n {
			*scratch = make([]byte, n)
		}
		buf = (*scratch)[:n]
	} else {
		buf = make([]byte, n)
	}
	if _, err := io.ReadFull(r, buf); err != nil {
		return nil, err
	}
	// Expect \r\n or \n.
	b, err := r.ReadByte()
	if err != nil {
		return nil, err
	}
	if b == '\r' {
		if b, err = r.ReadByte(); err != nil {
			return nil, err
		}
	}
	if b != '\n' {
		return nil, errBadDataEnd
	}
	return buf, nil
}

func isASCIISpace(b byte) bool {
	return b == ' ' || b == '\t' || b == '\v' || b == '\f' || b == '\r' || b == '\n'
}

// lowerASCII returns the ASCII-lowercased string of b without allocating an
// intermediate uppercase string when uppercase bytes are present.
func lowerASCII(b []byte) string {
	var hasUpper bool
	for _, c := range b {
		if c >= 'A' && c <= 'Z' {
			hasUpper = true
			break
		}
	}
	if !hasUpper {
		return string(b)
	}
	if len(b) <= 16 {
		var tmp [16]byte
		for i, c := range b {
			if c >= 'A' && c <= 'Z' {
				c += 'a' - 'A'
			}
			tmp[i] = c
		}
		return string(tmp[:len(b)])
	}
	return strings.ToLower(string(b))
}

// splitCommand tokenizes a command line into (command, args) directly over the
// byte slice without copying an entire inline put payload into a string. For
// "put", tokenization stops after at most 3 args (enough to distinguish
// length-prefixed `put <pk> <nbytes>` from inline `put <pk> <rest>`).
func splitCommand(line []byte) (string, []string) {
	return splitCommandBuf(line, nil)
}

// splitCommandBuf is splitCommand appending args into the caller's scratch
// slice (typically backed by a stack array) to avoid per-command slice allocs.
func splitCommandBuf(line []byte, argsBuf []string) (string, []string) {
	n := len(line)
	i := 0
	for i < n && isASCIISpace(line[i]) {
		i++
	}
	if i >= n {
		return "", nil
	}
	start := i
	for i < n && !isASCIISpace(line[i]) {
		i++
	}
	cmd := lowerASCII(line[start:i])

	maxArgs := -1
	if cmd == "put" {
		// put only inspects len(args) < 2, len(args) == 2, and args[0..1];
		// capping at 3 avoids splitting large inline JSON payloads.
		maxArgs = 3
	}
	args := argsBuf[:0]
	for i < n {
		for i < n && isASCIISpace(line[i]) {
			i++
		}
		if i >= n {
			break
		}
		start = i
		for i < n && !isASCIISpace(line[i]) {
			i++
		}
		args = append(args, string(line[start:i]))
		if maxArgs > 0 && len(args) == maxArgs {
			break
		}
	}
	return cmd, args
}

// restAfterTokens returns the remainder of line after the first n
// space-separated tokens — used by inline put, where the value is
// "rest of line" and may itself contain spaces.
func restAfterTokens(line []byte, n int) []byte {
	rest := bytes.TrimLeft(line, " ")
	for i := 0; i < n; i++ {
		sp := bytes.IndexByte(rest, ' ')
		if sp < 0 {
			return nil
		}
		rest = bytes.TrimLeft(rest[sp+1:], " ")
	}
	return rest
}

// jsonValue prepares a stored value for embedding in the response envelope:
// valid JSON is embedded verbatim; anything else (binary, or text that is not
// JSON) is wrapped as {"bin":true,"base64":"…"} — responses must stay
// single-line pure JSON.
func jsonValue(value []byte) any {
	if json.Valid(value) {
		return json.RawMessage(value)
	}
	return map[string]any{"bin": true, "base64": base64.StdEncoding.EncodeToString(value)}
}

type respWriter struct {
	w *bufio.Writer
}

type envelope struct {
	OK     bool   `json:"ok"`
	Found  *bool  `json:"found,omitempty"`
	Result any    `json:"result,omitempty"`
	Err    string `json:"err,omitempty"`
}

var (
	respOKTrue      = []byte("{\"ok\":true,\"result\":true}\n")
	respOKFalse     = []byte("{\"ok\":true,\"result\":false}\n")
	respOKPong      = []byte("{\"ok\":true,\"result\":\"pong\"}\n")
	respFoundMiss   = []byte("{\"ok\":true,\"found\":false,\"result\":null}\n")
	respFoundPrefix = []byte("{\"ok\":true,\"found\":true,\"result\":")
	respBinObjStart = []byte("{\"bin\":true,\"base64\":\"")
	respBinObjEnd   = []byte("\"}")
	respBinPrefix   = []byte("{\"ok\":true,\"found\":true,\"result\":{\"bin\":true,\"base64\":\"")
	respBinSuffix   = []byte("\"}}\n")
	respIntPrefix   = []byte("{\"ok\":true,\"result\":")
	respArrPrefix   = []byte("{\"ok\":true,\"result\":[")
	respArrSuffix   = []byte("]}\n")
	respObjSuffix   = []byte("}\n")
	respGetmKey     = []byte("{\"key\":")
	respGetmFoundT  = []byte(",\"found\":true,\"value\":")
	respGetmFoundF  = []byte(",\"found\":false,\"value\":null}")
	respIxRecVal    = []byte(",\"value\":")
)

const hexDigits = "0123456789abcdef"

// writeJSONString writes s as a JSON string literal directly to rw.w.
func (rw respWriter) writeJSONString(s string) error {
	if err := rw.w.WriteByte('"'); err != nil {
		return err
	}
	start := 0
	for i := 0; i < len(s); {
		b := s[i]
		if b < utf8.RuneSelf {
			if b >= 0x20 && b != '"' && b != '\\' {
				i++
				continue
			}
			if start < i {
				if _, err := rw.w.WriteString(s[start:i]); err != nil {
					return err
				}
			}
			var esc string
			switch b {
			case '"':
				esc = `\"`
			case '\\':
				esc = `\\`
			case '\n':
				esc = `\n`
			case '\r':
				esc = `\r`
			case '\t':
				esc = `\t`
			default:
				var u [6]byte
				u[0], u[1], u[2], u[3] = '\\', 'u', '0', '0'
				u[4], u[5] = hexDigits[b>>4], hexDigits[b&0x0f]
				if _, err := rw.w.Write(u[:]); err != nil {
					return err
				}
				i++
				start = i
				continue
			}
			if _, err := rw.w.WriteString(esc); err != nil {
				return err
			}
			i++
			start = i
			continue
		}
		c, size := utf8.DecodeRuneInString(s[i:])
		if c == utf8.RuneError && size == 1 {
			if start < i {
				if _, err := rw.w.WriteString(s[start:i]); err != nil {
					return err
				}
			}
			if _, err := rw.w.WriteString(`\ufffd`); err != nil {
				return err
			}
			i++
			start = i
			continue
		}
		if c == '\u2028' || c == '\u2029' {
			if start < i {
				if _, err := rw.w.WriteString(s[start:i]); err != nil {
					return err
				}
			}
			var u [6]byte
			copy(u[:5], `\u202`)
			u[5] = hexDigits[c&0x0f]
			if _, err := rw.w.Write(u[:]); err != nil {
				return err
			}
			i += size
			start = i
			continue
		}
		i += size
	}
	if start < len(s) {
		if _, err := rw.w.WriteString(s[start:]); err != nil {
			return err
		}
	}
	return rw.w.WriteByte('"')
}

// writeBase64 streams value base64-encoded directly into rw.w without
// allocating an intermediate base64 string.
func (rw respWriter) writeBase64(value []byte) error {
	enc := base64.NewEncoder(base64.StdEncoding, rw.w)
	if _, err := enc.Write(value); err != nil {
		return err
	}
	return enc.Close()
}

// writeEmbeddedValue streams value as a single-line JSON value directly to
// rw.w: compact valid JSON verbatim, multi-line valid JSON compacted, and
// binary/non-JSON wrapped as {"bin":true,"base64":"…"}.
func (rw respWriter) writeEmbeddedValue(value []byte) error {
	if json.Valid(value) {
		if bytes.IndexByte(value, '\n') < 0 && bytes.IndexByte(value, '\r') < 0 {
			_, err := rw.w.Write(value)
			return err
		}
		var compact bytes.Buffer
		compact.Grow(len(value))
		if err := json.Compact(&compact, value); err != nil {
			return err
		}
		_, err := rw.w.Write(compact.Bytes())
		return err
	}
	if _, err := rw.w.Write(respBinObjStart); err != nil {
		return err
	}
	if err := rw.writeBase64(value); err != nil {
		return err
	}
	_, err := rw.w.Write(respBinObjEnd)
	return err
}

// okStrings streams {"ok":true,"result":["k1","k2",...]}\n directly to rw.w.
func (rw respWriter) okStrings(keys []string) error {
	if _, err := rw.w.Write(respArrPrefix); err != nil {
		return err
	}
	for i, k := range keys {
		if i > 0 {
			if err := rw.w.WriteByte(','); err != nil {
				return err
			}
		}
		if err := rw.writeJSONString(k); err != nil {
			return err
		}
	}
	_, err := rw.w.Write(respArrSuffix)
	return err
}

// okGetMany streams getm rows directly to rw.w without reflection or boxing.
func (rw respWriter) okGetMany(keys []string, values [][]byte, found []bool) error {
	if _, err := rw.w.Write(respArrPrefix); err != nil {
		return err
	}
	for i, key := range keys {
		if i > 0 {
			if err := rw.w.WriteByte(','); err != nil {
				return err
			}
		}
		if _, err := rw.w.Write(respGetmKey); err != nil {
			return err
		}
		if err := rw.writeJSONString(key); err != nil {
			return err
		}
		if !found[i] {
			if _, err := rw.w.Write(respGetmFoundF); err != nil {
				return err
			}
			continue
		}
		if _, err := rw.w.Write(respGetmFoundT); err != nil {
			return err
		}
		if err := rw.writeEmbeddedValue(values[i]); err != nil {
			return err
		}
		if err := rw.w.WriteByte('}'); err != nil {
			return err
		}
	}
	_, err := rw.w.Write(respArrSuffix)
	return err
}

// okIxRec streams ixrec rows directly to rw.w, skipping keys that vanished
// between the index read and the value read.
func (rw respWriter) okIxRec(keys []string, values [][]byte, found []bool) error {
	if _, err := rw.w.Write(respArrPrefix); err != nil {
		return err
	}
	first := true
	for i, key := range keys {
		if !found[i] {
			continue
		}
		if !first {
			if err := rw.w.WriteByte(','); err != nil {
				return err
			}
		}
		first = false
		if _, err := rw.w.Write(respGetmKey); err != nil {
			return err
		}
		if err := rw.writeJSONString(key); err != nil {
			return err
		}
		if _, err := rw.w.Write(respIxRecVal); err != nil {
			return err
		}
		if err := rw.writeEmbeddedValue(values[i]); err != nil {
			return err
		}
		if err := rw.w.WriteByte('}'); err != nil {
			return err
		}
	}
	_, err := rw.w.Write(respArrSuffix)
	return err
}

func (rw respWriter) send(env envelope) error {
	buf, err := json.Marshal(env)
	if err != nil {
		// Should be unreachable (we only marshal marshalable values); keep the
		// connection consistent by reporting instead of writing nothing.
		buf, _ = json.Marshal(envelope{OK: false, Err: fmt.Sprintf("encode response: %v", err)})
	}
	if _, err := rw.w.Write(buf); err != nil {
		return err
	}
	return rw.w.WriteByte('\n')
}

func (rw respWriter) okTrue() error {
	_, err := rw.w.Write(respOKTrue)
	return err
}

func (rw respWriter) okBool(v bool) error {
	if v {
		_, err := rw.w.Write(respOKTrue)
		return err
	}
	_, err := rw.w.Write(respOKFalse)
	return err
}

func (rw respWriter) okPong() error {
	_, err := rw.w.Write(respOKPong)
	return err
}

func (rw respWriter) okInt64(v int64) error {
	var buf [48]byte
	b := append(buf[:0], respIntPrefix...)
	b = strconv.AppendInt(b, v, 10)
	b = append(b, respObjSuffix...)
	_, err := rw.w.Write(b)
	return err
}

func (rw respWriter) foundMiss() error {
	_, err := rw.w.Write(respFoundMiss)
	return err
}

// foundValue writes a found get response directly to rw.w without double JSON
// validation or intermediate envelope marshaling on compact JSON payloads.
func (rw respWriter) foundValue(value []byte) error {
	if json.Valid(value) {
		if bytes.IndexByte(value, '\n') < 0 && bytes.IndexByte(value, '\r') < 0 {
			if _, err := rw.w.Write(respFoundPrefix); err != nil {
				return err
			}
			if _, err := rw.w.Write(value); err != nil {
				return err
			}
			_, err := rw.w.Write(respObjSuffix)
			return err
		}
		// Multi-line pretty JSON: let json.Marshal compact newlines so the
		// response stays a single line.
		return rw.found(true, json.RawMessage(value))
	}
	if _, err := rw.w.Write(respBinPrefix); err != nil {
		return err
	}
	if err := rw.writeBase64(value); err != nil {
		return err
	}
	_, err := rw.w.Write(respBinSuffix)
	return err
}

func (rw respWriter) ok(result any) error {
	if result == nil {
		result = true // commands with no natural payload still return a result
	}
	return rw.send(envelope{OK: true, Result: result})
}

func (rw respWriter) found(found bool, result any) error {
	return rw.send(envelope{OK: true, Found: &found, Result: result})
}

func (rw respWriter) fail(format string, args ...any) error {
	return rw.send(envelope{OK: false, Err: fmt.Sprintf(format, args...)})
}
