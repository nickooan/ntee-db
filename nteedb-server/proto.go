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

// readData reads an n-byte raw data block plus its trailing newline.
func readData(r *bufio.Reader, n, max int) ([]byte, error) {
	if n < 0 || n > max {
		return nil, errValueTooBig
	}
	buf := make([]byte, n)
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

// splitCommand tokenizes a command line into (command, args) directly over the
// byte slice without copying an entire inline put payload into a string. For
// "put", tokenization stops after at most 3 args (enough to distinguish
// length-prefixed `put <pk> <nbytes>` from inline `put <pk> <rest>`).
func splitCommand(line []byte) (string, []string) {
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
	cmd := strings.ToLower(string(line[start:i]))

	maxArgs := -1
	if cmd == "put" {
		// put only inspects len(args) < 2, len(args) == 2, and args[0..1];
		// capping at 3 avoids splitting large inline JSON payloads.
		maxArgs = 3
	}
	var args []string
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
	respBinPrefix   = []byte("{\"ok\":true,\"found\":true,\"result\":{\"bin\":true,\"base64\":\"")
	respBinSuffix   = []byte("\"}}\n")
	respIntPrefix   = []byte("{\"ok\":true,\"result\":")
	respObjSuffix   = []byte("}\n")
)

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
	enc := base64.StdEncoding.EncodeToString(value)
	if _, err := rw.w.WriteString(enc); err != nil {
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
