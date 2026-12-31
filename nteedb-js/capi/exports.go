// Command capi builds nteedb as a C-shared library (-buildmode=c-shared) so it
// can be loaded in-process from other languages (e.g. Node.js via koffi).
//
// ABI: every exported function returns a C string (void*) holding a JSON
// "envelope" — {"err": "..."} on failure, or {"result": <value>} on success
// (result omitted when there's nothing to return). The caller reads the string
// and MUST free it with nteedb_free. A *nteedb.DB is referenced by an opaque
// uint32 handle. Binary value INPUT (put) is passed as (uint8* ptr, int len);
// value OUTPUT (get) mirrors the on-disk record split — valid-UTF-8 values as
// a plain JSON string ("s"), binary as base64 ("v") — so text payloads cross
// the boundary without a base64 round-trip.
package main

/*
#include <stdlib.h>
#include <string.h>
*/
import "C"

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"strconv"
	"sync"
	"time"
	"unicode/utf8"
	"unsafe"

	nteedb "github.com/nickooan/ntee-db/nteedb-core"
)

func main() {}

var errInvalidHandle = errors.New("nteedb: invalid handle")

type capiEnvelope struct {
	Result any    `json:"result,omitempty"`
	Err    string `json:"err,omitempty"`
}

var (
	emptyReplyBytes      = []byte(`{}`)
	trueReplyBytes       = []byte(`{"result":true}`)
	falseReplyBytes      = []byte(`{"result":false}`)
	intReplyPrefixBytes  = []byte(`{"result":`)
	notFoundJSONBytes    = []byte(`{"result":{"found":false}}`)
	emptyFoundJSONBytes  = []byte(`{"result":{"found":true}}`)
	foundJSONPrefixBytes = []byte(`{"result":{"found":true,"json":`)
	foundBinPrefixBytes  = []byte(`{"result":{"found":true,"v":"`)
	foundJSONSuffixBytes = []byte(`}}`)
	foundBinSuffixBytes  = []byte(`"}}`)
)

// replyBufPool recycles Go byte buffers used to assemble multi-item JSON
// replies before the single copy into C memory.
var replyBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, 4096)
		return &b
	},
}

const maxPooledReplyBuf = 1 << 20

// cSlice returns a zero-copy []byte view of a NUL-terminated C string. The
// view is only valid for the duration of the FFI call and must not be retained.
func cSlice(p *C.char) []byte {
	if p == nil {
		return nil
	}
	n := C.strlen(p)
	if n == 0 {
		return nil
	}
	return unsafe.Slice((*byte)(unsafe.Pointer(p)), int(n))
}

// cBytes copies b into a NUL-terminated C malloc buffer without an
// intermediate Go string copy. Caller frees with nteedb_free.
func cBytes(b []byte) *C.char {
	p := C.malloc(C.size_t(len(b) + 1))
	dst := unsafe.Slice((*byte)(p), len(b)+1)
	copy(dst, b)
	dst[len(b)] = 0
	return (*C.char)(p)
}

func replyBool(v bool) *C.char {
	if v {
		return cBytes(trueReplyBytes)
	}
	return cBytes(falseReplyBytes)
}

func replyInt64(v int64) *C.char {
	var buf [48]byte
	b := append(buf[:0], intReplyPrefixBytes...)
	b = strconv.AppendInt(b, v, 10)
	b = append(b, '}')
	return cBytes(b)
}

const hexDigits = "0123456789abcdef"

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

// replyStrings encodes {"result":["k1","k2",...]} directly without reflection.
func replyStrings(keys []string) *C.char {
	if len(keys) == 0 {
		return cBytes([]byte(`{"result":[]}`))
	}
	bp := replyBufPool.Get().(*[]byte)
	buf := (*bp)[:0]
	buf = append(buf, `{"result":[`...)
	for i, k := range keys {
		if i > 0 {
			buf = append(buf, ',')
		}
		buf = appendJSONString(buf, k)
	}
	buf = append(buf, "]}"...)
	out := cBytes(buf)
	if cap(buf) <= maxPooledReplyBuf {
		*bp = buf[:0]
		replyBufPool.Put(bp)
	}
	return out
}

func appendInlineValFields(dst []byte, v []byte) []byte {
	if len(v) == 0 {
		return dst
	}
	if json.Valid(v) {
		dst = append(dst, `,"json":`...)
		return append(dst, v...)
	}
	dst = append(dst, `,"v":"`...)
	dst = base64.StdEncoding.AppendEncode(dst, v)
	return append(dst, '"')
}

// replyGetMany encodes the getMany JSON envelope directly without intermediate
// struct slices, reflection, or json.compact rescanning.
func replyGetMany(values [][]byte, found []bool) *C.char {
	if len(values) == 0 {
		return cBytes([]byte(`{"result":[]}`))
	}
	bp := replyBufPool.Get().(*[]byte)
	buf := (*bp)[:0]
	buf = append(buf, `{"result":[`...)
	for i := range values {
		if i > 0 {
			buf = append(buf, ',')
		}
		if !found[i] {
			buf = append(buf, `{"found":false}`...)
			continue
		}
		buf = append(buf, `{"found":true`...)
		buf = appendInlineValFields(buf, values[i])
		buf = append(buf, '}')
	}
	buf = append(buf, "]}"...)
	out := cBytes(buf)
	if cap(buf) <= maxPooledReplyBuf {
		*bp = buf[:0]
		replyBufPool.Put(bp)
	}
	return out
}

// replyRecords encodes the {key, found, json|v} records envelope directly
// without intermediate struct slices, reflection, or json.compact rescanning.
func replyRecords(keys []string, values [][]byte, found []bool) *C.char {
	if len(keys) == 0 {
		return cBytes([]byte(`{"result":[]}`))
	}
	bp := replyBufPool.Get().(*[]byte)
	buf := (*bp)[:0]
	buf = append(buf, `{"result":[`...)
	for i, k := range keys {
		if i > 0 {
			buf = append(buf, ',')
		}
		buf = append(buf, `{"key":`...)
		buf = appendJSONString(buf, k)
		if !found[i] {
			buf = append(buf, `,"found":false}`...)
			continue
		}
		buf = append(buf, `,"found":true`...)
		buf = appendInlineValFields(buf, values[i])
		buf = append(buf, '}')
	}
	buf = append(buf, "]}"...)
	out := cBytes(buf)
	if cap(buf) <= maxPooledReplyBuf {
		*bp = buf[:0]
		replyBufPool.Put(bp)
	}
	return out
}

// reply marshals a JSON envelope and returns it as a C string (caller frees).
func reply(result any, err error) *C.char {
	if err == nil && result == nil {
		return cBytes(emptyReplyBytes)
	}
	var env capiEnvelope
	if err != nil {
		env.Err = err.Error()
	} else {
		env.Result = result
	}
	b, mErr := json.Marshal(env)
	if mErr != nil {
		b = []byte(`{"err":"nteedb: failed to encode result"}`)
	}
	return cBytes(b)
}

//export nteedb_open
func nteedb_open(dir *C.char, optsJSON *C.char) *C.char {
	opts, err := parseOptions(C.GoString(dir), C.GoString(optsJSON))
	if err != nil {
		return reply(nil, err)
	}
	db, err := nteedb.Open(opts)
	if err != nil {
		return reply(nil, err)
	}
	return reply(regPut(db), nil)
}

// nteedb_close and nteedb_drop are deliberately idempotent: an unknown or
// already-released handle succeeds silently (unlike data ops, which return
// errInvalidHandle) so teardown paths can never fail on a double close.
//
//export nteedb_close
func nteedb_close(h C.uint) *C.char {
	if db := regDelete(uint32(h)); db != nil {
		return reply(nil, db.Close())
	}
	return reply(nil, nil)
}

//export nteedb_drop
func nteedb_drop(h C.uint) *C.char {
	if db := regDelete(uint32(h)); db != nil {
		return reply(nil, db.Drop())
	}
	return reply(nil, nil)
}

//export nteedb_destroy
func nteedb_destroy(dir *C.char) *C.char {
	return reply(nil, nteedb.Destroy(C.GoString(dir)))
}

// ttlArg maps an optional ttlMillis FFI param onto the core's variadic ttl
// tail: 0 = no TTL; anything else (including invalid negatives, which the
// core rejects with ErrInvalidTTL) is passed through.
func ttlArg(ms C.longlong) []time.Duration {
	if ms == 0 {
		return nil
	}
	return []time.Duration{time.Duration(ms) * time.Millisecond}
}

//export nteedb_put
func nteedb_put(h C.uint, key *C.char, val *C.uchar, valLen C.int, ixJSON *C.char, ttlMillis C.longlong) *C.char {
	db := regGet(uint32(h))
	if db == nil {
		return reply(nil, errInvalidHandle)
	}
	var value []byte
	if valLen > 0 {
		value = unsafe.Slice((*byte)(unsafe.Pointer(val)), int(valLen))
	}
	ixBytes := cSlice(ixJSON)
	if len(ixBytes) == 0 {
		return reply(nil, db.Put(C.GoString(key), value, ttlArg(ttlMillis)...))
	}
	var ix map[string]any
	if err := json.Unmarshal(ixBytes, &ix); err != nil {
		return reply(nil, err)
	}
	return reply(nil, db.PutIndexed(C.GoString(key), value, ix, ttlArg(ttlMillis)...))
}

// nteedb_incr atomically adds delta (negative to decrement) to the int64
// counter at key, returning the new value. The JS wrapper's decr is this with
// a negated delta. ttlMillis (0 = none) applies only when the call creates
// the key.
//
//export nteedb_incr
func nteedb_incr(h C.uint, key *C.char, delta C.longlong, ttlMillis C.longlong) *C.char {
	db := regGet(uint32(h))
	if db == nil {
		return reply(nil, errInvalidHandle)
	}
	v, err := db.Incr(C.GoString(key), int64(delta), ttlArg(ttlMillis)...)
	if err != nil {
		return reply(nil, err)
	}
	return replyInt64(v)
}

// nteedb_topup atomically adds up to amount (>= 0) to the counter at key,
// clamped at max, returning how much of amount did not fit (0 = fully
// applied). ttlMillis (0 = none) applies only on create.
//
//export nteedb_topup
func nteedb_topup(h C.uint, key *C.char, amount C.longlong, max C.longlong, ttlMillis C.longlong) *C.char {
	db := regGet(uint32(h))
	if db == nil {
		return reply(nil, errInvalidHandle)
	}
	over, err := db.Topup(C.GoString(key), int64(amount), int64(max), ttlArg(ttlMillis)...)
	if err != nil {
		return reply(nil, err)
	}
	return replyInt64(over)
}

// nteedb_take atomically subtracts amount (>= 0) from the counter at key only
// if the result stays >= left, returning whether it applied. ttlMillis
// (0 = none) applies only on create.
//
//export nteedb_take
func nteedb_take(h C.uint, key *C.char, amount C.longlong, left C.longlong, ttlMillis C.longlong) *C.char {
	db := regGet(uint32(h))
	if db == nil {
		return reply(nil, errInvalidHandle)
	}
	ok, err := db.Take(C.GoString(key), int64(amount), int64(left), ttlArg(ttlMillis)...)
	if err != nil {
		return reply(nil, err)
	}
	return replyBool(ok)
}

// readRecordsReply resolves keys to values and marshals the record envelope.
func readRecordsReply(db *nteedb.DB, keys []string, err error) *C.char {
	if err != nil {
		return reply(nil, err)
	}
	values, found, err := db.GetMany(keys)
	if err != nil {
		return reply(nil, err)
	}
	return replyRecords(keys, values, found)
}

//export nteedb_get_json
func nteedb_get_json(h C.uint, key *C.char) *C.char {
	db := regGet(uint32(h))
	if db == nil {
		return reply(nil, errInvalidHandle)
	}
	v, ok, err := db.Get(C.GoString(key))
	if err != nil {
		return reply(nil, err)
	}
	if !ok {
		return cBytes(notFoundJSONBytes)
	}
	if len(v) == 0 {
		return cBytes(emptyFoundJSONBytes)
	}
	if json.Valid(v) {
		total := len(foundJSONPrefixBytes) + len(v) + len(foundJSONSuffixBytes)
		p := C.malloc(C.size_t(total + 1))
		dst := unsafe.Slice((*byte)(p), total+1)
		n := copy(dst, foundJSONPrefixBytes)
		n += copy(dst[n:], v)
		n += copy(dst[n:], foundJSONSuffixBytes)
		dst[n] = 0
		return (*C.char)(p)
	}
	encLen := base64.StdEncoding.EncodedLen(len(v))
	total := len(foundBinPrefixBytes) + encLen + len(foundBinSuffixBytes)
	p := C.malloc(C.size_t(total + 1))
	dst := unsafe.Slice((*byte)(p), total+1)
	n := copy(dst, foundBinPrefixBytes)
	base64.StdEncoding.Encode(dst[n:n+encLen], v)
	n += encLen
	n += copy(dst[n:], foundBinSuffixBytes)
	dst[n] = 0
	return (*C.char)(p)
}

//export nteedb_get_many_json
func nteedb_get_many_json(h C.uint, keysJSON *C.char) *C.char {
	db := regGet(uint32(h))
	if db == nil {
		return reply(nil, errInvalidHandle)
	}
	var keys []string
	if err := json.Unmarshal(cSlice(keysJSON), &keys); err != nil {
		return reply(nil, err)
	}
	values, found, err := db.GetMany(keys)
	if err != nil {
		return reply(nil, err)
	}
	return replyGetMany(values, found)
}

//export nteedb_has
func nteedb_has(h C.uint, key *C.char) *C.char {
	db := regGet(uint32(h))
	if db == nil {
		return reply(nil, errInvalidHandle)
	}
	return replyBool(db.Has(C.GoString(key)))
}

//export nteedb_stats
func nteedb_stats(h C.uint) *C.char {
	db := regGet(uint32(h))
	if db == nil {
		return reply(nil, errInvalidHandle)
	}
	return reply(db.Stats(), nil)
}

//export nteedb_delete
func nteedb_delete(h C.uint, key *C.char) *C.char {
	db := regGet(uint32(h))
	if db == nil {
		return reply(nil, errInvalidHandle)
	}
	return reply(nil, db.Delete(C.GoString(key)))
}

// jsonBatchItem is one PutBatch record on the FFI boundary. The value carries
// the same split as the get envelope and the on-disk record: valid-UTF-8 as a
// plain string ("s"), binary as base64 ("v").
type jsonBatchItem struct {
	K  string         `json:"k"`
	S  string         `json:"s,omitempty"` // inline value, valid UTF-8: plain string
	V  string         `json:"v,omitempty"` // inline value, binary: base64
	IX map[string]any `json:"ix,omitempty"`
}

//export nteedb_put_batch
func nteedb_put_batch(h C.uint, itemsJSON *C.char) *C.char {
	db := regGet(uint32(h))
	if db == nil {
		return reply(nil, errInvalidHandle)
	}
	var jitems []jsonBatchItem
	if err := json.Unmarshal(cSlice(itemsJSON), &jitems); err != nil {
		return reply(nil, err)
	}
	items := make([]nteedb.PutItem, len(jitems))
	for i, ji := range jitems {
		var v []byte
		if ji.S != "" {
			v = []byte(ji.S)
		} else if ji.V != "" {
			var err error
			if v, err = base64.StdEncoding.DecodeString(ji.V); err != nil {
				return reply(nil, err)
			}
		}
		items[i] = nteedb.PutItem{Key: ji.K, Value: v, IX: ji.IX}
	}
	if err := db.PutBatch(items); err != nil {
		return reply(nil, err)
	}
	return replyInt64(int64(len(items)))
}

// binBatchItem is one PutBatch record on the binary-batch boundary: only the
// key, the value's byte LENGTH, and optional index values travel as JSON — the
// value bytes ride a single concatenated blob, so text is never escaped and
// binary is never base64'd.
type binBatchItem struct {
	K  string         `json:"k"`
	N  int            `json:"n"` // value length in bytes within the blob
	IX map[string]any `json:"ix,omitempty"`
}

//export nteedb_put_batch_bin
func nteedb_put_batch_bin(h C.uint, metaJSON *C.char, blob *C.uchar, blobLen C.int) *C.char {
	db := regGet(uint32(h))
	if db == nil {
		return reply(nil, errInvalidHandle)
	}
	var metas []binBatchItem
	if err := json.Unmarshal(cSlice(metaJSON), &metas); err != nil {
		return reply(nil, err)
	}
	if blobLen < 0 {
		return reply(nil, errors.New("nteedb: batch blob length mismatch"))
	}
	// Zero-copy view of the caller's value blob (valid for the duration of this
	// call; db.PutBatch never retains slices referencing the input).
	var buf []byte
	if blobLen > 0 {
		buf = unsafe.Slice((*byte)(unsafe.Pointer(blob)), int(blobLen))
	}
	items := make([]nteedb.PutItem, len(metas))
	off := 0
	for i, m := range metas {
		if m.N < 0 || off+m.N > len(buf) {
			return reply(nil, errors.New("nteedb: batch blob length mismatch"))
		}
		items[i] = nteedb.PutItem{Key: m.K, Value: buf[off : off+m.N], IX: m.IX}
		off += m.N
	}
	if off != len(buf) {
		return reply(nil, errors.New("nteedb: batch blob length mismatch"))
	}
	if err := db.PutBatch(items); err != nil {
		return reply(nil, err)
	}
	return replyInt64(int64(len(items)))
}

//export nteedb_prefix_scan
func nteedb_prefix_scan(h C.uint, prefix *C.char) *C.char {
	db := regGet(uint32(h))
	if db == nil {
		return reply(nil, errInvalidHandle)
	}
	keys, err := db.PrefixScan(C.GoString(prefix))
	if err != nil {
		return reply(nil, err)
	}
	return replyStrings(keys)
}

//export nteedb_by_index
func nteedb_by_index(h C.uint, name *C.char, valJSON *C.char, limit C.int) *C.char {
	db := regGet(uint32(h))
	if db == nil {
		return reply(nil, errInvalidHandle)
	}
	var val any
	if err := json.Unmarshal(cSlice(valJSON), &val); err != nil {
		return reply(nil, err)
	}
	keys, err := db.ByIndex(C.GoString(name), val, int(limit))
	if err != nil {
		return reply(nil, err)
	}
	return replyStrings(keys)
}

//export nteedb_by_index_records_json
func nteedb_by_index_records_json(h C.uint, name *C.char, valJSONStr *C.char, limit C.int) *C.char {
	db := regGet(uint32(h))
	if db == nil {
		return reply(nil, errInvalidHandle)
	}
	var val any
	if err := json.Unmarshal(cSlice(valJSONStr), &val); err != nil {
		return reply(nil, err)
	}
	keys, err := db.ByIndex(C.GoString(name), val, int(limit))
	return readRecordsReply(db, keys, err)
}

//export nteedb_by_index_prefix_records_json
func nteedb_by_index_prefix_records_json(h C.uint, name *C.char, prefix *C.char, limit C.int) *C.char {
	db := regGet(uint32(h))
	if db == nil {
		return reply(nil, errInvalidHandle)
	}
	keys, err := db.ByIndexPrefix(C.GoString(name), C.GoString(prefix), int(limit))
	return readRecordsReply(db, keys, err)
}

//export nteedb_prefix_scan_records_json
func nteedb_prefix_scan_records_json(h C.uint, prefix *C.char) *C.char {
	db := regGet(uint32(h))
	if db == nil {
		return reply(nil, errInvalidHandle)
	}
	keys, err := db.PrefixScan(C.GoString(prefix))
	return readRecordsReply(db, keys, err)
}

//export nteedb_by_index_has
func nteedb_by_index_has(h C.uint, name *C.char, valJSON *C.char) *C.char {
	db := regGet(uint32(h))
	if db == nil {
		return reply(nil, errInvalidHandle)
	}
	var val any
	if err := json.Unmarshal(cSlice(valJSON), &val); err != nil {
		return reply(nil, err)
	}
	ok, err := db.ByIndexHas(C.GoString(name), val)
	if err != nil {
		return reply(nil, err)
	}
	return replyBool(ok)
}

//export nteedb_by_index_prefix
func nteedb_by_index_prefix(h C.uint, name *C.char, prefix *C.char, limit C.int) *C.char {
	db := regGet(uint32(h))
	if db == nil {
		return reply(nil, errInvalidHandle)
	}
	keys, err := db.ByIndexPrefix(C.GoString(name), C.GoString(prefix), int(limit))
	if err != nil {
		return reply(nil, err)
	}
	return replyStrings(keys)
}

//export nteedb_by_index_range
func nteedb_by_index_range(h C.uint, name *C.char, loJSON *C.char, hiJSON *C.char) *C.char {
	db := regGet(uint32(h))
	if db == nil {
		return reply(nil, errInvalidHandle)
	}
	var lo, hi any
	if err := json.Unmarshal(cSlice(loJSON), &lo); err != nil {
		return reply(nil, err)
	}
	if err := json.Unmarshal(cSlice(hiJSON), &hi); err != nil {
		return reply(nil, err)
	}
	keys, err := db.ByIndexRange(C.GoString(name), lo, hi)
	if err != nil {
		return reply(nil, err)
	}
	return replyStrings(keys)
}

//export nteedb_remove_by_pk_less
func nteedb_remove_by_pk_less(h C.uint, cutoff *C.char) *C.char {
	db := regGet(uint32(h))
	if db == nil {
		return reply(nil, errInvalidHandle)
	}
	n, err := db.RemoveByPkLess(C.GoString(cutoff))
	if err != nil {
		return reply(nil, err)
	}
	return replyInt64(int64(n))
}

//export nteedb_remove_by_pk_greater
func nteedb_remove_by_pk_greater(h C.uint, cutoff *C.char) *C.char {
	db := regGet(uint32(h))
	if db == nil {
		return reply(nil, errInvalidHandle)
	}
	n, err := db.RemoveByPkGreater(C.GoString(cutoff))
	if err != nil {
		return reply(nil, err)
	}
	return replyInt64(int64(n))
}

//export nteedb_compact
func nteedb_compact(h C.uint) *C.char {
	db := regGet(uint32(h))
	if db == nil {
		return reply(nil, errInvalidHandle)
	}
	return reply(nil, db.Compact())
}

//export nteedb_reindex
func nteedb_reindex(h C.uint) *C.char {
	db := regGet(uint32(h))
	if db == nil {
		return reply(nil, errInvalidHandle)
	}
	return reply(nil, db.Reindex())
}

//export nteedb_relieve
func nteedb_relieve(h C.uint) *C.char {
	db := regGet(uint32(h))
	if db == nil {
		return reply(nil, errInvalidHandle)
	}
	return reply(nil, db.BlobsRelieve())
}

//export nteedb_blob_usage
func nteedb_blob_usage(h C.uint) *C.char {
	db := regGet(uint32(h))
	if db == nil {
		return reply(nil, errInvalidHandle)
	}
	u, err := db.BlobUsage()
	if err != nil {
		return reply(nil, err)
	}
	return reply(u, nil)
}

//export nteedb_details
func nteedb_details(h C.uint) *C.char {
	db := regGet(uint32(h))
	if db == nil {
		return reply(nil, errInvalidHandle)
	}
	st := db.Stats()
	u, err := db.BlobUsage()
	if err != nil {
		return reply(nil, err)
	}
	return reply(map[string]any{
		"records":           st.Records,
		"mainBytes":         st.MainBytes,
		"liveBytes":         db.LiveBytes(),
		"blobBytes":         st.BlobBytes,
		"blobLiveBytes":     u.LiveBytes,
		"blobOrphanedBytes": u.OrphanedBytes,
		"blobGenerations":   u.Generations,
	}, nil)
}

//export nteedb_dropped_indexes
func nteedb_dropped_indexes(h C.uint) *C.char {
	db := regGet(uint32(h))
	if db == nil {
		return reply(nil, errInvalidHandle)
	}
	return replyStrings(db.DroppedIndexes())
}

//export nteedb_prospective_indexes
func nteedb_prospective_indexes(h C.uint) *C.char {
	db := regGet(uint32(h))
	if db == nil {
		return reply(nil, errInvalidHandle)
	}
	return replyStrings(db.ProspectiveIndexes())
}

//export nteedb_free
func nteedb_free(p unsafe.Pointer) {
	C.free(p)
}
