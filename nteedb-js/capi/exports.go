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
*/
import "C"

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"time"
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
	notFoundJSONBytes    = []byte(`{"result":{"found":false}}`)
	emptyFoundJSONBytes  = []byte(`{"result":{"found":true}}`)
	foundJSONPrefixBytes = []byte(`{"result":{"found":true,"json":`)
	foundBinPrefixBytes  = []byte(`{"result":{"found":true,"v":"`)
	foundJSONSuffixBytes = []byte(`}}`)
	foundBinSuffixBytes  = []byte(`"}}`)
)

// cBytes copies b into a NUL-terminated C malloc buffer without an
// intermediate Go string copy. Caller frees with nteedb_free.
func cBytes(b []byte) *C.char {
	p := C.malloc(C.size_t(len(b) + 1))
	dst := unsafe.Slice((*byte)(p), len(b)+1)
	copy(dst, b)
	dst[len(b)] = 0
	return (*C.char)(p)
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
	ixStr := C.GoString(ixJSON)
	if ixStr == "" {
		return reply(nil, db.Put(C.GoString(key), value, ttlArg(ttlMillis)...))
	}
	var ix map[string]any
	if err := json.Unmarshal([]byte(ixStr), &ix); err != nil {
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
	return reply(v, nil)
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
	return reply(over, nil)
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
	return reply(ok, nil)
}

// valJSON is one value on the inline-JSON read path. A value that is valid JSON
// is spliced verbatim into JSON (no escaping) so the JS envelope parse yields
// the object directly; binary / non-JSON falls back to base64.
type valJSON struct {
	Found bool            `json:"found"`
	JSON  json.RawMessage `json:"json,omitempty"`
	V     string          `json:"v,omitempty"`
}

func encodeValJSON(v []byte, found bool) valJSON {
	rec := valJSON{Found: found}
	if found {
		if json.Valid(v) {
			rec.JSON = json.RawMessage(v)
		} else {
			rec.V = base64.StdEncoding.EncodeToString(v)
		}
	}
	return rec
}

// recordJSON is one {key, value} row on the records-by-query read path: the key
// plus the same inline-JSON value encoding as valJSON. Lets a records search
// return keys + values in a single FFI crossing (index walk + batched read),
// instead of a separate keys query followed by getMany.
type recordJSON struct {
	Key   string          `json:"key"`
	Found bool            `json:"found"`
	JSON  json.RawMessage `json:"json,omitempty"`
	V     string          `json:"v,omitempty"`
}

// encodeRecords zips keys with their read values into records, aligned to keys.
func encodeRecords(keys []string, values [][]byte, found []bool) []recordJSON {
	out := make([]recordJSON, len(keys))
	for i, k := range keys {
		vj := encodeValJSON(values[i], found[i])
		out[i] = recordJSON{Key: k, Found: vj.Found, JSON: vj.JSON, V: vj.V}
	}
	return out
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
	return reply(encodeRecords(keys, values, found), nil)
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
	if err := json.Unmarshal([]byte(C.GoString(keysJSON)), &keys); err != nil {
		return reply(nil, err)
	}
	values, found, err := db.GetMany(keys)
	if err != nil {
		return reply(nil, err)
	}
	out := make([]valJSON, len(keys))
	for i := range keys {
		out[i] = encodeValJSON(values[i], found[i])
	}
	return reply(out, nil)
}

//export nteedb_has
func nteedb_has(h C.uint, key *C.char) *C.char {
	db := regGet(uint32(h))
	if db == nil {
		return reply(nil, errInvalidHandle)
	}
	return reply(db.Has(C.GoString(key)), nil)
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
	if err := json.Unmarshal([]byte(C.GoString(itemsJSON)), &jitems); err != nil {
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
	return reply(len(items), nil)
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
	if err := json.Unmarshal([]byte(C.GoString(metaJSON)), &metas); err != nil {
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
	return reply(len(items), nil)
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
	return reply(emptyIfNil(keys), nil)
}

//export nteedb_by_index
func nteedb_by_index(h C.uint, name *C.char, valJSON *C.char, limit C.int) *C.char {
	db := regGet(uint32(h))
	if db == nil {
		return reply(nil, errInvalidHandle)
	}
	var val any
	if err := json.Unmarshal([]byte(C.GoString(valJSON)), &val); err != nil {
		return reply(nil, err)
	}
	keys, err := db.ByIndex(C.GoString(name), val, int(limit))
	if err != nil {
		return reply(nil, err)
	}
	return reply(emptyIfNil(keys), nil)
}

//export nteedb_by_index_records_json
func nteedb_by_index_records_json(h C.uint, name *C.char, valJSONStr *C.char, limit C.int) *C.char {
	db := regGet(uint32(h))
	if db == nil {
		return reply(nil, errInvalidHandle)
	}
	var val any
	if err := json.Unmarshal([]byte(C.GoString(valJSONStr)), &val); err != nil {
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
	if err := json.Unmarshal([]byte(C.GoString(valJSON)), &val); err != nil {
		return reply(nil, err)
	}
	ok, err := db.ByIndexHas(C.GoString(name), val)
	if err != nil {
		return reply(nil, err)
	}
	return reply(ok, nil)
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
	return reply(emptyIfNil(keys), nil)
}

//export nteedb_by_index_range
func nteedb_by_index_range(h C.uint, name *C.char, loJSON *C.char, hiJSON *C.char) *C.char {
	db := regGet(uint32(h))
	if db == nil {
		return reply(nil, errInvalidHandle)
	}
	var lo, hi any
	if err := json.Unmarshal([]byte(C.GoString(loJSON)), &lo); err != nil {
		return reply(nil, err)
	}
	if err := json.Unmarshal([]byte(C.GoString(hiJSON)), &hi); err != nil {
		return reply(nil, err)
	}
	keys, err := db.ByIndexRange(C.GoString(name), lo, hi)
	if err != nil {
		return reply(nil, err)
	}
	return reply(emptyIfNil(keys), nil)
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
	return reply(n, nil)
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
	return reply(n, nil)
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
	return reply(emptyIfNil(db.DroppedIndexes()), nil)
}

//export nteedb_prospective_indexes
func nteedb_prospective_indexes(h C.uint) *C.char {
	db := regGet(uint32(h))
	if db == nil {
		return reply(nil, errInvalidHandle)
	}
	return reply(emptyIfNil(db.ProspectiveIndexes()), nil)
}

//export nteedb_free
func nteedb_free(p unsafe.Pointer) {
	C.free(p)
}

// emptyIfNil ensures a nil slice marshals to [] (not null) for the JS side.
func emptyIfNil(s []string) []string {
	if s == nil {
		return []string{}
	}
	return s
}
