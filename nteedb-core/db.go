// Package nteedb is a pure-Go, dependency-free embedded key-value store.
//
// It is log-structured: an append-only JSONL "main table" is
// the source of truth, and an in-memory index maps each key to the byte offset
// of its latest record in that file. The data log doubles as the write-ahead
// log, so there is no separate WAL — the index is always rebuildable from the
// log and can never drift out of sync with the data.
//
// It supports exact lookups and prefix scans (no substring/fuzzy search). Only
// the index (keys + offsets) is resident in memory; record bodies and large
// values stay on disk and are read on demand.
package nteedb

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// DefaultBlobThreshold is the value size at or above which a value is stored in
// the blob side file instead of inline in the main log.
//
// This is a disk-layout/compaction knob, NOT a memory knob: values are never
// held in memory regardless (only the index is; values are read on demand). The
// default is deliberately generous so that typical request/response bodies stay
// inline, where Compact reclaims their dead versions — blobs.dat is append-only
// and not yet compacted, so moderate, frequently-overwritten values are better
// kept inline. Reserve blobs for genuinely large payloads where avoiding a
// recopy on every compaction matters.
const DefaultBlobThreshold = 64 << 10 // 64 KiB

const (
	mainFile = "main.jsonl"
	hintFile = "main.jsonl.hint"
)

// Options configures a DB.
type Options struct {
	// Dir is the directory holding the store's files. Required.
	Dir string

	// BlobThreshold is the value size (in bytes) at or above which a value is
	// written to the blob side file rather than inline in main.jsonl. A value
	// of 0 selects DefaultBlobThreshold; a negative value disables blobs (all
	// values stored inline).
	BlobThreshold int

	// SyncEveryWrite fsyncs the main log on every write (power-loss durable,
	// but each write pays the hardware fsync, ~ms). When false, appends still
	// go straight to the OS via write(2) — there is no in-process buffer — so
	// a PROCESS crash (panic, kill -9, exit without Close) loses nothing; only
	// an OS crash / power loss can drop the most recent writes.
	SyncEveryWrite bool

	// HintEveryN rewrites the index hint file after this many writes (in
	// addition to on Close and after compaction). A value of 0 disables
	// periodic hint rewrites; the hint is still written on Close.
	HintEveryN int

	// Indexes declares the secondary indexes to maintain. They are rebuilt at
	// Open from the index values persisted in each record, so the same set
	// should be declared on every Open of a store.
	Indexes []IndexDef
}

// ErrClosed is returned when operating on a closed DB.
var ErrClosed = errors.New("nteedb: database is closed")

// DB is an open store. It is safe for concurrent use.
type DB struct {
	opts     Options
	mainPath string
	hintPath string
	metaPath string

	mu      sync.RWMutex
	lock    *os.File           // exclusive flock handle enforcing a single writer process
	main    *mainLog           // append writer for main.jsonl (the main table)
	reader  *os.File           // shared by every record read; read-only so no read path can ever mutate the log
	patcher *os.File           // Incr's in-place counter patches ONLY: writes hold db.mu and never change a record's length
	blobs   map[int]*blobStore // blob side files by generation (see blobRef.Gen)
	curGen  int                // generation receiving new blob appends
	pk      *pkIndex           // in-memory primary-key index
	writes  int                // writes since the last hint rewrite
	hintClean bool             // true when main.jsonl.hint matches live pk/sec state
	dirty   bool               // true when writes or in-place counter patches need Close flush
	closed  bool

	// The compaction gate. While a Compact/Reindex rebuild is in flight,
	// compacting is set and every mutation waits on writable (see lockWrite) —
	// readers (mu.RLock) never look at the flag and stay live throughout; mu
	// is held exclusively only for the rebuild's brief final swap.
	compacting bool
	writable   sync.Cond // Cond.L = &db.mu; broadcast when compacting clears

	// Async periodic hint machinery. The periodic hint rewrite (every
	// HintEveryN writes) runs in a background goroutine off the write path;
	// Close/Compact/range-delete hints stay synchronous checkpoints. Lock
	// order: foreground db.mu → hintMu; the background writer takes hintMu
	// only (never db.mu), so Close can wait on hintWG while holding db.mu.
	hintMu   sync.Mutex     // serializes all hint-file writes (async + sync)
	hintGen  atomic.Uint64  // bumped by every sync hint write; stale-snapshot guard
	hintBusy atomic.Bool    // single-flight: at most one async hint writer
	hintWG   sync.WaitGroup // lets Close wait out an in-flight writer

	// Lazy-TTL reaper. Reads that hit an expired pk entry report the key
	// missing and enqueue it here; a single long-lived goroutine drains the
	// queue in batches and issues durable deletes (tombstone + retraction).
	// Drop-on-full is fine: a dropped request is re-enqueued by the next read
	// hit and Compact/Reindex drop expired records regardless. Lock order:
	// the reaper takes db.mu itself, so Close stops it BEFORE lockWrite (the
	// hint writer's wait-under-mu pattern would deadlock here).
	reapCh   chan reapReq
	reapStop chan struct{}
	reapOnce sync.Once
	reapWG   sync.WaitGroup

	// Secondary indexes (declared via Options.Indexes).
	indexDefs      []IndexDef
	secIndexes     map[string]*secIndex // name -> index
	hasCappedIndex bool                 // true if any declared index has MaxPerValue > 0
	blobSizesKnown bool                 // true when pk.liveBlobBytes reflects every live blob
	prospective    map[string]bool      // indexes not yet back-filled over pre-existing records
	dropped        map[string]ValueKind // soft-dropped indexes still lingering in records
}

// reapReq identifies one expired entry observed by a read: the key plus the
// record offset seen at observation time, so the reaper never deletes a key
// that was rewritten in the meantime (any rewrite gets a new offset).
type reapReq struct {
	key string
	off int64
}

// Open opens (creating if necessary) the store in opts.Dir.
func Open(opts Options) (*DB, error) {
	if opts.Dir == "" {
		return nil, errors.New("nteedb: Options.Dir is required")
	}
	if opts.BlobThreshold == 0 {
		opts.BlobThreshold = DefaultBlobThreshold
	}
	if err := os.MkdirAll(opts.Dir, 0o755); err != nil {
		return nil, err
	}

	// Enforce a single writer process before touching any store file. The lock
	// is released on every failed-Open path below, on Close, and automatically
	// by the kernel if the process dies.
	lock, err := acquireLock(opts.Dir)
	if err != nil {
		return nil, err
	}
	opened := false
	defer func() {
		if !opened {
			_ = lock.Close()
		}
	}()

	db := &DB{
		opts:        opts,
		lock:        lock,
		mainPath:    filepath.Join(opts.Dir, mainFile),
		hintPath:    filepath.Join(opts.Dir, hintFile),
		metaPath:    filepath.Join(opts.Dir, metaFile),
		pk:          newPkIndex(),
		indexDefs:   opts.Indexes,
		secIndexes:  make(map[string]*secIndex, len(opts.Indexes)),
		prospective: make(map[string]bool),
		dropped:     make(map[string]ValueKind),
	}
	db.writable.L = &db.mu
	for _, def := range opts.Indexes {
		if def.Name == "" {
			return nil, errors.New("nteedb: secondary index name is required")
		}
		if _, dup := db.secIndexes[def.Name]; dup {
			return nil, fmt.Errorf("nteedb: duplicate index name %q", def.Name)
		}
		db.secIndexes[def.Name] = newSecIndex(def)
		if def.MaxPerValue > 0 {
			db.hasCappedIndex = true
		}
	}

	// Rebuild the index: load the hint (if any) and replay only the log tail
	// past its watermark; otherwise full-scan. Either way, self-heal a torn tail.
	if err := db.load(); err != nil {
		return nil, err
	}

	// Adopt the declared schema (never rejected) and persist it. An index that is
	// new or kind-changed relative to the prior meta — on a store that already
	// has records — is "prospective": it covers only future writes until Reindex.
	if err := db.adoptSchema(); err != nil {
		return nil, err
	}

	h, err := openMainHandles(db.mainPath, opts.SyncEveryWrite)
	if err != nil {
		return nil, err
	}
	// Open every blob-file generation present (normally one; a crashed Relieve
	// can leave a second). New appends target the highest generation — safe in
	// every crash case, because generation files are only ever deleted by a
	// Relieve that has just rewritten all refs away from them.
	gens, err := discoverBlobGens(opts.Dir)
	if err != nil {
		_ = h.close()
		return nil, err
	}
	cur := 0
	for _, g := range gens {
		if g > cur {
			cur = g
		}
	}
	blobs := make(map[int]*blobStore, len(gens)+1)
	for _, g := range append(gens, cur) { // cur is absent from gens on a fresh store
		if _, ok := blobs[g]; ok {
			continue
		}
		bs, err := openBlobs(blobGenPath(opts.Dir, g))
		if err != nil {
			for _, b := range blobs {
				_ = b.close()
			}
			_ = h.close()
			return nil, err
		}
		blobs[g] = bs
	}
	db.main = h.log
	db.reader = h.reader
	db.patcher = h.patcher
	db.blobs = blobs
	db.curGen = cur

	// Start the lazy-TTL reaper last, so no goroutine leaks on a failed open.
	db.reapCh = make(chan reapReq, 1024)
	db.reapStop = make(chan struct{})
	db.reapWG.Add(1)
	go db.reapLoop()

	opened = true
	return db, nil
}

// load rebuilds the in-memory index. It uses the hint file as a fast path —
// streaming its (sorted) entries directly into pk/secIndexes and replaying
// only the log tail past the hint's watermark — and falls back to a full scan
// if the hint is missing, corrupt, or claims to cover more than the log
// actually contains.
func (db *DB) load() error {
	from := int64(0)
	db.blobSizesKnown = true
	hintOK := false
	hasBlobSize := false
	if info, err := os.Stat(db.mainPath); err == nil {
		db.pk = newPkIndex()
		var covers int64
		covers, hasBlobSize, hintOK = scanIndexHint(db.hintPath, info.Size(), func(he indexHintLine) bool {
			db.pk.load(pkEntry{key: he.Key, off: he.Off, n: he.N, blobSize: he.BlobSize, ix: he.IX, exp: he.Exp})
			if len(he.IX) > 0 {
				db.insertSec(he.Key, he.IX)
			}
			return true
		})
		if hintOK {
			from = covers
			db.blobSizesKnown = hasBlobSize
		} else {
			// Hint missing, corrupt, or ahead of the log: reset and full-scan.
			db.pk = newPkIndex()
			for _, si := range db.secIndexes {
				si.clear()
			}
			db.blobSizesKnown = true
		}
	}
	replayed, err := db.replayTail(from)
	if err != nil {
		return err
	}
	db.hintClean = hintOK && hasBlobSize && !replayed
	return nil
}

// replayTail scans the main log from byte offset `from`, applying each record to
// the index, then truncates any torn final line left by a crash mid-append.
// It reports whether any records were replayed or a torn tail was truncated.
//
// A record whose blob ref points past the end of blobs.dat is treated the same
// as a torn line: writes fsync the blob before appending the referencing main
// record, so a dangling ref can only mean a power loss persisted main-log pages
// that were never acknowledged durable — the record (and everything after it)
// is part of the lost tail.
func (db *DB) replayTail(from int64) (bool, error) {
	blobSizes := map[int]int64{}
	blobSizeOf := func(gen int) int64 {
		if s, ok := blobSizes[gen]; ok {
			return s
		}
		var s int64
		if info, err := os.Stat(blobGenPath(db.opts.Dir, gen)); err == nil {
			s = info.Size()
		}
		blobSizes[gen] = s
		return s
	}
	replayed := false
	end, err := scanMainLogMeta(db.mainPath, from, func(r record, off int64, n int32) error {
		if r.Blob != nil && r.Blob.Off+int64(r.Blob.Size) > blobSizeOf(r.Blob.Gen) {
			return errStopScan // dangling blob ref → start of the torn tail
		}
		replayed = true
		if r.isTombstone() {
			if prev, ok := db.pk.removeEntry(r.Key); ok && len(prev.ix) > 0 {
				db.retractSecEntries(r.Key, prev.ix)
			}
		} else {
			var blobSize int32
			if r.Blob != nil {
				blobSize = r.Blob.Size
			}
			db.applyRecordIndexes(r.Key, off, n, blobSize, r.IX, r.Exp)
		}
		return nil
	})
	if err != nil {
		return false, err
	}
	if info, statErr := os.Stat(db.mainPath); statErr == nil && end < info.Size() {
		if err := os.Truncate(db.mainPath, end); err != nil {
			return false, err
		}
		replayed = true
	}
	return replayed, nil
}

// adoptSchema records the declared index set in meta.json and marks which
// indexes are prospective (new/kind-changed on a store that already has records,
// so not yet covering those older records). Schema changes are never rejected.
func (db *DB) adoptSchema() error {
	prior, priorOK := loadMeta(db.metaPath)
	priorByName := make(map[string]metaIndex, len(prior.Indexes))
	for _, mi := range prior.Indexes {
		priorByName[mi.Name] = mi
	}
	hadData := db.pk.len() > 0

	declared := make(map[string]bool, len(db.indexDefs))
	out := make([]metaIndex, 0, len(db.indexDefs)+len(prior.Indexes))
	for _, def := range db.indexDefs {
		declared[def.Name] = true
		complete := false
		if mi, ok := priorByName[def.Name]; ok && mi.Kind == def.Kind.String() && !mi.Dropped {
			complete = mi.Complete // carry prior completeness forward
		} else {
			// New index, changed kind, or re-added after a drop: complete only
			// if there is no pre-existing data that would need back-filling.
			complete = !hadData
		}
		if !complete {
			db.prospective[def.Name] = true
		}
		out = append(out, metaIndex{Name: def.Name, Kind: def.Kind.String(), Complete: complete})
	}

	// Soft-drop: any prior index no longer declared is kept as a tombstone so
	// its lingering data stays observable and is preserved by Compact until a
	// Reindex purges it.
	for _, mi := range prior.Indexes {
		if declared[mi.Name] {
			continue
		}
		if k, ok := parseKind(mi.Kind); ok {
			db.dropped[mi.Name] = k
		}
		mi.Dropped = true
		out = append(out, mi)
	}
	if priorOK && prior.Version == metaFormatVersion && slices.Equal(prior.Indexes, out) {
		return nil // unchanged schema: avoid redundant temp file + fsync on Open
	}
	return writeMeta(db.metaPath, out)
}

// writeHint is the synchronous hint checkpoint (Close, Compact, range
// delete): it flushes the log so the watermark reflects durable data, then
// atomically rewrites the hint. Bumping hintGen first invalidates any
// in-flight async snapshot so a stale hint can never land after this fresh
// one.
//
// Locking: db.mu must already be held by the caller (the exported entry
// points acquire it via lockWrite); this takes no store lock itself, only
// briefly db.hintMu to serialize with the background hint writer.
func (db *DB) writeHint() error {
	db.hintGen.Add(1)
	if err := db.writeHintCheckpoint(db.main, db.curBlobs(), db.pk, db.main.size, db.blobSizesKnown); err != nil {
		return err
	}
	db.writes = 0
	db.hintClean = true
	db.dirty = false
	return nil
}

// writeHintCheckpoint flushes blobs + main log and atomically writes the hint
// file under db.hintMu. Safe to run outside db.mu when the compaction gate is
// raised (readers run concurrently; writers are parked).
func (db *DB) writeHintCheckpoint(main *mainLog, blobs *blobStore, pk *pkIndex, covers int64, hasBlobSize bool) error {
	db.hintMu.Lock()
	defer db.hintMu.Unlock()
	// Flush blobs first: a main record may reference a blob, so the blob must be
	// durable before the watermark declares that record covered. Only the
	// current generation receives appends; older generations are immutable.
	if blobs != nil {
		if err := blobs.flush(); err != nil {
			return err
		}
	}
	if err := main.flush(); err != nil {
		return err
	}
	return writeIndexHintWithBlobs(db.hintPath, pk, covers, hasBlobSize)
}

// hintSnapshot is a consistent view of everything the background hint writer
// needs, taken under db.mu. pk is an O(1) copy-on-write clone of the primary
// tree — safe to iterate lock-free while the live tree keeps mutating — and
// the ix maps it references are never mutated in place (see refreshSec).
type hintSnapshot struct {
	pk          *pkIndex
	covers      int64
	gen         uint64
	main        *mainLog
	blobs       *blobStore
	path        string
	hasBlobSize bool
}

// maybeWriteHint spawns a background hint rewrite once HintEveryN writes
// have accumulated, so the periodic hint never stalls the caller's Put with
// fsyncs and a full index serialization. Single-flight: while one rewrite is
// in flight, further triggers are skipped and the write counter keeps
// accumulating until the next eligible write. The hint is a disposable
// fast-boot optimization, so everything here is best-effort.
//
// Locking: acquires nothing itself — db.mu must already be held by the
// caller (the exported entry points take it via lockWrite).
func (db *DB) maybeWriteHint() {
	if db.opts.HintEveryN <= 0 || db.writes < db.opts.HintEveryN {
		return
	}
	if !db.hintBusy.CompareAndSwap(false, true) {
		return // one rewrite already in flight; coalesce
	}
	snap := hintSnapshot{
		pk:          db.pk.copy(), // O(1) COW clone — no per-entry copying under the lock
		covers:      db.main.size,
		gen:         db.hintGen.Load(),
		main:        db.main,
		blobs:       db.curBlobs(),
		path:        db.hintPath,
		hasBlobSize: db.blobSizesKnown,
	}
	db.writes = 0
	db.hintWG.Add(1)
	go db.writeHintAsync(snap)
}

// writeHintAsync flushes the data files and writes the snapshotted hint from a
// background goroutine. It never takes db.mu: the flushes are bare fsyncs on
// fds whose Go-side state is only mutated under db.mu, and the snapshot is
// self-contained. Any error (e.g. Compact closed the old fd under us) aborts —
// a missed hint only costs a slower next boot.
func (db *DB) writeHintAsync(snap hintSnapshot) {
	defer db.hintWG.Done()
	defer db.hintBusy.Store(false)

	// Durability ordering as in the sync path: blobs, then log, so covers only
	// ever claims bytes whose referenced blobs are durable too.
	if snap.blobs != nil {
		if err := snap.blobs.flush(); err != nil {
			return
		}
	}
	if err := snap.main.flush(); err != nil {
		return
	}

	db.hintMu.Lock()
	defer db.hintMu.Unlock()
	// A synchronous checkpoint (Close/Compact/range delete) may have written a
	// fresher hint while we were flushing; never clobber it with this stale
	// snapshot.
	if db.hintGen.Load() != snap.gen {
		return
	}
	_ = writeIndexHintWithBlobs(snap.path, snap.pk, snap.covers, snap.hasBlobSize)
}

// lockWrite acquires the exclusive lock for a mutation, waiting out any
// in-flight Compact/Reindex rebuild (Wait releases mu while blocked, so
// readers — and the rebuild itself — proceed meanwhile). Pairs with a plain
// db.mu.Unlock().
func (db *DB) lockWrite() {
	db.mu.Lock()
	for db.compacting {
		db.writable.Wait()
	}
}

// Put stores value under key. Any secondary indexes with an Extract function
// derive their value from the record automatically.
//
// An optional ttl (at most one, positive — else ErrInvalidTTL) gives the key
// a time-to-live: once it elapses the key reads as missing and is lazily
// deleted (see the TTL notes on pkGetLive). A Put WITHOUT a ttl clears any
// existing TTL — the write replaces the record wholesale, Redis SET style.
func (db *DB) Put(key string, value []byte, ttl ...time.Duration) error {
	exp, err := resolveTTL(ttl)
	if err != nil {
		return err
	}
	db.lockWrite()
	defer db.mu.Unlock()
	if db.closed {
		return ErrClosed
	}
	return db.write(key, value, nil, exp)
}

// PutIndexed stores value under key with explicit secondary index values (e.g.
// {"traceId": "abc", "status": 200}). Explicit values take precedence over any
// index Extract function. An unknown index name, a value of the wrong kind, or
// a non-object record value is an error and nothing is written: only JSON
// object values may carry index entries — immediate values (strings, numbers,
// booleans, arrays, binary) are primary-key-only.
//
// The optional ttl behaves exactly as in Put. Note that secondary indexes are
// TTL-unaware: an expired key can appear in ByIndex* results until its lazy
// cleanup runs (record fetches drop it — GetMany reports it missing).
func (db *DB) PutIndexed(key string, value []byte, idx IndexValues, ttl ...time.Duration) error {
	exp, err := resolveTTL(ttl)
	if err != nil {
		return err
	}
	db.lockWrite()
	defer db.mu.Unlock()
	if db.closed {
		return ErrClosed
	}
	return db.write(key, value, idx, exp)
}

// Get returns the value stored under key. ok is false if the key is absent.
//
// Reads stay live during Compact/Reindex: their long rebuild phase only
// raises the compaction gate (which pauses writers — see lockWrite), and mu
// is taken exclusively just for the final file swap — so a read overlapping a
// compaction stalls only for that brief swap. See BenchmarkGetContention and
// TestReadsProceedDuringCompactRewrite.
func (db *DB) Get(key string) (value []byte, ok bool, err error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.closed {
		return nil, false, ErrClosed
	}
	e, ok := db.pkGetLive(key)
	if !ok {
		return nil, false, nil
	}
	val, blob, err := db.readRecordValue(e)
	if err != nil {
		return nil, false, err
	}
	if blob != nil {
		v, err := db.blobReadAt(blob)
		if err != nil {
			return nil, false, err
		}
		return v, true, nil
	}
	return val, true, nil
}

// GetMany returns the values for keys, aligned to the input order: values[i] is
// the value for keys[i] and found[i] reports whether that key existed (a missing
// key yields found[i]=false, values[i]=nil). It reads every record under a
// single read-lock — the batched counterpart to Get for callers (e.g. a
// records-by-index search) that resolve many keys at once.
//
// Note: the reads are intentionally sequential. A goroutine fan-out measured
// 2–3× slower — a cached pread is cheaper than the coordination overhead, and
// the batch cost sits in the FFI/JSON layers, not these reads.
func (db *DB) GetMany(keys []string) (values [][]byte, found []bool, err error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.closed {
		return nil, nil, ErrClosed
	}
	values = make([][]byte, len(keys))
	found = make([]bool, len(keys))
	var scratch []byte
	var now int64
	nowSet := false
	for i, key := range keys {
		e, ok := db.pk.get(key)
		if !ok {
			continue
		}
		if e.exp != 0 {
			if !nowSet {
				now = nowMillis()
				nowSet = true
			}
			if e.expiredAt(now) {
				db.reapAsync(e)
				continue
			}
		}
		val, blob, err := db.readRecordValueWithBuf(e, &scratch)
		if err != nil {
			return nil, nil, err
		}
		if blob != nil {
			v, err := db.blobReadAt(blob)
			if err != nil {
				return nil, nil, err
			}
			values[i], found[i] = v, true
			continue
		}
		values[i], found[i] = val, true
	}
	return values, found, nil
}

// useBlobFor reports whether a value of the given size should be stored in the
// blob side file rather than inline. A non-positive BlobThreshold disables blobs.
func (db *DB) useBlobFor(size int) bool {
	return db.opts.BlobThreshold > 0 && size >= db.opts.BlobThreshold
}

// Stats is a point-in-time snapshot of store size.
type Stats struct {
	Records   int   `json:"records"`   // live records (primary keys)
	MainBytes int64 `json:"mainBytes"` // main.jsonl size — includes dead records until Compact
	BlobBytes int64 `json:"blobBytes"` // blobs.dat size — includes orphaned blobs
}

// Stats returns the store's live record count and on-disk file sizes. Cheap:
// every value is already tracked in memory (no I/O, no scans).
func (db *DB) Stats() Stats {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.closed {
		return Stats{}
	}
	s := Stats{Records: db.pk.len()}
	if db.main != nil {
		s.MainBytes = db.main.size
	}
	for _, bs := range db.blobs {
		s.BlobBytes += bs.size
	}
	return s
}

// LiveBytes returns the total size of the live record lines in main.jsonl —
// the size Compact would shrink the log to (blob contents not included).
// Together with Stats().MainBytes it yields the dead-space ratio that
// auto-compaction policies need: dead = MainBytes - LiveBytes. O(1): tracked
// incrementally in the primary index; no I/O, no scans.
func (db *DB) LiveBytes() int64 {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.closed {
		return 0
	}
	return db.pk.liveBytes
}

// Has reports whether key is present without reading its value. Note the
// asymmetry with ByIndexHas: secondary indexes are TTL-unaware, so an
// expired key can still answer true there until its lazy cleanup runs.
func (db *DB) Has(key string) bool {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.closed {
		return false
	}
	_, ok := db.pkGetLive(key)
	return ok
}

// Delete removes key. Deleting an absent key is a no-op.
func (db *DB) Delete(key string) error {
	db.lockWrite()
	defer db.mu.Unlock()
	if db.closed {
		return ErrClosed
	}
	if _, ok := db.pk.get(key); !ok {
		return nil
	}
	if err := db.deleteLocked(key); err != nil {
		return err
	}
	db.maybeWriteHint()
	return nil
}

// deleteLocked appends a tombstone for key and removes it from the in-memory
// indexes in a single primary-index deletion. Shared by Delete, MaxPerValue
// eviction, expired-counter cleanup, and the TTL reaper.
//
// Locking: acquires nothing itself — db.mu (write) must already be held and
// db.closed already checked by the caller.
func (db *DB) deleteLocked(key string) error {
	if _, _, err := db.main.append(record{Key: key, Deleted: true}); err != nil {
		return err
	}
	if prev, ok := db.pk.removeEntry(key); ok && len(prev.ix) > 0 {
		db.retractSecEntries(key, prev.ix)
	}
	db.writes++
	db.hintClean = false
	db.dirty = true
	return nil
}

// pkGetLive is pk.get plus the lazy TTL check: an entry whose expiry has
// passed reads as missing and is handed to the reaper for durable cleanup.
// Safe under either db.mu mode (the enqueue never blocks).
func (db *DB) pkGetLive(key string) (pkEntry, bool) {
	e, ok := db.pk.get(key)
	if !ok {
		return pkEntry{}, false
	}
	if e.exp != 0 && e.expiredAt(nowMillis()) {
		db.reapAsync(e)
		return pkEntry{}, false
	}
	return e, true
}

// reapAsync queues an expired entry for the reaper without ever blocking a
// read: when the queue is full the request is simply dropped — the next hit
// re-enqueues it, and Compact/Reindex drop expired records regardless.
func (db *DB) reapAsync(e pkEntry) {
	select {
	case db.reapCh <- reapReq{key: e.key, off: e.off}:
	default:
	}
}

// reapLoop is the single lazy-TTL reaper goroutine: it drains queued expiry
// observations in batches and deletes them under one lock acquisition (and,
// in durable mode, one flush per batch rather than per key).
func (db *DB) reapLoop() {
	defer db.reapWG.Done()
	for {
		select {
		case <-db.reapStop:
			return
		case r := <-db.reapCh:
			batch := []reapReq{r}
			// Drain whatever else is already queued, bounded per cycle.
		drain:
			for len(batch) < 64 {
				select {
				case more := <-db.reapCh:
					batch = append(batch, more)
				default:
					break drain
				}
			}
			db.reapBatch(batch)
		}
	}
}

// reapBatch durably deletes the still-expired entries of one drain cycle.
func (db *DB) reapBatch(batch []reapReq) {
	db.lockWrite()
	defer db.mu.Unlock()
	if db.closed {
		return
	}
	now := nowMillis()
	reaped := false
	for _, r := range batch {
		e, ok := db.pk.get(r.key)
		if !ok || e.off != r.off {
			continue // deleted or rewritten since the observation (anti-ABA)
		}
		if !e.expiredAt(now) {
			continue // rewritten with a fresh TTL at the same offset epoch
		}
		if err := db.deleteLocked(r.key); err != nil {
			return // I/O trouble: stop; remaining entries retry on next hit
		}
		reaped = true
	}
	if !reaped {
		return
	}
	if db.opts.SyncEveryWrite {
		_ = db.main.flush() // one flush per batch, not per tombstone
	}
	db.maybeWriteHint()
}

// PrefixScan returns, in sorted order, every key beginning with prefix. An empty
// prefix returns all keys.
func (db *DB) PrefixScan(prefix string) ([]string, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.closed {
		return nil, ErrClosed
	}
	var keys []string
	var now int64
	nowSet := false
	db.pk.ascendFrom(prefix, func(e pkEntry) bool {
		if !strings.HasPrefix(e.key, prefix) {
			return false
		}
		if e.exp != 0 {
			if !nowSet {
				now = nowMillis()
				nowSet = true
			}
			if e.expiredAt(now) {
				db.reapAsync(e)
				return true
			}
		}
		keys = append(keys, e.key)
		return true
	})
	return keys, nil
}

// curBlobs returns the blob store new appends go to (current generation).
func (db *DB) curBlobs() *blobStore { return db.blobs[db.curGen] }

// blobReadAt resolves a blob ref against its generation's store.
func (db *DB) blobReadAt(ref *blobRef) ([]byte, error) {
	bs := db.blobs[ref.Gen]
	if bs == nil {
		return nil, fmt.Errorf("nteedb: blob generation %d missing (ref off=%d size=%d)", ref.Gen, ref.Off, ref.Size)
	}
	return bs.readAt(*ref)
}

// readBufPool recycles pread scratch buffers for records larger than the stack
// fast-path threshold (512 B) so concurrent Gets avoid heap churn.
var readBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, 4096)
		return &b
	},
}

const maxPooledReadBuf = 128 << 10

// readRecordValue reads only the value (or blob ref) for e from the main log,
// recycling the pread scratch buffer via readBufPool to avoid per-Get heap churn.
func (db *DB) readRecordValue(e pkEntry) ([]byte, *blobRef, error) {
	bp := readBufPool.Get().(*[]byte)
	buf := *bp
	if cap(buf) < int(e.n) {
		buf = make([]byte, e.n)
	} else {
		buf = buf[:e.n]
	}
	_, err := db.reader.ReadAt(buf, e.off)
	if err != nil {
		if cap(buf) <= maxPooledReadBuf {
			*bp = buf[:0]
			readBufPool.Put(bp)
		}
		return nil, nil, err
	}
	val, blob, err := unmarshalRecordValue(bytes.TrimSuffix(buf, []byte{'\n'}))
	if cap(buf) <= maxPooledReadBuf {
		*bp = buf[:0]
		readBufPool.Put(bp)
	}
	return val, blob, err
}

// readRecordValueWithBuf reads the value (or blob ref) for e reusing *scratch.
func (db *DB) readRecordValueWithBuf(e pkEntry, scratch *[]byte) ([]byte, *blobRef, error) {
	buf := *scratch
	if cap(buf) < int(e.n) {
		buf = make([]byte, e.n)
	} else {
		buf = buf[:e.n]
	}
	*scratch = buf
	if _, err := db.reader.ReadAt(buf, e.off); err != nil {
		return nil, nil, err
	}
	return unmarshalRecordValue(bytes.TrimSuffix(buf, []byte{'\n'}))
}

// readRecord reads and decodes the record located by e from the main log.
func (db *DB) readRecord(e pkEntry) (record, error) {
	buf := make([]byte, e.n)
	if _, err := db.reader.ReadAt(buf, e.off); err != nil {
		return record{}, err
	}
	return unmarshalRecord(bytes.TrimSuffix(buf, []byte{'\n'}))
}

// Close flushes pending state and releases resources. The DB must not be used
// afterward.
func (db *DB) Close() error {
	// Stop the TTL reaper BEFORE taking db.mu: unlike the hint writer, the
	// reaper acquires db.mu itself, so waiting for it under the lock would
	// deadlock. An in-flight batch completes (durably) before we proceed.
	db.reapOnce.Do(func() {
		if db.reapStop != nil {
			close(db.reapStop)
		}
	})
	db.reapWG.Wait()

	// lockWrite waits out an in-flight compaction rebuild: Close must not
	// tear down file handles the rebuild is still reading.
	db.lockWrite()
	defer db.mu.Unlock()
	if db.closed {
		return nil
	}
	db.closed = true

	// Wait out any in-flight background hint writer before closing the file
	// handles it flushes. Safe while holding db.mu: the writer never takes it.
	db.hintWG.Wait()

	var err error
	if db.main != nil {
		if !db.hintClean {
			// Write a final hint so the next boot is fast (this also flushes the log).
			if e := db.writeHint(); e != nil {
				err = e
			}
		} else if db.dirty {
			// In-place counter patches keep the hint valid; only flush the log.
			if e := db.main.flush(); e != nil {
				err = e
			}
		}
	}
	if e := (mainHandles{log: db.main, reader: db.reader, patcher: db.patcher}).close(); e != nil && err == nil {
		err = e
	}
	for _, bs := range db.blobs {
		if e := bs.close(); e != nil && err == nil {
			err = e
		}
	}
	// Release the single-writer lock last, once the store's files are closed.
	if db.lock != nil {
		if e := db.lock.Close(); e != nil && err == nil {
			err = e
		}
	}
	return err
}
