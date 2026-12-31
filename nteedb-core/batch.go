package nteedb

import (
	"fmt"
	"time"
)

// PutItem is one record in a PutBatch call.
type PutItem struct {
	Key   string
	Value []byte
	IX    IndexValues   // optional explicit secondary-index values
	TTL   time.Duration // optional time-to-live; 0 = none (negative is an error)
}

// PutBatch applies items in array order under a single lock acquisition — the
// bulk counterpart to Put/PutIndexed for imports and other high-volume writes.
// It amortizes the per-write costs: one lock, chunked main-log writes with a
// single fsync at the end in durable mode, one MaxPerValue enforcement pass
// over the touched index values, and one hint trigger.
//
// Failure semantics: every item's index values are validated up front, so an
// invalid item fails the whole batch with nothing written. A mid-batch I/O
// error (e.g. disk full) leaves the items before it applied — the same outcome
// as issuing sequential Puts. When PutBatch returns nil, every record has been
// appended (and fsynced, in durable mode).
func (db *DB) PutBatch(items []PutItem) error {
	db.lockWrite()
	defer db.mu.Unlock()
	if db.closed {
		return ErrClosed
	}
	if len(items) == 0 {
		return nil
	}

	// Pass 1 — validate everything before writing anything. The self-eviction
	// check runs against pre-batch state: it catches a key that sorts below an
	// EXISTING full group. Items within one batch may still evict each other —
	// that is normal retention (the cap keeps the highest keys of the batch).
	ixs := make([]map[string]any, len(items))
	exps := make([]int64, len(items))
	var now int64
	nowSet := false
	hasBlobs := false
	for i, it := range items {
		ix, err := db.buildIndexValues(it.Key, it.Value, it.IX)
		if err != nil {
			return fmt.Errorf("nteedb: batch item %d (%q): %w", i, it.Key, err)
		}
		if db.hasCappedIndex && len(ix) > 0 {
			if err := db.checkSelfEviction(it.Key, ix); err != nil {
				return fmt.Errorf("nteedb: batch item %d: %w", i, err)
			}
		}
		if it.TTL < 0 {
			return fmt.Errorf("nteedb: batch item %d (%q): %w", i, it.Key, ErrInvalidTTL)
		}
		if it.TTL > 0 {
			if !nowSet {
				now = nowMillis()
				nowSet = true
			}
			exps[i] = now + it.TTL.Milliseconds()
		}
		ixs[i] = ix
		if db.useBlobFor(len(it.Value)) {
			hasBlobs = true
		}
	}

	// Pass 2a — write all blobs in this batch first and fsync the blob file
	// once before appending any referencing main-log records (blob-before-log
	// durability invariant, amortized across the whole batch).
	var blobRefs []blobRef
	if hasBlobs {
		blobRefs = make([]blobRef, len(items))
		bs := db.curBlobs()
		for i, it := range items {
			if !db.useBlobFor(len(it.Value)) {
				continue
			}
			ref, err := bs.append(it.Value)
			if err != nil {
				return fmt.Errorf("nteedb: batch item %d (%q): %w", i, it.Key, err)
			}
			ref.Gen = db.curGen
			blobRefs[i] = ref
		}
		if err := bs.flush(); err != nil {
			return err
		}
	}

	// Pass 2b — marshal records into a bounded chunk buffer (64 KiB) so
	// syscalls are amortized without unbounded peak RAM on massive batches.
	// In-memory indexes are updated after each chunk's Write succeeds.
	type pendingEntry struct {
		idx      int
		relOff   int64
		n        int32
		blobSize int32
	}
	buf := make([]byte, 0, batchWriteChunkBytes)
	pending := make([]pendingEntry, 0, min(len(items), 512))
	flushChunk := func() error {
		if len(buf) == 0 {
			return nil
		}
		baseOff, err := db.main.writeRaw(buf)
		if err != nil {
			return err
		}
		for _, p := range pending {
			db.applyRecordIndexes(items[p.idx].Key, baseOff+p.relOff, p.n, p.blobSize, ixs[p.idx], exps[p.idx])
		}
		if cap(buf) > 4*batchWriteChunkBytes {
			buf = make([]byte, 0, batchWriteChunkBytes)
		} else {
			buf = buf[:0]
		}
		pending = pending[:0]
		return nil
	}

	for i, it := range items {
		var rec record
		var blobSize int32
		if hasBlobs && db.useBlobFor(len(it.Value)) {
			ref := blobRefs[i]
			blobSize = ref.Size
			rec = record{Key: it.Key, Blob: &ref, IX: ixs[i], Exp: exps[i]}
		} else {
			rec = record{Key: it.Key, Value: it.Value, IX: ixs[i], Exp: exps[i]}
		}
		relOff := int64(len(buf))
		var err error
		buf, err = appendRecordJSON(buf, rec)
		if err != nil {
			return fmt.Errorf("nteedb: batch item %d (%q): %w", i, it.Key, err)
		}
		buf = append(buf, '\n')
		pending = append(pending, pendingEntry{
			idx:      i,
			relOff:   relOff,
			n:        int32(int64(len(buf)) - relOff),
			blobSize: blobSize,
		})
		if len(buf) >= batchWriteChunkBytes {
			if err := flushChunk(); err != nil {
				return fmt.Errorf("nteedb: batch item %d (%q): %w", i, it.Key, err)
			}
		}
	}
	if err := flushChunk(); err != nil {
		return err
	}

	// Pass 3 — enforce MaxPerValue once per distinct touched (index, value)
	// pair, skipped completely when no declared index is capped.
	if db.hasCappedIndex {
		type cappedKey struct {
			name string
			val  any
		}
		seen := make(map[cappedKey]struct{})
		for _, ix := range ixs {
			for name, val := range ix {
				si := db.secIndexes[name]
				if si == nil || si.max <= 0 {
					continue
				}
				k := cappedKey{name: name, val: val}
				if _, done := seen[k]; done {
					continue
				}
				seen[k] = struct{}{}
				if err := db.enforceMaxPerValueOne(si, val); err != nil {
					return err
				}
			}
		}
	}

	// Durable mode: one flush for the whole batch (blobs were already flushed
	// above if any were written).
	if db.opts.SyncEveryWrite {
		if err := db.main.flush(); err != nil {
			return err
		}
	}

	db.writes += len(items)
	db.hintClean = false
	db.dirty = true
	db.maybeWriteHint()
	return nil
}
