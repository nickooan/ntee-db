package nteedb

// Range deletes remove a contiguous span of primary keys in one pass. Keys are
// compared lexically (Go string order) over the whole key, so callers control
// what a range means via their key design (e.g. a zero-padded, time-ordered
// suffix makes "less than cutoff" mean "older than cutoff").
//
// Like Delete, each removed key gets a tombstone appended to the log, so the
// deletion is durable and crash-safe; the in-memory primary and secondary
// indexes are trimmed, and one hint rewrite snapshots the trimmed state. The
// on-disk log is not reclaimed here — that is Compact's job.

// RemoveByPkLess deletes every key strictly less than cutoff (the cutoff key
// itself is kept). It returns the number of keys removed.
func (db *DB) RemoveByPkLess(cutoff string) (int, error) {
	db.lockWrite()
	defer db.mu.Unlock()
	if db.closed {
		return 0, ErrClosed
	}
	var doomed []pkEntry
	db.pk.scan(func(e pkEntry) bool {
		if e.key >= cutoff {
			return false
		}
		doomed = append(doomed, e)
		return true
	})
	return db.removePkEntries(doomed)
}

// RemoveByPkGreater deletes every key strictly greater than cutoff (the cutoff
// key itself is kept). It returns the number of keys removed.
func (db *DB) RemoveByPkGreater(cutoff string) (int, error) {
	db.lockWrite()
	defer db.mu.Unlock()
	if db.closed {
		return 0, ErrClosed
	}
	var doomed []pkEntry
	db.pk.ascendFrom(cutoff, func(e pkEntry) bool {
		if e.key > cutoff {
			doomed = append(doomed, e)
		}
		return true
	})
	return db.removePkEntries(doomed)
}

// removePkEntries removes the given primary entries (snapshotted by the
// caller — they must not alias live tree state), retracting their secondary
// entries directly via each entry's ix and appending tombstones in bounded
// chunks.
//
// Locking: acquires nothing itself — db.mu must already be held by the
// caller (RemoveByPkLess/RemoveByPkGreater take it via lockWrite).
func (db *DB) removePkEntries(doomed []pkEntry) (int, error) {
	if len(doomed) == 0 {
		return 0, nil
	}

	// Append all tombstones first in bounded 64 KiB chunks, before any
	// in-memory change. A mid-loop write failure then leaves the in-memory
	// indexes untouched, and the log (the source of truth) still converges on
	// the next replay — matching Delete's append-then-mutate ordering.
	// writeHint() below fsyncs db.main, so per-tombstone fsyncs are avoided.
	buf := make([]byte, 0, min(len(doomed)*32, batchWriteChunkBytes))
	for _, e := range doomed {
		var err error
		buf, err = appendRecordJSON(buf, record{Key: e.key, Deleted: true})
		if err != nil {
			return 0, err
		}
		buf = append(buf, '\n')
		if len(buf) >= batchWriteChunkBytes {
			if _, err := db.main.writeRaw(buf); err != nil {
				return 0, err
			}
			buf = buf[:0]
		}
	}
	if len(buf) > 0 {
		if _, err := db.main.writeRaw(buf); err != nil {
			return 0, err
		}
	}

	// Retract each doomed key's secondary entries directly from e.ix (O(k log n)
	// per key instead of scanning every secondary index) and remove from pk.
	for _, e := range doomed {
		if len(e.ix) > 0 {
			db.retractSecEntries(e.key, e.ix)
		}
		db.pk.removeEntry(e.key)
	}

	// Force a hint rewrite so the trimmed state is the fast-boot snapshot and
	// covers advances past the tombstones we just appended (also flushes main).
	db.writes += len(doomed)
	db.hintClean = false
	db.dirty = true
	if err := db.writeHint(); err != nil {
		return 0, err
	}
	return len(doomed), nil
}
