package nteedb

import (
	"bytes"
	"errors"
	"math"
	"time"
)

// ErrNotCounter is returned by Incr when the key holds a value that was not
// written as a counter (plain Put values, blobs, documents — any non-counter
// type). Counters are int64-only and created only by Incr itself; an existing
// value is never reinterpreted as a number.
var ErrNotCounter = errors.New("nteedb: key holds a non-counter value")

// ErrCounterOverflow is returned when an increment would take the counter
// past the int64 range. The stored value is left unchanged.
var ErrCounterOverflow = errors.New("nteedb: counter overflows int64")

// ErrNegativeAmount is returned by Topup and Take when given a negative
// amount. Their amounts are magnitudes with a fixed direction; a negative
// amount would silently invert the guard's meaning.
var ErrNegativeAmount = errors.New("nteedb: amount must be non-negative")

// counterWidth is the exact on-disk size of a counter value: an explicit sign
// character followed by 19 zero-padded digits (int64's max and min magnitudes
// are both 19 digits). Every int64 has exactly one such form, which is what
// makes same-offset in-place replacement safe: an increment never shifts a
// byte, and even a torn write can only mix old/new sign/digit characters —
// still a structurally valid JSON string, so crash recovery is never tricked
// into truncating records that follow it. Floats are excluded by design:
// they have no bounded canonical text form and drift under repeated adds.
const counterWidth = 20

// formatCounter renders v in the fixed-width counter form.
func formatCounter(v int64) []byte {
	b := make([]byte, counterWidth)
	formatCounterInto(b, v)
	return b
}

// formatCounterInto writes v in the fixed-width counter form into dst
// (which must have len >= counterWidth), avoiding a heap allocation on the
// in-place patch fast path.
func formatCounterInto(dst []byte, v int64) {
	sign := byte('+')
	mag := uint64(v)
	if v < 0 {
		sign = '-'
		mag = uint64(-(v + 1)) + 1 // negate without overflowing on MinInt64
	}
	dst[0] = sign
	for i := counterWidth - 1; i >= 1; i-- {
		dst[i] = byte('0' + mag%10)
		mag /= 10
	}
}

// parseCounter parses the fixed-width counter form. ok is false for anything
// that is not exactly a sign character plus 19 digits within int64 range.
func parseCounter(b []byte) (int64, bool) {
	if len(b) != counterWidth || (b[0] != '+' && b[0] != '-') {
		return 0, false
	}
	var mag uint64
	for _, c := range b[1:] {
		if c < '0' || c > '9' {
			return 0, false
		}
		mag = mag*10 + uint64(c-'0')
	}
	// 19 digits max out at 9999999999999999999 < 2^64, so mag cannot have
	// wrapped; only the int64 bound needs checking.
	if b[0] == '+' {
		if mag > math.MaxInt64 {
			return 0, false
		}
		return int64(mag), true
	}
	if mag > uint64(math.MaxInt64)+1 {
		return 0, false
	}
	return -int64(mag-1) - 1, true // negate without overflowing on MinInt64
}

// Incr atomically adds delta (negative to decrement) to the int64 counter at
// key and returns the new value. A missing key initializes to 0 before delta
// is applied. Counters are a distinct value type: Incr on a key holding any
// other value returns ErrNotCounter, and a Put on a counter key demotes it to
// a plain value. An increment past the int64 range returns ErrCounterOverflow
// and leaves the value unchanged.
//
// Counters never participate in secondary indexes — like every immediate
// value they are primary-key-only (find them by key or prefix scan). Because
// nothing derives state from a counter's value, and the value is stored in a
// fixed-width form (see counterWidth), an increment overwrites the digits in
// place: no log growth, no index churn. Only initialization (and the
// defensive format-mismatch path) appends a record.
//
// The optional ttl (at most one, positive) is applied ONLY when this call
// creates the key — an existing counter's expiry is preserved untouched, and
// an expired counter is deleted and recreated fresh (restarting the window
// with the new ttl). That is the fixed-window rate-limit primitive:
// Incr(w, 1, time.Minute) arms a one-minute window on its first request,
// counts within it, and restarts at 1 once it lapses.
func (db *DB) Incr(key string, delta int64, ttl ...time.Duration) (int64, error) {
	createExp, err := resolveTTL(ttl)
	if err != nil {
		return 0, err
	}
	db.lockWrite()
	defer db.mu.Unlock()
	if db.closed {
		return 0, ErrClosed
	}
	return db.incr(key, delta, createExp)
}

// incr is Incr's overflow-checked increment step over counterUpdate.
//
// Locking: acquires nothing itself — db.mu must already be held by the
// caller (Incr takes it via lockWrite).
func (db *DB) incr(key string, delta int64, createExp int64) (int64, error) {
	next, _, err := db.counterUpdate(key, createExp, func(cur int64) (int64, bool, error) {
		if (delta > 0 && cur > math.MaxInt64-delta) || (delta < 0 && cur < math.MinInt64-delta) {
			return 0, false, ErrCounterOverflow
		}
		return cur + delta, true, nil
	})
	return next, err
}

// Topup atomically adds up to amount (which must be >= 0) to the int64
// counter at key, clamped so the value never exceeds max, and returns how
// much of amount did NOT fit: 0 means the full amount applied, a positive
// overflow means the counter was filled to max (or already at/above it) and
// that many units were left over. A missing key is treated as 0: a topup
// that adds anything creates it, one that adds nothing (overflow == amount,
// or a zero amount) writes nothing. A counter already above max is left
// unchanged — Topup only ever adds.
//
// On any error the returned count is -1, never 0 — the number alone
// distinguishes error (-1), fully applied (0), and clamped (> 0).
//
// The optional ttl is applied only when this call creates the key (see Incr).
func (db *DB) Topup(key string, amount, max int64, ttl ...time.Duration) (int64, error) {
	if amount < 0 {
		return -1, ErrNegativeAmount
	}
	createExp, err := resolveTTL(ttl)
	if err != nil {
		return -1, err
	}
	db.lockWrite()
	defer db.mu.Unlock()
	if db.closed {
		return -1, ErrClosed
	}
	var overflow int64
	_, _, err = db.counterUpdate(key, createExp, func(cur int64) (int64, bool, error) {
		var applied int64
		switch {
		case cur >= max:
			applied = 0
		case cur > math.MaxInt64-amount || cur+amount > max:
			// Partial fill to max. max-cur cannot overflow in either arm:
			// the first implies cur >= 1 (amount <= MaxInt64), and in both
			// the room max-cur is positive and below amount <= MaxInt64.
			applied = max - cur
		default:
			applied = amount
		}
		overflow = amount - applied
		if applied == 0 {
			return 0, false, nil
		}
		return cur + applied, true, nil
	})
	if err != nil {
		return -1, err
	}
	return overflow, nil
}

// Take atomically subtracts amount (which must be >= 0) from the int64
// counter at key only if the result stays >= left, and reports whether it
// applied. A missing key is treated as 0, so a take of more than 0-left
// reports false without creating the key. A difference that would leave the
// int64 range is necessarily below left, so it reports false rather than an
// error.
//
// The optional ttl is applied only when this call creates the key (see Incr).
func (db *DB) Take(key string, amount, left int64, ttl ...time.Duration) (bool, error) {
	if amount < 0 {
		return false, ErrNegativeAmount
	}
	createExp, err := resolveTTL(ttl)
	if err != nil {
		return false, err
	}
	db.lockWrite()
	defer db.mu.Unlock()
	if db.closed {
		return false, ErrClosed
	}
	_, applied, err := db.counterUpdate(key, createExp, func(cur int64) (int64, bool, error) {
		if cur < math.MinInt64+amount { // cur-amount underflows: certainly < left
			return 0, false, nil
		}
		next := cur - amount
		if next < left {
			return 0, false, nil
		}
		return next, true, nil
	})
	return applied, err
}

// counterUpdate reads the counter at key (missing, deleted, or EXPIRED reads
// as 0), asks step for the next value, and — when step applies — writes it
// through the same in-place-patch / append machinery Incr uses. When step
// declines (apply false), nothing is written: no append, no pk entry for a
// missing key, no write/hint bookkeeping. createExp arms an expiry only on
// the create path; a live counter keeps its existing expiry across both the
// in-place patch and the append fallback.
//
// Locking: acquires nothing itself — db.mu must already be held by the
// caller (Incr/Topup/Take take it via lockWrite before calling in; the step
// closure therefore also runs under the write lock, which is what makes the
// read-check-write atomic). Holding the write lock is also why an expired
// counter is cleaned up inline here rather than via the async reaper.
func (db *DB) counterUpdate(key string, createExp int64, step func(cur int64) (next int64, apply bool, err error)) (int64, bool, error) {
	e, ok := db.pk.get(key)
	if ok && e.exp != 0 && e.expiredAt(nowMillis()) {
		// The window lapsed: durably delete the stale counter and fall into
		// the create path, so the count restarts from 0 with a fresh expiry.
		if err := db.deleteLocked(key); err != nil {
			return 0, false, err
		}
		ok = false
	}
	if !ok {
		// Missing (or previously deleted — tombstones drop the pk entry):
		// treat as 0; an applied step creates the entry via the append path.
		next, apply, err := step(0)
		if err != nil || !apply {
			return next, false, err
		}
		return next, true, db.incrAppend(key, next, createExp)
	}

	// Read raw record line into a pooled scratch buffer (avoiding per-call
	// heap allocs and json.Unmarshal/json.Marshal round-trips).
	bp := readBufPool.Get().(*[]byte)
	raw := *bp
	if cap(raw) < int(e.n) {
		raw = make([]byte, e.n)
	} else {
		raw = raw[:e.n]
	}
	defer func() {
		if cap(raw) <= maxPooledReadBuf {
			*bp = raw[:0]
			readBufPool.Put(bp)
		}
	}()
	if _, err := db.reader.ReadAt(raw, e.off); err != nil {
		return 0, false, err
	}
	line := bytes.TrimSuffix(raw, []byte{'\n'})

	// Fast zero-alloc path: scan top-level JSON fields directly in the raw
	// on-disk bytes to verify the counter flag and locate the 20-byte value.
	if valStart, valLen, isCounter, hasBlob, hasV, scanned := scanCounterLine(line); scanned {
		if hasBlob || !isCounter {
			return 0, false, ErrNotCounter
		}
		if !hasV && valLen == counterWidth {
			cur, pok := parseCounter(line[valStart : valStart+counterWidth])
			if !pok {
				return 0, false, ErrNotCounter // flag set but bytes malformed: refuse to touch
			}
			next, apply, err := step(cur)
			if err != nil || !apply {
				return next, false, err
			}
			if len(e.ix) == 0 {
				var cbuf [counterWidth]byte
				formatCounterInto(cbuf[:], next)
				if _, err := db.patcher.WriteAt(cbuf[:], e.off+int64(valStart)); err != nil {
					return 0, false, err
				}
				db.dirty = true
				if db.opts.SyncEveryWrite {
					if err := db.patcher.Sync(); err != nil {
						return 0, false, err
					}
					db.dirty = false
				}
				return next, true, nil
			}
			return next, true, db.incrAppend(key, next, e.exp)
		}
	}

	// Fallback path for non-compact JSON, legacy base64 counters, or malformed
	// records: full decode + append rewrite.
	rec, err := unmarshalRecord(line)
	if err != nil {
		return 0, false, err
	}
	if rec.Blob != nil || !rec.Counter {
		return 0, false, ErrNotCounter
	}
	cur, ok := parseCounter(rec.Value)
	if !ok {
		return 0, false, ErrNotCounter // flag set but bytes malformed: refuse to touch
	}
	next, apply, err := step(cur)
	if err != nil || !apply {
		return next, false, err
	}
	return next, true, db.incrAppend(key, next, e.exp) // preserve the live TTL
}

// incrAppend appends the counter's new value as a fresh record. Counters
// are pure key:value pairs — no secondary index derivation, no eviction
// bookkeeping — so this is a bare append with the counter flag set (nil ix
// also retracts any stale index entries if a legacy record carried them).
// exp carries the counter's expiry (0 = none) into the rewritten record.
//
// Locking: acquires nothing itself — db.mu must already be held by the
// caller (reached only from counterUpdate, under the write lock).
func (db *DB) incrAppend(key string, v int64, exp int64) error {
	if err := db.appendRecord(key, formatCounter(v), nil, exp, db.opts.SyncEveryWrite, true); err != nil {
		return err
	}
	db.writes++
	db.hintClean = false
	db.dirty = true
	db.maybeWriteHint()
	return nil
}
