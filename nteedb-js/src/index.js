// Ergonomic Node.js wrapper around the nteedb C-shared library.
import { fns, readEnvelope, callAsync } from "./native.js"

// Normalize a put value: a Buffer or string passes through unchanged (raw bytes
// / verbatim text — no double-encoding), and anything else (object, array,
// number, boolean, null) is JSON-serialized. Lets callers store objects
// directly without a manual JSON.stringify.
function toStorable(value) {
  if (Buffer.isBuffer(value) || typeof value === "string") return value
  if (value === undefined) {
    // JSON.stringify(undefined) is undefined, which would surface later as a
    // cryptic Buffer.from error (put) or silently store empty (putMany).
    throw new TypeError(
      "nteedb: value is undefined (store null explicitly if intended)",
    )
  }
  return JSON.stringify(value)
}

// Normalize an optional ttlMs argument for the FFI layer: undefined → 0
// (no TTL); anything else must be a positive safe integer.
function ttlArg(ttlMs) {
  if (ttlMs === undefined) return 0
  if (!Number.isSafeInteger(ttlMs) || ttlMs <= 0) {
    throw new TypeError("nteedb: ttlMs must be a positive safe integer")
  }
  return ttlMs
}

// Decode one element of the inline-JSON read envelope: a parsed JSON value
// (already an object/array/scalar from the single envelope parse), a Buffer for
// a binary/non-JSON value ("v"), or null when the key is absent. A found value
// with neither field is an empty (non-JSON) value → an empty Buffer.
function decodeJson(rec) {
  if (!rec || !rec.found) return null
  if (rec.json !== undefined) return rec.json
  if (rec.v !== undefined) return Buffer.from(rec.v, "base64")
  return Buffer.alloc(0)
}

// Map the records read envelope (each row is a key plus the decodeJson value
// fields) to { key, value } records. Absent keys yield a null value.
function toRecords(recs) {
  if (!recs || recs.length === 0) return []
  const n = recs.length
  const out = new Array(n)
  for (let i = 0; i < n; i++) {
    const rec = recs[i]
    out[i] = { key: rec.key, value: decodeJson(rec) }
  }
  return out
}

function decodeManyJson(res) {
  if (!res || res.length === 0) return []
  const n = res.length
  const out = new Array(n)
  for (let i = 0; i < n; i++) {
    out[i] = decodeJson(res[i])
  }
  return out
}

const isTrue = (r) => r === true
const orEmpty = (r) => r ?? []

/**
 * NteeDB is an open handle to a store. Construct via NteeDB.open().
 */
export class NteeDB {
  #h
  #closed = false

  constructor(handle) {
    this.#h = handle
  }

  /**
   * Open (creating if needed) a store at `dir`.
   * opts: { blobThreshold?, syncEveryWrite?, hintEveryN?,
   *         indexes?: [{name, kind:'string'|'number', jsonPath?, maxPerValue?}] }
   * ntee-db is a JSON store: value-returning reads return the value parsed (a
   * binary/non-JSON value comes back as a Buffer).
   */
  static open(dir, opts = {}) {
    const handle = readEnvelope(fns.open(dir, JSON.stringify({ ...opts, dir })))
    return new NteeDB(handle)
  }

  /** Delete every file of the store at `dir` (no DB need be open). */
  static destroy(dir) {
    readEnvelope(fns.destroy(dir))
  }

  #assertOpen() {
    if (this.#closed) throw new Error("nteedb: database is closed")
  }

  /**
   * Store a value under key, with optional secondary index values. An object,
   * array, or scalar is JSON-serialized automatically; a string or Buffer is
   * stored as-is (Buffer for raw/binary content).
   *
   * ttlMs (optional, positive integer) gives the key a time-to-live: once it
   * elapses the key reads as missing and is lazily deleted. A put WITHOUT a
   * ttl clears any existing TTL (the write replaces the record wholesale).
   */
  put(key, value, ix, ttlMs) {
    this.#assertOpen()
    const v = toStorable(value)
    const buf = Buffer.isBuffer(v) ? v : Buffer.from(v)
    const ixJSON = ix ? JSON.stringify(ix) : ""
    readEnvelope(fns.put(this.#h, key, buf, buf.length, ixJSON, ttlArg(ttlMs)))
  }

  /**
   * Atomically add `delta` (default 1) to the int64 counter at `key` and
   * resolve to the new value. A missing key initializes to 0 before the delta
   * applies, so `incr(key, 0)` reads a counter (creating it at 0 if absent).
   * Counters are a distinct value type: incr on a key holding any other value
   * rejects ("non-counter value"), a put() on a counter key demotes it to a
   * plain value, and overflowing int64 rejects leaving the value unchanged.
   * Counters never participate in secondary indexes (primary-key-only), and
   * increments update the record in place — a hot counter never grows the log.
   * Deltas must be safe integers (|delta| ≤ 2^53-1); counter values beyond
   * that range lose precision as JS numbers.
   *
   * ttlMs (optional) applies ONLY when this call creates the key — a live
   * counter keeps its original deadline, and an expired one restarts from 0
   * with the new ttl. incr(w, 1, 60000) is a complete fixed-window rate
   * limiter: the first request arms the window, requests count within it,
   * and the window restarts once it lapses.
   */
  incr(key, delta = 1, ttlMs) {
    this.#assertOpen()
    if (!Number.isSafeInteger(delta))
      throw new TypeError("nteedb: delta must be a safe integer")
    return callAsync(fns.incr, this.#h, key, delta, ttlArg(ttlMs))
  }

  /**
   * Atomically subtract `delta` (default 1) from the counter at `key` and
   * resolve to the new value — incr() with a negated delta; see incr() for
   * counter and ttl semantics.
   */
  decr(key, delta = 1, ttlMs) {
    this.#assertOpen()
    if (!Number.isSafeInteger(delta))
      throw new TypeError("nteedb: delta must be a safe integer")
    return callAsync(fns.incr, this.#h, key, -delta, ttlArg(ttlMs))
  }

  /**
   * Atomically add up to `amount` (>= 0) to the counter at `key`, clamped so
   * the value never exceeds `max`; resolve to how much of `amount` did NOT
   * fit — 0 means the full amount applied, a positive overflow means the
   * counter filled to `max` (or was already at/above it, in which case it is
   * left unchanged) with that many units left over. A missing key counts as
   * 0 and is created when anything is added. The clamp and the add are one
   * atomic operation. Rejects on a non-counter value or a negative amount;
   * see incr() for the remaining counter semantics. Arguments must be safe
   * integers.
   */
  topup(key, amount, max, ttlMs) {
    this.#assertOpen()
    if (!Number.isSafeInteger(amount) || !Number.isSafeInteger(max))
      throw new TypeError("nteedb: amount and max must be safe integers")
    return callAsync(fns.topup, this.#h, key, amount, max, ttlArg(ttlMs))
  }

  /**
   * Atomically subtract `amount` (>= 0) from the counter at `key` only if the
   * result stays >= `left`; resolve true iff it applied — topup()'s opposite,
   * for quota/stock draining without a check-then-write race. A missing key
   * counts as 0 (a refused take writes nothing). Rejects on a non-counter
   * value or a negative amount. Arguments must be safe integers.
   */
  take(key, amount, left, ttlMs) {
    this.#assertOpen()
    if (!Number.isSafeInteger(amount) || !Number.isSafeInteger(left))
      throw new TypeError("nteedb: amount and left must be safe integers")
    return callAsync(fns.take, this.#h, key, amount, left, ttlArg(ttlMs)).then(
      isTrue,
    )
  }

  /**
   * Append many records in one batch — the bulk counterpart to put() for
   * imports and other high-volume writes: one FFI crossing, one lock, one
   * fsync in durable mode. Items are applied in array order (a repeated key's
   * later item wins); an invalid item rejects the whole batch with nothing
   * written. Runs off the event loop; the returned promise resolves to the
   * number of records once ALL of them are appended — synchronous durability
   * at the batch boundary, unlike lmdb-style fire-and-forget batching.
   *
   * items: [{ key, value: object|string|Buffer, ix? }] — a value is JSON-
   * serialized unless it is already a string or Buffer (as in put()).
   *
   * Wire format: only keys, value byte-lengths, and index values travel as JSON;
   * the value bytes ride a single concatenated buffer (no per-value escaping or
   * base64). Runs off the event loop.
   */
  putMany(items) {
    this.#assertOpen()
    const count = items.length
    const metas = new Array(count)
    const vals = new Array(count)
    let totalBytes = 0
    for (let i = 0; i < count; i++) {
      const { key, value, ix } = items[i]
      const val = toStorable(value)
      const len = Buffer.isBuffer(val)
        ? val.length
        : Buffer.byteLength(val, "utf8")
      vals[i] = val
      totalBytes += len
      metas[i] = ix ? { k: key, n: len, ix } : { k: key, n: len }
    }
    const blob = Buffer.allocUnsafe(totalBytes)
    let off = 0
    for (let i = 0; i < count; i++) {
      const val = vals[i]
      if (Buffer.isBuffer(val)) {
        val.copy(blob, off)
        off += val.length
      } else {
        off += blob.write(val, off, "utf8")
      }
    }
    return callAsync(
      fns.putBatchBin,
      this.#h,
      JSON.stringify(metas),
      blob,
      blob.length,
    )
  }

  /**
   * Get the value for key, parsed, or null if absent. Values are returned via
   * JSON parse semantics (a stored `"123"` reads back as `123`); a binary or
   * non-JSON value comes back as a Buffer.
   *
   * Async: the native read runs off the event loop (a libuv worker), so the JS
   * thread stays free and concurrent reads run in parallel. Resolves to the value.
   */
  get(key) {
    this.#assertOpen()
    return callAsync(fns.getJson, this.#h, key).then(decodeJson)
  }

  /**
   * Get the values for many keys in one FFI call, aligned to `keys`: each entry
   * is the parsed value (or a Buffer for binary/non-JSON), or null if the key is
   * absent. The batched counterpart to get() — used by the *Records searches so
   * fetching N values is one crossing.
   *
   * Async: the result set is unbounded, so the native read runs off the event
   * loop (a libuv worker) rather than blocking the JS thread. Resolves to the
   * aligned value array. (The envelope JSON.parse still runs on-loop.)
   */
  getMany(keys) {
    this.#assertOpen()
    return callAsync(fns.getManyJson, this.#h, JSON.stringify(keys)).then(
      decodeManyJson,
    )
  }

  /** Whether key exists. Async — runs off the event loop; resolves to a boolean. */
  has(key) {
    this.#assertOpen()
    return callAsync(fns.has, this.#h, key).then(isTrue)
  }

  /**
   * Point-in-time store size: { records, mainBytes, blobBytes }. Cheap — all
   * values are in-memory counters (no I/O). mainBytes/blobBytes include dead
   * records / orphaned blobs until compact(). Async for a uniform read surface;
   * resolves to the stats object.
   */
  stats() {
    this.#assertOpen()
    return callAsync(fns.stats, this.#h)
  }

  /** Delete key (no-op if absent). */
  delete(key) {
    this.#assertOpen()
    readEnvelope(fns.delete(this.#h, key))
  }

  /**
   * Sorted keys with the given primary-key prefix. Async — the traversal runs
   * off the event loop (a libuv worker), so concurrent scans (e.g. via
   * Promise.all) run in parallel. Resolves to the key array.
   */
  prefixScan(prefix) {
    this.#assertOpen()
    return callAsync(fns.prefixScan, this.#h, prefix).then(orEmpty)
  }

  /**
   * Primary keys whose value in the secondary index `name` equals `val`
   * (multi-value).
   * limit: 0 = all (ascending); N>0 = first N ascending; N<0 = last |N| descending.
   * Async — runs off the event loop; resolves to the key array.
   */
  secIndex(name, val, limit = 0) {
    this.#assertOpen()
    return callAsync(
      fns.byIndex,
      this.#h,
      name,
      JSON.stringify(val),
      limit,
    ).then(orEmpty)
  }

  /**
   * Whether any record has `val` in the secondary index `name` — the
   * secondary-index counterpart of has(), without materializing the keys.
   * Async — runs off the event loop; resolves to a boolean.
   */
  secIndexHas(name, val) {
    this.#assertOpen()
    return callAsync(fns.byIndexHas, this.#h, name, JSON.stringify(val)).then(
      isTrue,
    )
  }

  /**
   * Primary keys whose (string) value in the secondary index `name` starts with
   * `prefix`.
   * limit is applied per distinct index value (grouped): 0 = all matches flat;
   * N>0 = first N of each value ascending; N<0 = last |N| of each value descending.
   * Async — runs off the event loop; resolves to the key array.
   */
  secIndexPrefix(name, prefix, limit = 0) {
    this.#assertOpen()
    return callAsync(fns.byIndexPrefix, this.#h, name, prefix, limit).then(
      orEmpty,
    )
  }

  /**
   * Primary keys whose value in the secondary index `name` is within [lo, hi].
   * Async — runs off the event loop; resolves to the key array.
   */
  secIndexRange(name, lo, hi) {
    this.#assertOpen()
    return callAsync(
      fns.byIndexRange,
      this.#h,
      name,
      JSON.stringify(lo),
      JSON.stringify(hi),
    ).then(orEmpty)
  }

  /** Indexes lingering in records after a soft-drop (until Reindex). Async. */
  secIndexDropped() {
    this.#assertOpen()
    return callAsync(fns.droppedIndexes, this.#h).then(orEmpty)
  }

  /** Indexes not yet back-filled over pre-existing records. Async. */
  secIndexProspective() {
    this.#assertOpen()
    return callAsync(fns.prospectiveIndexes, this.#h).then(orEmpty)
  }

  /**
   * Delete every key strictly less than `cutoff` (the cutoff key itself is
   * kept). Keys are compared lexically, so the caller's key design decides what
   * the range means. Async — runs off the event loop; resolves to the number of
   * keys removed. Does not reclaim disk (call compact() for that).
   */
  removeByPkLess(cutoff) {
    this.#assertOpen()
    return callAsync(fns.removeByPkLess, this.#h, cutoff)
  }

  /**
   * Delete every key strictly greater than `cutoff` (the cutoff key itself is
   * kept). Async; resolves to the number of keys removed.
   */
  removeByPkGreater(cutoff) {
    this.#assertOpen()
    return callAsync(fns.removeByPkGreater, this.#h, cutoff)
  }

  /** Reclaim dead records (async — runs off the event loop). */
  compact() {
    this.#assertOpen()
    return callAsync(fns.compact, this.#h)
  }

  /** Back-fill Extract-based indexes over history + purge dropped (async). */
  reindex() {
    this.#assertOpen()
    return callAsync(fns.reindex, this.#h)
  }

  /**
   * Unconditional blob rewrite: every live blob is copied into a fresh
   * generation file, orphaned blobs are dropped, and the main log is compacted
   * in the same pass. Cost is O(live bytes) INCLUDING blob contents — decide
   * when to run it from blobUsage() numbers (e.g. orphanedBytes ratio). Async.
   */
  relieve() {
    this.#assertOpen()
    return callAsync(fns.relieve, this.#h)
  }

  /**
   * Blob-file occupancy: { totalBytes, liveBytes, orphanedBytes, generations }
   * — the input for deciding when to relieve(). O(records) small reads: fine
   * for a periodic policy check, too expensive per request (stats() stays the
   * cheap one). Async.
   */
  blobUsage() {
    this.#assertOpen()
    return callAsync(fns.blobUsage, this.#h)
  }

  /**
   * Full store details — what a server operator sees: { records, mainBytes,
   * liveBytes, blobBytes, blobLiveBytes, blobOrphanedBytes, blobGenerations }.
   * mainBytes - liveBytes is the dead space compact() would reclaim;
   * blobOrphanedBytes is what relieve() would reclaim. Same O(records) cost as
   * blobUsage() — periodic use, not per-request. Async.
   */
  details() {
    this.#assertOpen()
    return callAsync(fns.details, this.#h)
  }

  /** Flush and close. */
  close() {
    if (this.#closed) return
    this.#closed = true
    readEnvelope(fns.close(this.#h))
  }

  /** Close and delete all of the store's files. */
  drop() {
    if (this.#closed) throw new Error("nteedb: database is closed")
    this.#closed = true
    readEnvelope(fns.drop(this.#h))
  }

  /**
   * Search a secondary index and return records {key, value} in one call. value
   * is the parsed JSON (a Buffer for binary/non-JSON), like get().
   * limit: 0 = all; N>0 = first N ascending; N<0 = last |N| descending.
   *
   * Async: the index walk + record fetch happen in a single native call off the
   * event loop (one FFI crossing, not a keys query followed by getMany).
   */
  secIndexRecords(name, val, limit = 0) {
    this.#assertOpen()
    return callAsync(
      fns.byIndexRecordsJson,
      this.#h,
      name,
      JSON.stringify(val),
      limit,
    ).then(toRecords)
  }

  /**
   * Search by secondary-index prefix (string index) and return records
   * {key, value} (value parsed as in get()). limit as secIndexPrefix (grouped
   * per distinct value); records come back ordered by (index value, then
   * selected primary key). One native call, off the event loop.
   */
  secIndexPrefixRecords(name, prefix, limit = 0) {
    this.#assertOpen()
    return callAsync(
      fns.byIndexPrefixRecordsJson,
      this.#h,
      name,
      prefix,
      limit,
    ).then(toRecords)
  }

  /**
   * Search by primary-key prefix, returning records {key, value} (value parsed
   * as in get()). One native call, off the event loop.
   */
  prefixScanRecords(prefix) {
    this.#assertOpen()
    return callAsync(fns.prefixScanRecordsJson, this.#h, prefix).then(toRecords)
  }
}

export default NteeDB
