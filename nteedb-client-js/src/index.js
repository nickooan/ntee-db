// Pure-JavaScript TCP/TLS client for nteedb-server. Zero runtime
// dependencies — node:net / node:tls plus the protocol helpers. One request
// line (or length-prefixed frame) per command, one JSON response line per
// command, in order; the client pipelines freely over a FIFO of pending
// resolvers.
import net from "node:net"
import tls from "node:tls"
import {
  toStorable,
  assertToken,
  decodeValue,
  buildPut,
  buildPutx,
  buildPutex,
  ttlArg,
} from "./protocol.js"

/** A command the server answered with {"ok":false,"err":…}. The connection
 * remains usable (except after protocol-fatal errors, where the server
 * closes the socket right after this rejection). */
export class NteeServerError extends Error {
  /** The command word that failed (e.g. "get", "putx"). */
  command
  constructor(message, command) {
    super(message)
    this.name = "NteeServerError"
    this.command = command
  }
}

/** The connection failed or was closed: socket error, server shutdown,
 * protocol desync, or a method call on a closed client. Every in-flight
 * command rejects with this; the client cannot be reused — create a new one. */
export class NteeConnectionError extends Error {
  constructor(message) {
    super(message)
    this.name = "NteeConnectionError"
  }
}

function assertSafeInt(name, v) {
  if (!Number.isSafeInteger(v)) {
    throw new TypeError(`nteedb: ${name} must be a safe integer`)
  }
}

// An index value may be a string token or a finite number (the server
// coerces the token to the index's declared kind).
function indexValueToken(name, val) {
  if (typeof val === "number") {
    if (!Number.isFinite(val)) {
      throw new TypeError(`nteedb: ${name} must be finite`)
    }
    return String(val)
  }
  assertToken(name, val)
  return val
}

const decodeGet = (env) => (env.found ? decodeValue(env.result) : null)

const decodeGetMany = (env) => {
  const rows = env.result
  const n = rows.length
  const out = new Array(n)
  for (let i = 0; i < n; i++) {
    const row = rows[i]
    out[i] = row.found ? decodeValue(row.value) : null
  }
  return out
}

const decodeIxRec = (env) => {
  const rows = env.result
  const n = rows.length
  const out = new Array(n)
  for (let i = 0; i < n; i++) {
    const row = rows[i]
    out[i] = { key: row.key, value: decodeValue(row.value) }
  }
  return out
}

const identityEnv = (env) => env

export class NteeClient {
  #socket
  #pending = [] // FIFO of {command, resolve, reject, decode}
  #pendingHead = 0 // head pointer for amortized O(1) dequeue under pipelining
  #chunks = [] // buffered incoming chunks awaiting a newline
  #corked = false
  #closed = false
  #closeError = null

  #uncork = () => {
    this.#corked = false
    if (!this.#closed && !this.#socket.destroyed) {
      this.#socket.uncork()
    }
  }

  /** Server info from the hello handshake at connect (or the latest hello()/
   * auth()): {server, version, auth, indexes?}. indexes is present only once
   * the connection is authenticated. */
  info = null

  constructor(socket) {
    this.#socket = socket
    socket.setNoDelay(true)
    socket.on("data", (chunk) => this.#onData(chunk))
    socket.on("error", (err) => {
      this.#closeError ??= new NteeConnectionError(
        `nteedb: connection error: ${err.message}`,
      )
    })
    socket.on("close", () => {
      this.#closed = true
      const err =
        this.#closeError ?? new NteeConnectionError("nteedb: connection closed")
      const pending = this.#pending
      const head = this.#pendingHead
      this.#pending = []
      this.#pendingHead = 0
      this.#chunks = []
      for (let i = head; i < pending.length; i++) {
        pending[i].reject(err)
      }
    })
  }

  /**
   * Connect to a server and perform the handshake. If `auth` is given —
   * a string (shared-password mode) or {user, password} (auth-file mode) —
   * it is sent first; a final hello populates client.info (the server only
   * reveals its index schema to authenticated connections). With no `auth`
   * against an auth-requiring server, connect still succeeds (hello is
   * pre-auth); data commands fail with "auth required" until auth() is
   * called.
   *
   * TLS: pass `tls: true` (system CAs) or a node:tls options object
   * ({ca, rejectUnauthorized, servername, ...}) to connect to the server's
   * TLS listener. The port defaults to 6667 with TLS, 6666 without —
   * matching the server's default -tls-addr / -addr.
   */
  static async connect({
    host = "127.0.0.1",
    tls: tlsOpts = undefined,
    port = tlsOpts ? 6667 : 6666,
    auth = undefined,
    connectTimeout = 5000,
  } = {}) {
    const socket = await new Promise((resolve, reject) => {
      const s = tlsOpts
        ? tls.connect({
            host,
            port,
            ...(tlsOpts === true ? {} : tlsOpts),
          })
        : net.createConnection({ host, port })
      const timer = setTimeout(() => {
        s.destroy()
        reject(
          new NteeConnectionError(
            `nteedb: connect timeout after ${connectTimeout}ms (${host}:${port})`,
          ),
        )
      }, connectTimeout)
      // A TLS socket is ready only after the handshake completes.
      s.once(tlsOpts ? "secureConnect" : "connect", () => {
        clearTimeout(timer)
        resolve(s)
      })
      s.once("error", (err) => {
        clearTimeout(timer)
        reject(
          new NteeConnectionError(`nteedb: connect failed: ${err.message}`),
        )
      })
    })
    const client = new NteeClient(socket)
    try {
      if (auth !== undefined) {
        await client.auth(auth) // also refreshes info via hello
      } else {
        await client.hello()
      }
    } catch (err) {
      socket.destroy()
      throw err
    }
    return client
  }

  /** Whether the connection is closed (no further commands possible). */
  get closed() {
    return this.#closed
  }

  #dequeuePending() {
    if (this.#pendingHead >= this.#pending.length) return undefined
    const p = this.#pending[this.#pendingHead]
    this.#pending[this.#pendingHead++] = undefined
    if (this.#pendingHead === this.#pending.length) {
      this.#pending.length = 0
      this.#pendingHead = 0
    } else if (
      this.#pendingHead >= 1024 &&
      this.#pendingHead * 2 >= this.#pending.length
    ) {
      this.#pending.copyWithin(0, this.#pendingHead)
      this.#pending.length -= this.#pendingHead
      this.#pendingHead = 0
    }
    return p
  }

  #onData(chunk) {
    let buf
    if (this.#chunks.length === 0) {
      buf = chunk
    } else if (chunk.indexOf(10) < 0) {
      // Multi-chunk response without a newline yet: O(1) append instead of
      // O(size²) Buffer.concat on every incoming TCP segment.
      this.#chunks.push(chunk)
      return
    } else {
      this.#chunks.push(chunk)
      buf = Buffer.concat(this.#chunks)
      this.#chunks.length = 0
    }

    let off = 0
    let nl
    while ((nl = buf.indexOf(10, off)) >= 0) {
      const line = buf.toString("utf8", off, nl)
      off = nl + 1
      let env
      try {
        env = JSON.parse(line)
      } catch {
        this.#fatal(`nteedb: malformed response line: ${line.slice(0, 120)}`)
        return
      }
      const p = this.#dequeuePending()
      if (!p) {
        this.#fatal("nteedb: response with no command in flight (desync)")
        return
      }
      if (env.ok === false) {
        p.reject(new NteeServerError(env.err ?? "unknown error", p.command))
      } else {
        try {
          p.resolve(p.decode ? p.decode(env) : env.result)
        } catch (err) {
          p.reject(err)
        }
      }
    }
    if (off < buf.length) {
      // Copy trailing partial line out when small relative to buf so a large
      // completed chunk is not retained in memory.
      const rem = buf.length - off
      const tail =
        off > 0 && rem * 2 < buf.length
          ? Buffer.from(buf.subarray(off))
          : buf.subarray(off)
      this.#chunks.push(tail)
    }
  }

  #fatal(message) {
    this.#closeError ??= new NteeConnectionError(message)
    this.#socket.destroy() // 'close' rejects all pending
  }

  /** Write one contiguous frame (Buffer or string) and register its response
   * slot. Coalesces commands queued in the same synchronous tick via cork() +
   * nextTick(uncork) so pipelined bursts flush in a single writev/TCP write
   * with zero added latency for unpipelined calls. */
  #send(command, frame, decode) {
    if (this.#closed) {
      return Promise.reject(new NteeConnectionError("nteedb: client is closed"))
    }
    return new Promise((resolve, reject) => {
      this.#pending.push({ command, resolve, reject, decode })
      if (!this.#corked) {
        this.#corked = true
        this.#socket.cork()
        process.nextTick(this.#uncork)
      }
      this.#socket.write(frame)
    })
  }

  #cmd(command, args = [], decode) {
    const line =
      args.length === 0 ? `${command}\r\n` : `${command} ${args.join(" ")}\r\n`
    return this.#send(command, line, decode)
  }

  // ---- session ----

  /** Re-run the hello handshake: {server, version, auth, indexes?}.
   * indexes appears only once authenticated. Updates client.info. */
  async hello() {
    const info = await this.#cmd("hello")
    this.info = info
    return info
  }

  /**
   * Authenticate: auth("password") for shared-password mode, or
   * auth({user, password}) for auth-file mode. Resolves true and refreshes
   * client.info (hello now includes the index schema). In auth mode "none"
   * this is a harmless no-op.
   */
  async auth(credentials) {
    let args
    if (typeof credentials === "string") {
      assertToken("password", credentials)
      args = [credentials]
    } else if (credentials !== null && typeof credentials === "object") {
      assertToken("user", credentials.user)
      assertToken("password", credentials.password)
      args = [credentials.user, credentials.password]
    } else {
      throw new TypeError(
        "nteedb: auth expects a password string or {user, password}",
      )
    }
    const res = await this.#cmd("auth", args)
    await this.hello()
    return res
  }

  /** Liveness check; resolves "pong". Requires auth (like every data
   * command) — also useful to keep an idle connection inside the server's
   * idle timeout (5 minutes by default). */
  ping() {
    return this.#send("ping", "ping\r\n")
  }

  /** Graceful disconnect: sends quit, awaits the acknowledgment and the
   * server-side close. Idempotent. */
  async quit() {
    if (this.#closed) return
    const closed = new Promise((resolve) => {
      this.#socket.once("close", resolve)
      setTimeout(() => {
        this.#socket.destroy()
        resolve()
      }, 1000).unref()
    })
    try {
      await this.#send("quit", "quit\r\n")
    } catch {
      // The server may close before the response is read; that's still a
      // successful quit.
    }
    await closed
  }

  /** Alias for quit(). */
  close() {
    return this.quit()
  }

  // ---- reads ----

  /** Get the stored value for key, or null when absent. Valid-JSON values
   * arrive parsed; any other bytes (plain text, binary — and counters,
   * whose fixed-width form is not JSON) arrive as a Buffer. Read counters
   * with incr(key, 0) instead. */
  get(key) {
    assertToken("key", key)
    return this.#send("get", `get ${key}\r\n`, decodeGet)
  }

  /** Get many values in one round trip, aligned to keys: each entry is the
   * decoded value or null when that key is absent. */
  getMany(keys) {
    if (!Array.isArray(keys) || keys.length === 0) {
      throw new TypeError("nteedb: getMany expects a non-empty array of keys")
    }
    for (let i = 0; i < keys.length; i++) assertToken("key", keys[i])
    return this.#cmd("getm", keys, decodeGetMany)
  }

  /** Whether key exists. */
  has(key) {
    assertToken("key", key)
    return this.#send("has", `has ${key}\r\n`)
  }

  /** Sorted primary keys with the given prefix ("" or omitted = all keys). */
  prefixScan(prefix = "") {
    if (prefix === "") return this.#send("scan", "scan\r\n")
    assertToken("prefix", prefix)
    return this.#send("scan", `scan ${prefix}\r\n`)
  }

  /** Primary keys whose index value equals val. limit: 0 = all ascending,
   * N>0 = first N ascending, N<0 = last |N| descending. */
  secIndex(name, val, limit = 0) {
    assertToken("index", name)
    assertSafeInt("limit", limit)
    const tok = indexValueToken("value", val)
    const line =
      limit !== 0 ? `ix ${name} ${tok} ${limit}\r\n` : `ix ${name} ${tok}\r\n`
    return this.#send("ix", line)
  }

  /** Whether any record carries val in the index. */
  secIndexHas(name, val) {
    assertToken("index", name)
    return this.#send("ixh", `ixh ${name} ${indexValueToken("value", val)}\r\n`)
  }

  /** Keys whose string index value starts with prefix. The limit applies
   * per distinct index value: N>0 = first N of each value, N<0 = last |N|
   * of each value (descending). */
  secIndexPrefix(name, prefix, limit = 0) {
    assertToken("index", name)
    assertToken("prefix", prefix)
    assertSafeInt("limit", limit)
    const line =
      limit !== 0
        ? `ixp ${name} ${prefix} ${limit}\r\n`
        : `ixp ${name} ${prefix}\r\n`
    return this.#send("ixp", line)
  }

  /** Keys whose index value is in [lo, hi], inclusive on both ends. */
  secIndexRange(name, lo, hi) {
    assertToken("index", name)
    return this.#send(
      "ixr",
      `ixr ${name} ${indexValueToken("lo", lo)} ${indexValueToken("hi", hi)}\r\n`,
    )
  }

  /** Like secIndex but returns [{key, value}] rows with decoded values.
   * Keys deleted between the index read and the value fetch are dropped by
   * the server, so rows may be fewer than secIndex would return. */
  secIndexRecords(name, val, limit = 0) {
    assertToken("index", name)
    assertSafeInt("limit", limit)
    const tok = indexValueToken("value", val)
    const line =
      limit !== 0
        ? `ixrec ${name} ${tok} ${limit}\r\n`
        : `ixrec ${name} ${tok}\r\n`
    return this.#send("ixrec", line, decodeIxRec)
  }

  // ---- writes ----

  /**
   * Store value under key. value: string | Buffer | any JSON-serializable
   * (objects are stringified; undefined throws). With ix — a plain object of
   * {indexName: string|number} — the write is indexed (server-side putx);
   * indexed values must be JSON objects. Always uses the length-prefixed
   * wire form, so values may be empty, binary, or contain newlines.
   *
   * ttlMs (optional, positive integer) gives the key a time-to-live: once
   * it elapses the key reads as missing and is lazily deleted server-side.
   * A put WITHOUT a ttl clears any existing TTL. Secondary indexes are
   * TTL-unaware — an expired key may appear in secIndex* key results until
   * cleanup (record fetches already drop it).
   */
  put(key, value, ix = undefined, ttlMs = undefined) {
    assertToken("key", key)
    const ttl = ttlArg(ttlMs)
    const v = toStorable(value)
    if (ix === undefined) {
      return ttl > 0
        ? this.#send("putex", buildPutex(key, ttl, v))
        : this.#send("put", buildPut(key, v))
    }
    if (ix === null || typeof ix !== "object" || Array.isArray(ix)) {
      throw new TypeError(
        "nteedb: ix must be a plain object of {indexName: value}",
      )
    }
    return this.#send("putx", buildPutx(key, JSON.stringify(ix), v, ttl))
  }

  /** Delete key. Resolves true whether or not the key existed. */
  delete(key) {
    assertToken("key", key)
    return this.#send("del", `del ${key}\r\n`)
  }

  /** Atomically add delta (default 1) to the int64 counter at key; resolves
   * to the new value. A missing key initializes to 0 first — incr(key, 0)
   * reads a counter. Rejects on non-counter values and int64 overflow.
   * Values beyond ±2^53 lose precision as JS numbers.
   *
   * ttlMs (optional) applies ONLY when this call creates the key — a live
   * counter keeps its deadline, an expired one restarts from 0 with the new
   * ttl. incr(w, 1, 60000) is a complete fixed-window rate limiter. */
  incr(key, delta = 1, ttlMs = undefined) {
    assertToken("key", key)
    assertSafeInt("delta", delta)
    const ttl = ttlArg(ttlMs)
    const line =
      ttl > 0 ? `incr ${key} ${delta} ${ttl}\r\n` : `incr ${key} ${delta}\r\n`
    return this.#send("incr", line)
  }

  /** Atomically subtract delta (default 1); incr with a negated delta. */
  decr(key, delta = 1, ttlMs = undefined) {
    assertToken("key", key)
    assertSafeInt("delta", delta)
    const ttl = ttlArg(ttlMs)
    const line =
      ttl > 0 ? `decr ${key} ${delta} ${ttl}\r\n` : `decr ${key} ${delta}\r\n`
    return this.#send("decr", line)
  }

  /** Atomically add up to amount (>= 0) to the counter, clamped at max;
   * resolves to the overflow that did NOT fit (0 = fully applied; a counter
   * already at/above max is left unchanged). Missing key counts as 0 and is
   * created when anything is added. ttlMs applies on create only. */
  topup(key, amount, max, ttlMs = undefined) {
    assertToken("key", key)
    assertSafeInt("amount", amount)
    assertSafeInt("max", max)
    const ttl = ttlArg(ttlMs)
    const line =
      ttl > 0
        ? `topup ${key} ${amount} ${max} ${ttl}\r\n`
        : `topup ${key} ${amount} ${max}\r\n`
    return this.#send("topup", line)
  }

  /** Atomically subtract amount (>= 0) only if the result stays >= left;
   * resolves true iff applied (false leaves the value untouched). ttlMs
   * applies on create only. */
  take(key, amount, left, ttlMs = undefined) {
    assertToken("key", key)
    assertSafeInt("amount", amount)
    assertSafeInt("left", left)
    const ttl = ttlArg(ttlMs)
    const line =
      ttl > 0
        ? `take ${key} ${amount} ${left} ${ttl}\r\n`
        : `take ${key} ${amount} ${left}\r\n`
    return this.#send("take", line)
  }

  /** Delete every key strictly below cutoff; resolves to the count. */
  removeByPkLess(cutoff) {
    assertToken("cutoff", cutoff)
    return this.#send("rml", `rml ${cutoff}\r\n`)
  }

  /** Delete every key strictly above cutoff; resolves to the count. */
  removeByPkGreater(cutoff) {
    assertToken("cutoff", cutoff)
    return this.#send("rmg", `rmg ${cutoff}\r\n`)
  }

  // ---- introspection ----

  /** Server/store statistics: {records, mainBytes, liveBytes, blobBytes,
   * connections, totalConns, commands, autoCompacts, blobCompacts}. */
  stats() {
    return this.#send("stats", "stats\r\n")
  }

  /** Index names dropped from the schema whose values still linger. */
  secIndexDropped() {
    return this.#send("dropped", "dropped\r\n")
  }

  /** Declared index names not yet back-filled over existing records. */
  secIndexProspective() {
    return this.#send("prospective", "prospective\r\n")
  }

  // ---- admin (requires the admin role; may take seconds — no timeout) ----

  /** Rewrite the main log dropping dead records. Admin only. */
  compact() {
    return this.#send("compact", "compact\r\n")
  }

  /** Back-fill derived indexes over history, purge dropped ones. Admin only. */
  reindex() {
    return this.#send("reindex", "reindex\r\n")
  }

  /** Unconditional blob rewrite + compaction. Admin only. */
  relieve() {
    return this.#send("relieve", "relieve\r\n")
  }

  // ---- escape hatch ----

  /**
   * Send a raw command line verbatim and resolve with the parsed envelope
   * {ok, found?, result?, err?} — no throw on ok:false, no value decoding.
   * The line must not contain newlines and must not be blank (the server
   * sends no response for blank lines). Data-block commands (put/putx) are
   * not expressible here — use put().
   */
  command(line) {
    if (typeof line !== "string" || line.trim().length === 0) {
      throw new TypeError("nteedb: command line must be a non-empty string")
    }
    if (/[\r\n]/.test(line)) {
      throw new TypeError("nteedb: command line must not contain newlines")
    }
    const word = line.trim().split(/\s+/)[0].toLowerCase()
    return this.#send(word, line + "\r\n", identityEnv).catch((err) => {
      if (err instanceof NteeServerError) {
        return { ok: false, err: err.message }
      }
      throw err
    })
  }
}

export default NteeClient
