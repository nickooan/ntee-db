package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"time"

	nteedb "github.com/nickooan/ntee-db/nteedb-core"
)

var jsonNull = json.RawMessage("null")

type getmRow struct {
	Key   string `json:"key"`
	Found bool   `json:"found"`
	Value any    `json:"value"`
}

type ixrecRow struct {
	Key   string `json:"key"`
	Value any    `json:"value"`
}

// parseTTLMillis parses an optional trailing ttlms token: a positive integer
// number of milliseconds.
func parseTTLMillis(cmd, tok string) (time.Duration, error) {
	ms, err := strconv.ParseInt(tok, 10, 64)
	if err != nil || ms <= 0 {
		return 0, fmt.Errorf("%s: ttlms must be a positive integer, got %q", cmd, tok)
	}
	return time.Duration(ms) * time.Millisecond, nil
}

// dispatch runs one command. A returned error is fatal for the connection
// (stream desync / oversized frame); ordinary command failures are written to
// rw and return nil.
func (s *Server) dispatch(rw respWriter, r *bufio.Reader, line []byte, st *connState) (quit bool, fatal error) {
	cmd, args := splitCommand(line)

	switch cmd {
	// ---- session (no auth needed; same pre-auth allowlist as redis: AUTH,
	// HELLO, QUIT — notably ping is NOT on it) ----
	case "quit":
		return true, rw.okTrue()

	case "hello":
		// The handshake works pre-auth so a client can discover how to log
		// in, but the store's schema is only revealed once authenticated.
		result := map[string]any{
			"server":  "nteedb",
			"version": serverVersion,
			"auth":    s.auth.mode,
		}
		if st.authed {
			ixs := make([]map[string]string, 0, len(s.schema.Indexes))
			for _, ix := range s.schema.Indexes {
				ixs = append(ixs, map[string]string{"name": ix.Name, "kind": ix.Kind})
			}
			result["indexes"] = ixs
		}
		return false, rw.ok(result)

	case "auth":
		role, err := s.auth.check(args)
		if err != nil {
			return false, rw.fail("%v", err)
		}
		st.authed, st.role = true, role
		return false, rw.okTrue()
	}

	if err := st.requireAuth(); err != nil {
		return false, rw.fail("%v", err)
	}

	switch cmd {
	case "ping":
		return false, rw.okPong()

	// ---- reads (parallel under the core's RLock) ----
	case "get":
		if len(args) != 1 {
			return false, rw.fail("usage: get <pk>")
		}
		value, ok, err := s.db.Get(args[0])
		if err != nil {
			return false, rw.fail("%v", err)
		}
		if !ok {
			return false, rw.foundMiss()
		}
		return false, rw.foundValue(value)

	case "getm":
		if len(args) == 0 {
			return false, rw.fail("usage: getm <pk> [<pk> ...]")
		}
		values, found, err := s.db.GetMany(args)
		if err != nil {
			return false, rw.fail("%v", err)
		}
		out := make([]getmRow, len(args))
		for i, key := range args {
			row := getmRow{Key: key, Found: found[i], Value: jsonNull}
			if found[i] {
				row.Value = jsonValue(values[i])
			}
			out[i] = row
		}
		return false, rw.ok(out)

	case "has":
		if len(args) != 1 {
			return false, rw.fail("usage: has <pk>")
		}
		return false, rw.okBool(s.db.Has(args[0]))

	case "scan":
		prefix := ""
		if len(args) > 1 {
			return false, rw.fail("usage: scan [<prefix>]")
		}
		if len(args) == 1 {
			prefix = args[0]
		}
		keys, err := s.db.PrefixScan(prefix)
		if err != nil {
			return false, rw.fail("%v", err)
		}
		return false, rw.ok(nonNil(keys))

	case "ix":
		name, val, limit, err := s.indexArgs(cmd, args, true)
		if err != nil {
			return false, rw.fail("%v", err)
		}
		keys, err := s.db.ByIndex(name, val, limit...)
		if err != nil {
			return false, rw.fail("%v", err)
		}
		return false, rw.ok(nonNil(keys))

	case "ixh":
		name, val, _, err := s.indexArgs(cmd, args, false)
		if err != nil {
			return false, rw.fail("%v", err)
		}
		ok, err := s.db.ByIndexHas(name, val)
		if err != nil {
			return false, rw.fail("%v", err)
		}
		return false, rw.okBool(ok)

	case "ixp":
		if len(args) < 2 || len(args) > 3 {
			return false, rw.fail("usage: ixp <index> <prefix> [±N]")
		}
		limit, err := parseLimit(args[2:])
		if err != nil {
			return false, rw.fail("%v", err)
		}
		keys, err := s.db.ByIndexPrefix(args[0], args[1], limit...)
		if err != nil {
			return false, rw.fail("%v", err)
		}
		return false, rw.ok(nonNil(keys))

	case "ixr":
		if len(args) != 3 {
			return false, rw.fail("usage: ixr <index> <lo> <hi>")
		}
		lo, err := s.indexValue(args[0], args[1])
		if err != nil {
			return false, rw.fail("%v", err)
		}
		hi, err := s.indexValue(args[0], args[2])
		if err != nil {
			return false, rw.fail("%v", err)
		}
		keys, err := s.db.ByIndexRange(args[0], lo, hi)
		if err != nil {
			return false, rw.fail("%v", err)
		}
		return false, rw.ok(nonNil(keys))

	case "ixrec":
		name, val, limit, err := s.indexArgs(cmd, args, true)
		if err != nil {
			return false, rw.fail("%v", err)
		}
		keys, err := s.db.ByIndex(name, val, limit...)
		if err != nil {
			return false, rw.fail("%v", err)
		}
		values, found, err := s.db.GetMany(keys)
		if err != nil {
			return false, rw.fail("%v", err)
		}
		out := make([]ixrecRow, 0, len(keys))
		for i, key := range keys {
			if !found[i] {
				continue // deleted between the index read and the value read
			}
			out = append(out, ixrecRow{Key: key, Value: jsonValue(values[i])})
		}
		return false, rw.ok(out)

	// ---- writes (serialized by the core's write lock) ----
	case "put":
		if len(args) < 2 {
			return false, rw.fail("usage: put <pk> <nbytes> | put <pk> <inline json>")
		}
		var value []byte
		if n, err := strconv.Atoi(args[1]); err == nil && len(args) == 2 {
			// length-prefixed form: the data block follows
			value, err = readData(r, n, s.cfg.MaxValue)
			if err != nil {
				return false, err // stream position unknown → fatal
			}
		} else {
			value = bytes.Clone(restAfterTokens(line, 2))
		}
		if err := s.db.Put(args[0], value); err != nil {
			return false, rw.fail("%v", err)
		}
		return false, rw.okTrue()

	case "putex":
		// The framed put with a time-to-live. A trailing TTL on plain `put`
		// would be ambiguous with its inline form (`put k 5 1000` stores the
		// string "5 1000" today), so the TTL variant is its own framed-only
		// command; clients hide it behind put(key, value, ttl).
		if len(args) != 3 {
			return false, rw.fail("usage: putex <pk> <ttlms> <nbytes>")
		}
		ttl, terr := parseTTLMillis("putex", args[1])
		n, err := strconv.Atoi(args[2])
		if err != nil {
			return false, rw.fail("usage: putex <pk> <ttlms> <nbytes>")
		}
		value, err := readData(r, n, s.cfg.MaxValue)
		if err != nil {
			return false, err // stream position unknown → fatal
		}
		if terr != nil {
			return false, rw.fail("%v", terr) // after the block: stream stays in sync
		}
		if err := s.db.Put(args[0], value, ttl); err != nil {
			return false, rw.fail("%v", err)
		}
		return false, rw.okTrue()

	case "putx":
		if len(args) < 3 || len(args) > 4 {
			return false, rw.fail("usage: putx <pk> <ixbytes> <nbytes> [ttlms]")
		}
		ixLen, err1 := strconv.Atoi(args[1])
		valLen, err2 := strconv.Atoi(args[2])
		if err1 != nil || err2 != nil {
			return false, rw.fail("usage: putx <pk> <ixbytes> <nbytes> [ttlms]")
		}
		var ttl []time.Duration
		var terr error
		if len(args) == 4 {
			var d time.Duration
			if d, terr = parseTTLMillis("putx", args[3]); terr == nil {
				ttl = append(ttl, d)
			}
		}
		ixRaw, err := readData(r, ixLen, s.cfg.MaxValue)
		if err != nil {
			return false, err
		}
		value, err := readData(r, valLen, s.cfg.MaxValue)
		if err != nil {
			return false, err
		}
		if terr != nil {
			return false, rw.fail("%v", terr) // after the blocks: stream stays in sync
		}
		var ix nteedb.IndexValues
		if err := json.Unmarshal(ixRaw, &ix); err != nil {
			return false, rw.fail("putx: index values are not a JSON object: %v", err)
		}
		if err := s.db.PutIndexed(args[0], value, ix, ttl...); err != nil {
			return false, rw.fail("%v", err)
		}
		return false, rw.okTrue()

	case "incr", "decr":
		if len(args) < 1 || len(args) > 3 {
			return false, rw.fail("usage: %s <pk> [delta] [ttlms]", cmd)
		}
		delta := int64(1)
		if len(args) >= 2 {
			var err error
			delta, err = strconv.ParseInt(args[1], 10, 64)
			if err != nil {
				return false, rw.fail("%s: delta must be an integer, got %q", cmd, args[1])
			}
		}
		var ttl []time.Duration
		if len(args) == 3 {
			d, err := parseTTLMillis(cmd, args[2])
			if err != nil {
				return false, rw.fail("%v", err)
			}
			ttl = append(ttl, d)
		}
		if cmd == "decr" {
			if delta == math.MinInt64 {
				return false, rw.fail("decr: delta out of range")
			}
			delta = -delta
		}
		v, err := s.db.Incr(args[0], delta, ttl...)
		if err != nil {
			return false, rw.fail("%v", err)
		}
		return false, rw.okInt64(v)

	case "topup", "take":
		bound := "max"
		if cmd == "take" {
			bound = "left"
		}
		if len(args) < 3 || len(args) > 4 {
			return false, rw.fail("usage: %s <pk> <amount> <%s> [ttlms]", cmd, bound)
		}
		amount, err := strconv.ParseInt(args[1], 10, 64)
		if err != nil {
			return false, rw.fail("%s: amount must be an integer, got %q", cmd, args[1])
		}
		limit, err := strconv.ParseInt(args[2], 10, 64)
		if err != nil {
			return false, rw.fail("%s: %s must be an integer, got %q", cmd, bound, args[2])
		}
		var ttl []time.Duration
		if len(args) == 4 {
			d, err := parseTTLMillis(cmd, args[3])
			if err != nil {
				return false, rw.fail("%v", err)
			}
			ttl = append(ttl, d)
		}
		if cmd == "topup" {
			over, err := s.db.Topup(args[0], amount, limit, ttl...)
			if err != nil {
				return false, rw.fail("%v", err)
			}
			return false, rw.okInt64(over)
		}
		applied, err := s.db.Take(args[0], amount, limit, ttl...)
		if err != nil {
			return false, rw.fail("%v", err)
		}
		return false, rw.okBool(applied)

	case "del":
		if len(args) != 1 {
			return false, rw.fail("usage: del <pk>")
		}
		if err := s.db.Delete(args[0]); err != nil {
			return false, rw.fail("%v", err)
		}
		return false, rw.okTrue()

	case "rml", "rmg":
		if len(args) != 1 {
			return false, rw.fail("usage: %s <cutoff-pk>", cmd)
		}
		var n int
		var err error
		if cmd == "rml" {
			n, err = s.db.RemoveByPkLess(args[0])
		} else {
			n, err = s.db.RemoveByPkGreater(args[0])
		}
		if err != nil {
			return false, rw.fail("%v", err)
		}
		return false, rw.okInt64(int64(n))

	// ---- introspection ----
	case "stats":
		st := s.db.Stats()
		// BlobUsage costs O(records) small preads — cheap enough for a
		// monitoring command, same budget as the LiveBytes walk below.
		u, err := s.db.BlobUsage()
		if err != nil {
			return false, rw.fail("%v", err)
		}
		s.mu.Lock()
		open := len(s.conns)
		s.mu.Unlock()
		return false, rw.ok(map[string]any{
			"records":           st.Records,
			"mainBytes":         st.MainBytes,
			"liveBytes":         s.db.LiveBytes(),
			"blobBytes":         st.BlobBytes,
			"blobLiveBytes":     u.LiveBytes,
			"blobOrphanedBytes": u.OrphanedBytes,
			"blobGenerations":   u.Generations,
			"connections":       open,
			"totalConns":        s.totalConns.Load(),
			"commands":          s.commands.Load(),
			"autoCompacts":      s.autoCompacts.Load(),
			"blobCompacts":      s.blobCompacts.Load(),
		})

	case "dropped":
		return false, rw.ok(nonNil(s.db.DroppedIndexes()))

	case "prospective":
		return false, rw.ok(nonNil(s.db.ProspectiveIndexes()))

	// ---- admin (write lock held for a long time) ----
	case "compact":
		if err := st.requireAdmin(cmd); err != nil {
			return false, rw.fail("%v", err)
		}
		if err := s.db.Compact(); err != nil {
			return false, rw.fail("%v", err)
		}
		return false, rw.ok(true)

	case "reindex":
		if err := st.requireAdmin(cmd); err != nil {
			return false, rw.fail("%v", err)
		}
		if err := s.db.Reindex(); err != nil {
			return false, rw.fail("%v", err)
		}
		return false, rw.ok(true)

	case "relieve":
		// Explicit operator action: unconditional blob rewrite (the policy
		// thresholds only govern the automatic path).
		if err := st.requireAdmin(cmd); err != nil {
			return false, rw.fail("%v", err)
		}
		if err := s.db.BlobsRelieve(); err != nil {
			return false, rw.fail("%v", err)
		}
		s.blobCompacts.Add(1)
		return false, rw.ok(true)
	}

	return false, rw.fail("unknown command %q", cmd)
}

// indexArgs parses `<index> <value> [±N]` (limit only when allowed).
func (s *Server) indexArgs(cmd string, args []string, withLimit bool) (string, any, []int, error) {
	max := 2
	usage := "usage: " + cmd + " <index> <value>"
	if withLimit {
		max = 3
		usage += " [±N]"
	}
	if len(args) < 2 || len(args) > max {
		return "", nil, nil, errUsage(usage)
	}
	val, err := s.indexValue(args[0], args[1])
	if err != nil {
		return "", nil, nil, err
	}
	limit, err := parseLimit(args[2:])
	if err != nil {
		return "", nil, nil, err
	}
	return args[0], val, limit, nil
}

// indexValue converts a protocol token to the type the named index expects
// (float64 for number indexes). Unknown index names pass through as strings —
// the core reports them with its own error.
func (s *Server) indexValue(name, token string) (any, error) {
	if s.kinds[name] == nteedb.KindNumber {
		f, err := strconv.ParseFloat(token, 64)
		if err != nil {
			return nil, errUsage("index " + name + " holds numbers; " + strconv.Quote(token) + " is not a number")
		}
		return f, nil
	}
	return token, nil
}

func parseLimit(rest []string) ([]int, error) {
	if len(rest) == 0 {
		return nil, nil
	}
	n, err := strconv.Atoi(rest[0])
	if err != nil {
		return nil, errUsage("limit must be an integer (±N), got " + strconv.Quote(rest[0]))
	}
	return []int{n}, nil
}

type errUsage string

func (e errUsage) Error() string { return string(e) }

// nonNil keeps empty lists rendering as [] rather than null.
func nonNil[T any](s []T) []T {
	if s == nil {
		return []T{}
	}
	return s
}
