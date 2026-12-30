package nteedb

import (
	"bufio"
	"encoding/json"
	"os"
	"strconv"
)

// indexHintFormatVersion is checked with strict equality on load. v2 added
// the per-key "e" expiry field; the bump makes an old binary reject a new
// hint (falling back to a full log scan, which recovers expiries from the
// records) instead of silently loading entries without their TTLs.
const indexHintFormatVersion = 2

// indexHintMeta is the first line of an index-hint file — the boot-time
// snapshot of the in-memory indexes (main.jsonl.hint), a pure fast-boot
// optimization and never the source of truth.
type indexHintMeta struct {
	Version     int   `json:"v"`
	Covers      int64 `json:"covers"`       // main.jsonl is indexed up to this byte offset
	HasBlobSize bool  `json:"bs,omitempty"` // true when per-entry blob sizes were recorded
}

// indexHintLine is one index entry in the index-hint file (sorted by key). IX
// carries the key's secondary index values so both the primary and secondary
// indexes can be rebuilt from the hint alone, without scanning the main log.
type indexHintLine struct {
	Key      string         `json:"k"`
	Off      int64          `json:"o"`
	N        int32          `json:"n"`
	BlobSize int32          `json:"bs,omitempty"` // blob byte size; 0 = inline
	IX       map[string]any `json:"ix,omitempty"`
	Exp      int64          `json:"e,omitempty"` // unix-ms expiry; 0 = no TTL
}

// writeIndexHint atomically writes the index entries (in sorted order) plus
// the covers watermark to path, via a temp file + rename so a crash never
// leaves a half-written hint. The pk index passed in is either the live tree
// (sync checkpoints, under db.mu) or the background writer's COW clone; each
// entry carries its own ix values.
func writeIndexHint(path string, pk *pkIndex, covers int64) (err error) {
	return writeIndexHintWithBlobs(path, pk, covers, true)
}

func writeIndexHintWithBlobs(path string, pk *pkIndex, covers int64, hasBlobSize bool) (err error) {
	tmp := path + ".tmp"
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			_ = f.Close()
			_ = os.Remove(tmp)
		}
	}()

	w := bufio.NewWriterSize(f, 64<<10)
	buf := make([]byte, 0, 256)
	buf = append(buf, `{"v":`...)
	buf = strconv.AppendInt(buf, indexHintFormatVersion, 10)
	buf = append(buf, `,"covers":`...)
	buf = strconv.AppendInt(buf, covers, 10)
	if hasBlobSize {
		buf = append(buf, `,"bs":true`...)
	}
	buf = append(buf, "}\n"...)
	if _, err = w.Write(buf); err != nil {
		return err
	}

	pk.scan(func(e pkEntry) bool { // ascending key order
		buf = buf[:0]
		buf, err = appendHintLineJSON(buf, e)
		if err != nil {
			return false
		}
		buf = append(buf, '\n')
		if _, err = w.Write(buf); err != nil {
			return false
		}
		return true
	})
	if err != nil {
		return err
	}
	if err = w.Flush(); err != nil {
		return err
	}
	if err = f.Sync(); err != nil {
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func appendHintLineJSON(dst []byte, e pkEntry) ([]byte, error) {
	dst = append(dst, `{"k":`...)
	dst = appendJSONString(dst, e.key)
	dst = append(dst, `,"o":`...)
	dst = strconv.AppendInt(dst, e.off, 10)
	dst = append(dst, `,"n":`...)
	dst = strconv.AppendInt(dst, int64(e.n), 10)
	if e.blobSize != 0 {
		dst = append(dst, `,"bs":`...)
		dst = strconv.AppendInt(dst, int64(e.blobSize), 10)
	}
	if len(e.ix) > 0 {
		var err error
		dst = append(dst, `,"ix":`...)
		dst, err = appendIXJSON(dst, e.ix)
		if err != nil {
			return nil, err
		}
	}
	if e.exp != 0 {
		dst = append(dst, `,"e":`...)
		dst = strconv.AppendInt(dst, e.exp, 10)
	}
	dst = append(dst, '}')
	return dst, nil
}

// scanIndexHint streams an index-hint file to fn without materializing all
// entries in a slice. If maxCovers >= 0 and the hint claims to cover more than
// maxCovers bytes, scanIndexHint stops immediately after the header line.
func scanIndexHint(path string, maxCovers int64, fn func(indexHintLine) bool) (covers int64, hasBlobSize bool, ok bool) {
	f, err := os.Open(path)
	if err != nil {
		return 0, false, false
	}
	defer f.Close()

	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64<<10), 16<<20) // allow long lines

	if !sc.Scan() {
		return 0, false, false // no meta line
	}
	var meta indexHintMeta
	if json.Unmarshal(sc.Bytes(), &meta) != nil || meta.Version != indexHintFormatVersion {
		return 0, false, false
	}
	if maxCovers >= 0 && meta.Covers > maxCovers {
		return 0, false, false
	}

	for sc.Scan() {
		var hl indexHintLine
		if !parseHintLineFast(sc.Bytes(), &hl) {
			hl = indexHintLine{}
			if json.Unmarshal(sc.Bytes(), &hl) != nil {
				return 0, false, false
			}
		}
		if !fn(hl) {
			return 0, false, false
		}
	}
	if sc.Err() != nil {
		return 0, false, false
	}
	return meta.Covers, meta.HasBlobSize, true
}

// parseHintLineFast decodes a compact indexHintLine without encoding/json
// reflection. Falls back (returns false) on \u escapes, complex ix values, or
// non-compact formatting.
func parseHintLineFast(b []byte, hl *indexHintLine) bool {
	n := len(b)
	if n < 2 || b[0] != '{' || b[n-1] != '}' {
		return false
	}
	i := 1
	for i < n-1 {
		if b[i] != '"' {
			return false
		}
		kEnd, kEsc, ok := scanJSONString(b, i)
		if !ok || kEsc || kEnd+1 >= n || b[kEnd+1] != ':' {
			return false
		}
		key := b[i+1 : kEnd]
		i = kEnd + 2
		if i >= n {
			return false
		}
		switch string(key) {
		case "k":
			if b[i] != '"' {
				return false
			}
			vEnd, vEsc, ok := scanJSONString(b, i)
			if !ok {
				return false
			}
			if !vEsc {
				hl.Key = string(b[i+1 : vEnd])
			} else {
				ub, uok := unescapeJSONStringBytes(b[i+1 : vEnd])
				if !uok {
					return false
				}
				hl.Key = string(ub)
			}
			i = vEnd + 1
		case "o":
			v, nextI, ok := parseJSONInt64(b, i)
			if !ok {
				return false
			}
			hl.Off = v
			i = nextI
		case "n":
			v, nextI, ok := parseJSONInt64(b, i)
			if !ok {
				return false
			}
			hl.N = int32(v)
			i = nextI
		case "bs":
			v, nextI, ok := parseJSONInt64(b, i)
			if !ok {
				return false
			}
			hl.BlobSize = int32(v)
			i = nextI
		case "e":
			v, nextI, ok := parseJSONInt64(b, i)
			if !ok {
				return false
			}
			hl.Exp = v
			i = nextI
		case "ix":
			ix, nextI, ok := parseHintIXFast(b, i)
			if !ok {
				return false
			}
			hl.IX = ix
			i = nextI
		default:
			nextI, ok := skipJSONValue(b, i)
			if !ok {
				return false
			}
			i = nextI
		}
		if i < n-1 {
			if b[i] != ',' {
				return false
			}
			i++
		}
	}
	return i == n-1
}

// parseHintIXFast parses a flat JSON object of string/number index values.
func parseHintIXFast(b []byte, i int) (map[string]any, int, bool) {
	n := len(b)
	if i >= n || b[i] != '{' {
		return nil, 0, false
	}
	i++
	if i < n && b[i] == '}' {
		return nil, i + 1, true
	}
	out := make(map[string]any, 2)
	for i < n {
		if b[i] != '"' {
			return nil, 0, false
		}
		kEnd, kEsc, ok := scanJSONString(b, i)
		if !ok || kEsc || kEnd+1 >= n || b[kEnd+1] != ':' {
			return nil, 0, false
		}
		name := string(b[i+1 : kEnd])
		i = kEnd + 2
		if i >= n {
			return nil, 0, false
		}
		if b[i] == '"' {
			vEnd, vEsc, ok := scanJSONString(b, i)
			if !ok {
				return nil, 0, false
			}
			if !vEsc {
				out[name] = string(b[i+1 : vEnd])
			} else {
				ub, uok := unescapeJSONStringBytes(b[i+1 : vEnd])
				if !uok {
					return nil, 0, false
				}
				out[name] = string(ub)
			}
			i = vEnd + 1
		} else {
			endI, ok := skipJSONValue(b, i)
			if !ok {
				return nil, 0, false
			}
			f, err := strconv.ParseFloat(string(b[i:endI]), 64)
			if err != nil {
				return nil, 0, false
			}
			out[name] = f
			i = endI
		}
		if i < n && b[i] == ',' {
			i++
			continue
		}
		if i < n && b[i] == '}' {
			return out, i + 1, true
		}
		return nil, 0, false
	}
	return nil, 0, false
}

// loadIndexHint reads an index-hint file and returns its entries (sorted by
// key) and the covers watermark. ok is false if the hint is missing or
// unparseable, in which case the caller should fall back to a full log scan —
// the hint is a pure optimization, never the source of truth.
func loadIndexHint(path string) (entries []indexHintLine, covers int64, ok bool) {
	covers, _, ok = scanIndexHint(path, -1, func(hl indexHintLine) bool {
		entries = append(entries, hl)
		return true
	})
	if !ok {
		return nil, 0, false
	}
	return entries, covers, true
}
