package nteedb

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"os"
)

// errStopScan is returned by a scanMainLog callback to stop the scan and treat
// the current record as the start of a torn tail (goodEnd excludes it).
var errStopScan = errors.New("nteedb: stop scan")

// mainLog is the append-only writer for main.jsonl — the store's main table and
// source of truth (not an auxiliary action log). It tracks the file size so each
// append can report the byte offset of the record it wrote without an extra stat.
// All writes are serialized under db.mu, so buf is safely reused across appends.
type mainLog struct {
	f    *os.File
	size int64
	sync bool // fsync after every append
	buf  []byte
}

// openMainLog opens (creating if necessary) the main log for appending.
func openMainLog(path string, sync bool) (*mainLog, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	return &mainLog{f: f, size: info.Size(), sync: sync}, nil
}

// openMainLogFn is a seam so tests can inject a reopen failure into the
// compaction swap (the fail-stop path there is otherwise unreachable).
var openMainLogFn = openMainLog

// mainHandles bundles the three fds the store keeps on main.jsonl. Each holds
// exactly the privilege its role needs:
//
//   - log: O_APPEND writer — the kernel forces every write to EOF, so appends
//     physically cannot clobber existing records (and, for the same reason,
//     this fd cannot do the patcher's positional writes: pwrite on an O_APPEND
//     fd ignores its offset and appends).
//   - reader: read-only, shared by every record read — no read path can
//     mutate the log.
//   - patcher: O_RDWR, used ONLY by Incr's in-place counter patches; its
//     writes hold db.mu and never change a record's length.
//
// The set is opened and closed as one unit so Open and the compaction swap
// cannot drift apart.
type mainHandles struct {
	log     *mainLog
	reader  *os.File
	patcher *os.File
}

// openMainHandles opens all three main.jsonl handles, cleaning up partial
// opens on error. The file must already exist or be creatable: the log is
// opened first with O_CREATE, so the other two opens always find it.
func openMainHandles(path string, sync bool) (mainHandles, error) {
	lg, err := openMainLogFn(path, sync)
	if err != nil {
		return mainHandles{}, err
	}
	reader, err := os.Open(path)
	if err != nil {
		_ = lg.close()
		return mainHandles{}, err
	}
	patcher, err := os.OpenFile(path, os.O_RDWR, 0o644)
	if err != nil {
		_ = lg.close()
		_ = reader.Close()
		return mainHandles{}, err
	}
	return mainHandles{log: lg, reader: reader, patcher: patcher}, nil
}

// close closes every non-nil handle, returning the first error.
func (h mainHandles) close() error {
	var err error
	if h.log != nil {
		if e := h.log.close(); e != nil {
			err = e
		}
	}
	if h.reader != nil {
		if e := h.reader.Close(); e != nil && err == nil {
			err = e
		}
	}
	if h.patcher != nil {
		if e := h.patcher.Close(); e != nil && err == nil {
			err = e
		}
	}
	return err
}

// append writes r as one JSONL line and returns the byte offset at which it was
// written and the total bytes written (including the trailing newline). It
// fsyncs per write when the log was opened in durable mode.
func (l *mainLog) append(r record) (off int64, n int32, err error) {
	return l.appendSync(r, l.sync)
}

// batchWriteChunkBytes caps the per-write coalescing buffer used by PutBatch
// and range deletes, amortizing write(2) syscalls while keeping peak RAM O(1)
// even for huge batches.
const batchWriteChunkBytes = 64 << 10

// maxMainLogBuf caps the retained single-write marshaling buffer on mainLog so
// an occasional huge record does not pin memory permanently.
const maxMainLogBuf = 128 << 10

// appendSync is append with an explicit per-write fsync decision: batch writers
// pass false and issue one flush at the end of the batch instead.
func (l *mainLog) appendSync(r record, sync bool) (off int64, n int32, err error) {
	est := 48 + len(r.Key) + len(r.Value) + len(r.Text)
	if cap(l.buf) < est {
		l.buf = make([]byte, 0, est)
	}
	data, err := appendRecordJSON(l.buf[:0], r)
	if err != nil {
		return 0, 0, err
	}
	data = append(data, '\n')
	if cap(data) <= maxMainLogBuf {
		l.buf = data[:0]
	} else {
		l.buf = nil
	}
	off = l.size
	if _, err := l.f.Write(data); err != nil {
		return 0, 0, err
	}
	if sync {
		if err := l.f.Sync(); err != nil {
			return 0, 0, err
		}
	}
	n = int32(len(data))
	l.size += int64(n)
	return off, n, nil
}

// writeRaw appends a pre-framed buffer of one or more JSONL lines to the main
// log in a single write(2) call, returning the starting byte offset.
func (l *mainLog) writeRaw(data []byte) (off int64, err error) {
	off = l.size
	if _, err := l.f.Write(data); err != nil {
		return 0, err
	}
	l.size += int64(len(data))
	return off, nil
}

// flush fsyncs the underlying file.
func (l *mainLog) flush() error { return l.f.Sync() }

// close closes the underlying file.
func (l *mainLog) close() error { return l.f.Close() }

// readLineScratch reads one '\n'-terminated line from r using ReadSlice on the
// common path (zero allocation) and falling back to *scratch for lines longer
// than r's buffer. The returned slice is valid until the next call.
func readLineScratch(r *bufio.Reader, scratch *[]byte) ([]byte, error) {
	frag, err := r.ReadSlice('\n')
	if err == nil {
		return frag, nil
	}
	if !errors.Is(err, bufio.ErrBufferFull) {
		return nil, err
	}
	buf := append((*scratch)[:0], frag...)
	for {
		frag, err = r.ReadSlice('\n')
		buf = append(buf, frag...)
		if err == nil {
			*scratch = buf
			return buf, nil
		}
		if !errors.Is(err, bufio.ErrBufferFull) {
			*scratch = buf
			return nil, err
		}
	}
}

// scanMainLog reads records from the log at path starting at byte offset `from`,
// invoking fn for each complete, parseable record with its offset and total
// byte length (including the trailing newline).
//
// It returns goodEnd: the offset just past the last complete, parseable record.
// A torn final line (crash mid-append: no trailing newline) or a line that
// fails to parse is treated as the end of valid data — fn is not called for it,
// and goodEnd points at its start so the caller can truncate the file there.
//
// A missing file is not an error: goodEnd == from and fn is never called.
func scanMainLog(path string, from int64, fn func(r record, off int64, n int32) error) (goodEnd int64, err error) {
	return scanMainLogWith(path, from, false, fn)
}

// scanMainLogMeta is scanMainLog for index replay: it skips decoding inline
// value payloads ("s"/"v") when lines are compact JSON, avoiding reflection
// and value allocations on boot/recovery.
func scanMainLogMeta(path string, from int64, fn func(r record, off int64, n int32) error) (goodEnd int64, err error) {
	return scanMainLogWith(path, from, true, fn)
}

func scanMainLogWith(path string, from int64, metaOnly bool, fn func(r record, off int64, n int32) error) (goodEnd int64, err error) {
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return from, nil
		}
		return 0, err
	}
	defer f.Close()

	if _, err := f.Seek(from, io.SeekStart); err != nil {
		return 0, err
	}
	r := bufio.NewReaderSize(f, 64<<10)
	var scratch []byte
	off := from
	for {
		line, rerr := readLineScratch(r, &scratch)
		if rerr == io.EOF {
			// Any bytes here lack a trailing newline → torn tail; ignore them.
			return off, nil
		}
		if rerr != nil {
			return 0, rerr
		}
		trimmed := bytes.TrimSuffix(line, []byte{'\n'})
		var rec record
		var perr error
		if metaOnly {
			var ok bool
			if rec, ok = parseRecordMetaFast(trimmed); !ok {
				rec, perr = unmarshalRecord(trimmed)
			}
		} else {
			rec, perr = unmarshalRecord(trimmed)
		}
		if perr != nil {
			// Corrupt line → treat as the start of the torn tail.
			return off, nil
		}
		n := int32(len(line))
		if ferr := fn(rec, off, n); ferr != nil {
			if errors.Is(ferr, errStopScan) {
				// The callback declared this record the start of the torn
				// tail: stop cleanly, goodEnd excludes it.
				return off, nil
			}
			return 0, ferr
		}
		off += int64(n)
	}
}
