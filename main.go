package main

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"iter"
	"log"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	contract "github.com/ogzhanolguncu/bitcask/pkg"
)

const (
	offCRC       = 0
	crcSize      = 4
	offEpoch     = offCRC + crcSize
	offType      = offEpoch + 8
	offKeySize   = offType + 1
	offValueSize = offKeySize + 4
	offKey       = offValueSize + 4
	// Header order is:
	// CRC => 4 bytes
	// Epoch => 8 bytes
	// Type => 0x00 PUT, 0x01 DELETE => 1 byte
	// Key Size => 4 byte
	// Value size => 4 byte
	Header = offKey // header ends where the key begins
)

const filePrefix = "%09d.data"

type OpType byte

const (
	PUT    OpType = 0x00
	DELETE OpType = 0x01
)

var validOps = map[OpType]bool{
	PUT:    true,
	DELETE: true,
}

func isValidOp(b OpType) bool {
	_, ok := validOps[b]
	return ok
}

func main() {
	tc, _ := Open("data")
	for k := range tc.Keys() {
		log.Print(k)
	}
}

type Block struct {
	Epoch     int64
	Type      OpType
	KeySize   uint32
	ValueSize uint32
	Key       string
	Value     []byte
}

func encode(epoch int64, typ OpType, key, val []byte) []byte {
	contract.Require(len(key) > 0, "key must not be empty")
	contract.Require(len(key) <= math.MaxUint32, "key too large: %d bytes (max %d)", len(key), math.MaxUint32)
	contract.Require(len(val) <= math.MaxUint32, "val too large: %d bytes (max %d)", len(val), math.MaxUint32)
	contract.Require(isValidOp(typ), "invalid op type 0x%02x (valid: PUT=0x00, DELETE=0x01)", typ)

	buf := make([]byte, Header+len(key)+len(val))
	binary.LittleEndian.PutUint64(buf[offEpoch:], uint64(epoch))
	buf[offType] = byte(typ)
	binary.LittleEndian.PutUint32(buf[offKeySize:], uint32(len(key)))
	binary.LittleEndian.PutUint32(buf[offValueSize:], uint32(len(val)))
	copy(buf[offKey:], key)
	copy(buf[offKey+len(key):], val)
	binary.LittleEndian.PutUint32(buf[offCRC:offCRC+crcSize], crc32.ChecksumIEEE(buf[offEpoch:]))

	return buf
}

func decode(data []byte) (Block, error) {
	if len(data) < Header {
		return Block{}, fmt.Errorf("record too short: %d bytes, need at least %d", len(data), Header)
	}

	crc := binary.LittleEndian.Uint32(data[offCRC : offCRC+crcSize])
	bcrc := crc32.ChecksumIEEE(data[offEpoch:])
	if crc != bcrc {
		return Block{}, fmt.Errorf("crc mismatch: stored=0x%08x computed=0x%08x", crc, bcrc)
	}

	block := Block{}
	block.Epoch = int64(binary.LittleEndian.Uint64(data[offEpoch:offType]))
	block.Type = OpType(data[offType])
	if !isValidOp(block.Type) {
		return Block{}, fmt.Errorf("invalid op type 0x%02x (valid: PUT=0x00, DELETE=0x01)", block.Type)
	}
	block.KeySize = binary.LittleEndian.Uint32(data[offKeySize:offValueSize])
	block.ValueSize = binary.LittleEndian.Uint32(data[offValueSize:offKey])

	if Header+int(block.KeySize)+int(block.ValueSize) != len(data) {
		return Block{}, fmt.Errorf("sizes inconsistent with buffer: header=%d key=%d val=%d total=%d",
			Header, block.KeySize, block.ValueSize, len(data))
	}

	block.Key = string(data[offKey : offKey+block.KeySize])
	block.Value = data[offKey+block.KeySize:]

	return block, nil
}

var (
	ErrKeyNotFound    = errors.New("tinycask: key not found")
	ErrDatabaseClosed = errors.New("tinycask: database closed")
	ErrChecksumFailed = errors.New("tinycask: checksum failed")
	ErrKeyTooLarge    = errors.New("tinycask: key too large")
	ErrValueTooLarge  = errors.New("tinycask: value too large")
	ErrEmptyKey       = errors.New("tinycask: empty key")
	ErrCorrupted      = errors.New("tinycask: data corrupted")
	ErrSegmentMissing = errors.New("tinycask: segment not found")
)

type Tinycask interface {
	Get(key string) ([]byte, error)
	Put(key string, val []byte) error
	Delete(key string) error
	Keys() iter.Seq[string]
	Fold(fn func(key string, val []byte) bool) error
	Close() error
}

type Entry struct {
	FileID       string
	RecordSize   uint32 // Header + keySize + valueSize
	RecordOffset uint32 // start of record (offCRC)
	ValueSize    uint32
	Epoch        int64
}

type tinycask struct {
	segments map[string]*Segment
	activeID string
	keydir   map[string]Entry
	mu       *sync.RWMutex
	broken   bool
	opts     options
	done     chan struct{}
	dOnce    sync.Once
	wg       sync.WaitGroup
}

type StratKind int

const (
	OSync StratKind = iota
	Interval
	None
)

type Strat struct {
	Kind       StratKind
	IntervalMs int
}

type options struct {
	SyncOption Strat
}

type Option func(*options)

func WithSyncStrat(s Strat) Option {
	return func(opts *options) {
		opts.SyncOption = s
	}
}

func Open(dir string, opts ...Option) (Tinycask, error) {
	o := options{
		SyncOption: Strat{Kind: None},
	}

	for _, opt := range opts {
		opt(&o)
	}

	segments, active, err := loadSegments(dir)
	if err != nil {
		return nil, fmt.Errorf("failed to load segments: %w", err)
	}

	tc := &tinycask{
		keydir:   make(map[string]Entry),
		broken:   false,
		mu:       &sync.RWMutex{},
		segments: segments,
		activeID: active,
		opts:     o,
		done:     make(chan struct{}),
	}
	err = tc.replayFromDisk()
	if err != nil {
		return nil, fmt.Errorf("replay from disk failed for %s: %w", dir, err)
	}

	if tc.opts.SyncOption.Kind == Interval {
		contract.Require(o.SyncOption.IntervalMs > 0, "sync option interval must be greater than 0")
		ticker := time.NewTicker(time.Duration(o.SyncOption.IntervalMs) * time.Millisecond)
		tc.wg.Go(func() {
			defer ticker.Stop()
			for {
				select {
				case <-tc.done:
					return
				case <-ticker.C:
					if err := tc.activeSegment().f.Sync(); err != nil {
						log.Printf("interval sync failed: %v", err)
					}
				}
			}
		})
	}
	return tc, nil
}

type Segment struct {
	id     string
	offset uint32
	f      *os.File
}

// isSegmentFile reports whether name matches filePrefix ("%09d.data"):
// exactly 9 digits followed by ".data".
func isSegmentFile(name string) bool {
	const suffix = ".data"
	const digits = 9
	if len(name) != digits+len(suffix) {
		return false
	}
	if name[digits:] != suffix {
		return false
	}
	for i := range digits {
		if name[i] < '0' || name[i] > '9' {
			return false
		}
	}
	return true
}

func generateNextSegFile(dir string) (string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return "", fmt.Errorf("cannot read dir %s: %w", dir, err)
	}
	for i, e := range entries {
		if e.IsDir() || !isSegmentFile(e.Name()) {
			continue
		}
		isLast := i == len(entries)-1
		if isLast {
			s := strings.TrimSuffix(e.Name(), ".data")
			n, err := strconv.Atoi(s)
			if err != nil {
				log.Fatalf("Conversion failed: %v", err)
			}
			return fmt.Sprintf(filePrefix, n+1), nil
		}
	}
	return "", nil
}

func loadSegments(dir string) (map[string]*Segment, string, error) {
	var activeID string

	// os.ReadDir returns entries sorted by filename. filePrefix is zero-padded
	// fixed width, so lexical order == numeric order: the last entry is the
	// highest id and therefore the active (writable) segment.
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, "", fmt.Errorf("cannot read dir %s: %w", dir, err)
	}

	segments := make(map[string]*Segment)

	// Keep only real segment files. Ignores dirs, editor temp files, lost+found,
	// future .hint/.merge.tmp, etc. ReadDir is sorted, so this stays sorted.
	var dataFiles []string
	for _, e := range entries {
		if e.IsDir() || !isSegmentFile(e.Name()) {
			continue
		}
		dataFiles = append(dataFiles, e.Name())
	}

	if len(dataFiles) == 0 {
		fileName := fmt.Sprintf(filePrefix, 1)
		f, err := os.OpenFile(filepath.Join(dir, fileName), os.O_RDWR|os.O_APPEND|os.O_CREATE, 0o644)
		if err != nil {
			return nil, "", fmt.Errorf("cannot open file %s: %w", fileName, err)
		}

		seg := &Segment{
			f:      f,
			id:     fileName,
			offset: 0,
		}

		segments[fileName] = seg
		activeID = fileName
	} else {
		for i, name := range dataFiles {
			isLast := i == len(dataFiles)-1
			var f *os.File
			if isLast {
				f, err = os.OpenFile(filepath.Join(dir, name), os.O_RDWR|os.O_APPEND|os.O_CREATE, 0o644)
				if err != nil {
					log.Printf("cannot open file %s: %v", name, err)
					continue
				}
			} else {
				f, err = os.OpenFile(filepath.Join(dir, name), os.O_RDONLY, 0o644)
				if err != nil {
					log.Printf("cannot open file %s: %v", name, err)
					continue
				}

			}

			info, err := f.Stat()
			if err != nil {
				log.Printf("cannot stat file %s: %v", name, err)
				continue
			}

			segment := &Segment{
				f:      f,
				id:     name,
				offset: uint32(info.Size()),
			}

			segments[name] = segment

			if isLast {
				activeID = segment.id
			}
		}
	}

	return segments, activeID, nil
}

func (tc *tinycask) replayFromDisk() error {
	keydir := make(map[string]Entry)

	// Oldest -> newest so later writes overwrite earlier ones per key.
	// filePrefix is zero-padded fixed width, so lexical order == numeric order.
	ids := slices.Sorted(maps.Keys(tc.segments))

	for _, id := range ids {
		seg := tc.segments[id]
		var off uint32

		for {
			buf := make([]byte, Header)
			if _, err := seg.f.ReadAt(buf, int64(off)); err != nil {
				if errors.Is(err, io.EOF) {
					break // EOF
				}
				return err
			}

			keySize := binary.LittleEndian.Uint32(buf[offKeySize:offValueSize])
			valSize := binary.LittleEndian.Uint32(buf[offValueSize:offKey])

			recordSize := Header + keySize + valSize
			record := make([]byte, recordSize)

			if _, err := seg.f.ReadAt(record, int64(off)); err != nil {
				return err
			}
			block, err := decode(record)
			if err != nil {
				return ErrChecksumFailed
			}

			if block.Type == DELETE {
				delete(keydir, block.Key)
				off += recordSize
				continue
			}

			keydir[block.Key] = Entry{
				FileID:       seg.id,
				RecordOffset: off,
				RecordSize:   recordSize,
				ValueSize:    block.ValueSize,
				Epoch:        block.Epoch,
			}
			off += recordSize
		}

		// Active segment's cursor = end of file; that's where the next append lands.
		if id == tc.activeID {
			segment := tc.activeSegment()
			segment.offset = off
		}
	}

	tc.keydir = keydir
	return nil
}

func (tc *tinycask) activeSegment() *Segment {
	seg, found := tc.segments[tc.activeID]
	contract.Require(found, "active segment %q missing from segments map", tc.activeID)
	return seg
}

func (tc *tinycask) appendLocked(key string, val []byte, op OpType) (Entry, error) {
	if tc.broken {
		return Entry{}, ErrCorrupted
	}

	if key == "" {
		return Entry{}, ErrEmptyKey
	}
	if len(key) > math.MaxUint32 {
		return Entry{}, fmt.Errorf("key length %d exceeds maximum: %w", len(key), ErrKeyTooLarge)
	}
	if len(val) > math.MaxUint32 {
		return Entry{}, fmt.Errorf("value length %d exceeds maximum: %w", len(val), ErrValueTooLarge)
	}

	now := time.Now().UnixMilli()

	enc := encode(now, op, []byte(key), val)

	segment := tc.activeSegment()
	n, err := segment.f.Write(enc)
	if err != nil {
		// remove the partial record so file length == t.offset again
		if n > 0 {
			if terr := segment.f.Truncate(int64(segment.offset)); terr != nil {
				tc.broken = true // can't recover; refuse further writes to this file
				return Entry{}, fmt.Errorf("truncate after partial write: %v: %w", terr, ErrCorrupted)
			}
		}
		return Entry{}, err
	}

	if tc.opts.SyncOption.Kind == OSync {
		if err := tc.activeSegment().f.Sync(); err != nil {
			tc.broken = true
			return Entry{}, fmt.Errorf("%w: fsync failed, write not durable: %w", ErrCorrupted, err)
		}
	}

	valSize := uint32(len(val))
	recordSize := Header + uint32(len(key)) + valSize

	entry := Entry{
		FileID:       segment.id,
		ValueSize:    valSize,
		RecordSize:   recordSize,
		RecordOffset: segment.offset,
		Epoch:        now,
	}

	segment.offset += recordSize

	return entry, nil
}

func (tc *tinycask) Put(key string, val []byte) error {
	tc.mu.Lock()
	defer tc.mu.Unlock()
	entry, err := tc.appendLocked(key, val, PUT)
	if err != nil {
		return err
	}

	tc.keydir[key] = entry
	return nil
}

func (tc *tinycask) readVal(e Entry) ([]byte, error) {
	seg, ok := tc.segments[e.FileID]
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrSegmentMissing, e.FileID)
	}
	buf := make([]byte, e.RecordSize)

	if _, err := seg.f.ReadAt(buf, int64(e.RecordOffset)); err != nil {
		return nil, err
	}
	block, err := decode(buf)
	if err != nil {
		return nil, ErrChecksumFailed
	}
	return block.Value, nil
}

func (tc *tinycask) Get(key string) ([]byte, error) {
	if tc.broken {
		return nil, ErrCorrupted
	}

	if key == "" {
		return nil, ErrEmptyKey
	}

	tc.mu.RLock()
	e, found := tc.keydir[key]
	tc.mu.RUnlock()
	if !found {
		return nil, ErrKeyNotFound
	}

	return tc.readVal(e)
}

func (tc *tinycask) Delete(key string) error {
	tc.mu.Lock()
	defer tc.mu.Unlock()

	if key == "" {
		return ErrEmptyKey
	}
	if tc.broken {
		return ErrCorrupted
	}
	if _, found := tc.keydir[key]; !found {
		return nil // no-op, skip tombstone
	}
	if _, err := tc.appendLocked(key, nil, DELETE); err != nil {
		return err
	}
	delete(tc.keydir, key)
	return nil
}

func (tc *tinycask) Keys() iter.Seq[string] {
	return func(yield func(string) bool) {
		tc.mu.RLock()
		keys := make([]string, 0, len(tc.keydir))
		for k := range tc.keydir {
			keys = append(keys, k)
		}
		tc.mu.RUnlock()
		for _, k := range keys {
			if !yield(k) {
				return
			}
		}
	}
}

func (tc *tinycask) Fold(fn func(string, []byte) bool) error {
	if tc.broken {
		return ErrCorrupted
	}

	tc.mu.RLock()
	snapshot := maps.Clone(tc.keydir)
	tc.mu.RUnlock()

	for k, v := range snapshot {
		val, err := tc.readVal(v)
		if err != nil {
			return fmt.Errorf("fold: read key %q: %w", k, err)
		}
		if !fn(k, val) {
			return nil
		}
	}
	return nil
}

func (tc *tinycask) Close() error {
	tc.dOnce.Do(func() { close(tc.done) })
	tc.wg.Wait()
	var errs []error
	for _, seg := range tc.segments {
		if tc.opts.SyncOption.Kind == None {
			if err := seg.f.Sync(); err != nil {
				errs = append(errs, fmt.Errorf("sync segment %s: %w", seg.id, err))
			}
		}

		if err := seg.f.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close segment %s: %w", seg.id, err))
		}
	}
	return errors.Join(errs...)
}
