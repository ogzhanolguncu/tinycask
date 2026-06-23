package main

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"iter"
	"log"
	"maps"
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
	dataFilePrefix = "%09d.data"
	hintFilePrefix = "%09d.hint"
)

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
	Merge() error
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
	dir      string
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

func Open(dir string, opts ...Option) (Tinycask, error) {
	if dir == "" {
		return nil, fmt.Errorf("open: dir must not be empty")
	}
	o, err := newOptions(opts...)
	if err != nil {
		return nil, fmt.Errorf("open %q: %w", dir, err)
	}

	segments, active, err := loadSegments(dir)
	if err != nil {
		return nil, fmt.Errorf("failed to load segments: %w", err)
	}

	tc := &tinycask{
		dir:      dir,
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

// INVARIANT: keep the %09d zero-pad so lexical order == numeric order.
// loadSegments (last ReadDir entry = active) and replayFromDisk (sorted keys =
// oldest->newest) both depend on it; unpadded ids diverge past 10 segments.
func generateNextSegFileName(activeSeg string) (string, error) {
	if activeSeg == "" {
		return fmt.Sprintf(dataFilePrefix, 1), nil
	}
	s := strings.TrimSuffix(activeSeg, ".data")
	n, err := strconv.Atoi(s)
	if err != nil {
		return "", fmt.Errorf("failed to convert segment name to int: %w", err)
	}
	return fmt.Sprintf(dataFilePrefix, n+1), nil
}

func generateNextHintFileName(dataFile string) (string, error) {
	s := strings.TrimSuffix(dataFile, ".data")
	n, err := strconv.Atoi(s)
	if err != nil {
		return "", fmt.Errorf("failed to convert segment name to int: %w", err)
	}
	return fmt.Sprintf(hintFilePrefix, n), nil
}

func getDataFiles(entries []os.DirEntry) []string {
	// Keep only real segment files. Ignores dirs, editor temp files, lost+found,
	// future .hint/.merge.tmp, etc. ReadDir is sorted, so this stays sorted.
	var dataFiles []string
	for _, e := range entries {
		if e.IsDir() || !isSegmentFile(e.Name()) {
			continue
		}
		dataFiles = append(dataFiles, e.Name())
	}
	return dataFiles
}

func createSegment(dir, name string) (seg *Segment, err error) {
	d, err := os.Open(dir)
	if err != nil {
		return nil, fmt.Errorf("failed to open dir for segment creation: %w", err)
	}
	defer func() {
		_ = d.Close()
	}()

	f, err := os.OpenFile(filepath.Join(dir, name), os.O_RDWR|os.O_EXCL|os.O_CREATE, 0o644)
	if err != nil {
		if errors.Is(err, os.ErrExist) {
			return nil, fmt.Errorf("segment %s already exists: %w", name, err)
		}
		return nil, fmt.Errorf("failed to open file for segment creation: %w", err)
	}
	defer func() {
		if err != nil {
			_ = f.Close()
		}
	}()

	if err = d.Sync(); err != nil {
		return nil, fmt.Errorf("sync segment %s: %w", dir, err)
	}

	return &Segment{
		id:     name,
		offset: 0,
		f:      f,
	}, nil
}

func createHintFile(dir, name string) (hint *os.File, err error) {
	d, err := os.Open(dir)
	if err != nil {
		return nil, fmt.Errorf("failed to open dir for segment creation: %w", err)
	}
	defer func() {
		_ = d.Close()
	}()

	f, err := os.OpenFile(filepath.Join(dir, name), os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, fmt.Errorf("failed to open file for segment creation: %w", err)
	}
	defer func() {
		if err != nil {
			_ = f.Close()
		}
	}()

	if err = d.Sync(); err != nil {
		return nil, fmt.Errorf("sync segment %s: %w", dir, err)
	}

	return f, nil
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

	dataFiles := getDataFiles(entries)
	segments := make(map[string]*Segment)

	if len(dataFiles) == 0 {
		fileName, err := generateNextSegFileName("")
		if err != nil {
			return nil, "", fmt.Errorf("failed to generate new file for rotation: %w", err)
		}

		seg, err := createSegment(dir, fileName)
		if err != nil {
			return nil, "", fmt.Errorf("failed to create segment for rotation: %w", err)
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
					return nil, "", fmt.Errorf("failed to open latest active file: %w", err)
				}
			} else {
				f, err = os.OpenFile(filepath.Join(dir, name), os.O_RDONLY, 0o644)
				if err != nil {
					return nil, "", fmt.Errorf("failed to open readonly segments: %w", err)
				}

			}

			info, err := f.Stat()
			if err != nil {
				return nil, "", fmt.Errorf("cannot stat file: %w", err)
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
				if errors.Is(err, io.EOF) {
					break // EOF
				}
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

		if id == tc.activeID {
			segment := tc.activeSegment()
			segment.offset = off
			if err := segment.f.Truncate(int64(off)); err != nil {
				return fmt.Errorf("truncate torn tail of %s: %w", segment.id, err)
			}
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
	if len(key) > int(maxKeySize) {
		return Entry{}, fmt.Errorf("key length %d exceeds maximum: %w", len(key), ErrKeyTooLarge)
	}
	if len(val) > int(maxValueSize) {
		return Entry{}, fmt.Errorf("value length %d exceeds maximum: %w", len(val), ErrValueTooLarge)
	}

	if Header+len(key)+len(val)+int(tc.activeSegment().offset) > int(tc.opts.ThresholdOption) {
		fileName, err := generateNextSegFileName(tc.activeID)
		if err != nil {
			return Entry{}, fmt.Errorf("failed to generate new file for rotation: %w", err)
		}

		seg, err := createSegment(tc.dir, fileName)
		if err != nil {
			return Entry{}, fmt.Errorf("failed to create segment for rotation: %w", err)
		}

		tc.activeID = fileName
		tc.segments[fileName] = seg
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
	tc.mu.RLock()
	defer tc.mu.RUnlock()

	if tc.broken {
		return nil, ErrCorrupted
	}

	if key == "" {
		return nil, ErrEmptyKey
	}

	e, found := tc.keydir[key]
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

type HintBlock struct {
	Epoch     int64
	Key       string
	Value     []byte
	KeySize   uint32
	ValueSize uint32
	RecordOff uint32
}

func (tc *tinycask) Merge() error {
	fileName, err := generateNextSegFileName(tc.activeID)
	if err != nil {
		return fmt.Errorf("failed to generate new file for rotation: %w", err)
	}

	liveData := make(map[string]HintBlock)

	// Oldest -> newest so later writes overwrite earlier ones per key.
	// filePrefix is zero-padded fixed width, so lexical order == numeric order.
	ids := slices.Sorted(maps.Keys(tc.segments))

	for _, id := range ids {
		seg := tc.segments[id]
		if seg.id == tc.activeID {
			continue
		}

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
				if errors.Is(err, io.EOF) {
					break // EOF
				}
				return err
			}
			block, err := decode(record)
			if err != nil {
				return ErrChecksumFailed
			}

			if block.Type == DELETE {
				delete(liveData, block.Key)
				off += recordSize
				continue
			}

			liveData[block.Key] = HintBlock{
				Epoch:     block.Epoch,
				Key:       block.Key,
				KeySize:   block.KeySize,
				ValueSize: block.ValueSize,
				Value:     block.Value,
				RecordOff: off,
			}
			off += recordSize
		}
	}

	newSeg, err := createSegment(tc.dir, fileName)
	if err != nil {
		return fmt.Errorf("failed to create segment for rotation: %w", err)
	}
	hf, err := generateNextHintFileName(fileName)
	if err != nil {
		return fmt.Errorf("failed to generate new hint file for merging: %w", err)
	}
	hintFile, err := createHintFile(tc.dir, hf)
	if err != nil {
		return err
	}

	for _, b := range liveData {
		if Header+len(b.Key)+len(b.Value)+int(newSeg.offset) > int(tc.opts.ThresholdOption) {
			fileName, err = generateNextSegFileName(fileName)
			if err != nil {
				return fmt.Errorf("failed to generate new file for rotation: %w", err)
			}

			newSeg, err = createSegment(tc.dir, fileName)
			if err != nil {
				return fmt.Errorf("failed to create segment for rotation: %w", err)
			}
			hf, err := generateNextHintFileName(fileName)
			if err != nil {
				return fmt.Errorf("failed to generate new hint file for merging: %w", err)
			}
			hintFile, err = createHintFile(tc.dir, hf)
			if err != nil {
				return err
			}
		}

		now := time.Now().UnixMilli()
		enc := encode(now, PUT, []byte(b.Key), b.Value)
		_, err := newSeg.f.Write(enc)
		if err != nil {
			// Handle failure or partial writes here
			return err
		}
		err = tc.writeHint(hintFile, b)
		if err != nil {
			return err
		}
		newSeg.offset += uint32(len(enc))
	}
	return nil
}

func (tc *tinycask) writeHint(hintFile *os.File, record HintBlock) error {
	enc := hintEncode(record, []byte(record.Key))
	_, err := hintFile.Write(enc)
	if err != nil {
		return err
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
