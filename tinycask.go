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
	"golang.org/x/sys/unix"
)

// The lock-correctness fixes. The interval-sync goroutine and public Sync() both call activeSegment() with no lock while writers mutate activeID/segments. That's a live data race, not an optimization. This is the one thing on the whole list I'd call should, not could. Do it regardless of anything else.
// *Segment in Entry (your #1). Drops a map lookup per read, zero risk, tiny change. You already committed to it. Good.

const (
	dataFilePrefix = "%09d.data"
	hintFilePrefix = "%09d.hint"
)

var (
	ErrKeyNotFound     = errors.New("tinycask: key not found")
	ErrDatabaseClosed  = errors.New("tinycask: database closed")
	ErrChecksumFailed  = errors.New("tinycask: checksum failed")
	ErrKeyTooLarge     = errors.New("tinycask: key too large")
	ErrValueTooLarge   = errors.New("tinycask: value too large")
	ErrEmptyKey        = errors.New("tinycask: empty key")
	ErrCorrupted       = errors.New("tinycask: data corrupted")
	ErrSegmentMissing  = errors.New("tinycask: segment not found")
	ErrMergeInProgress = errors.New("tinycask: merge in progress")
)

type Tinycask interface {
	Get(key string) ([]byte, error)
	Put(key string, val []byte) error
	Delete(key string) error
	Keys() iter.Seq[string]
	Fold(fn func(key string, val []byte) bool) error
	Merge() error
	Sync() error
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
	dir       string
	segments  map[string]*Segment
	activeID  string
	keydir    map[string]Entry
	dead      map[string]uint32
	mu        *sync.RWMutex
	broken    bool
	opts      options
	done      chan struct{}
	closeOnce sync.Once
	wg        sync.WaitGroup
	isMerging bool

	// Required for crash injection tests
	rename func(oldpath, newpath string) error
	remove func(name string) error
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
		dead:     make(map[string]uint32),
		broken:   false,
		mu:       &sync.RWMutex{},
		segments: segments,
		activeID: active,
		opts:     o,
		done:     make(chan struct{}),
		rename:   os.Rename,
		remove:   os.Remove,
	}

	entries, _ := os.ReadDir(tc.dir)
	for _, e := range entries {
		n := e.Name()
		if strings.HasSuffix(n, ".data.merge") || strings.HasSuffix(n, ".hint.merge") {
			os.Remove(filepath.Join(tc.dir, n))
		}
	}

	err = tc.replay()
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
					// tc.Sync() grabs the active segment under RLock, so this no
					// longer races writers mutating activeID/segments on rotation.
					if err := tc.Sync(); err != nil {
						log.Printf("interval sync failed: %v", err)
					}
				}
			}
		})
	}

	if tc.opts.AutoMergeEnabled {
		t := time.NewTicker(time.Duration(tc.opts.AutoMergeInterval) * time.Millisecond)
		tc.wg.Go(func() {
			defer t.Stop()
			for {
				select {
				case <-tc.done:
					return
				case <-t.C:
					if tc.checkIfEligibleForMerge() { // RLock inside
						if err := tc.Merge(); err != nil {
							log.Printf("auto-merge: %v", err)
						}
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
	mmap   []byte // nil = not mapped (active segment or empty file)
}

func unmapSeg(s *Segment) {
	if len(s.mmap) > 0 {
		_ = unix.Munmap(s.mmap)
		s.mmap = nil
	}
}

func mmapReadOnly(f *os.File) ([]byte, error) {
	fi, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if fi.Size() == 0 {
		return nil, nil
	}
	return unix.Mmap(int(f.Fd()), 0, int(fi.Size()), unix.PROT_READ, unix.MAP_SHARED)
}

type FileKind int

const (
	NotRequested FileKind = iota
	HintFile
	DataFile
)

const digits = 9

func classifyFile(name string) FileKind {
	if len(name) < digits {
		return NotRequested
	}
	prefix, suffix := name[:digits], name[digits:]
	for i := range digits {
		if prefix[i] < '0' || prefix[i] > '9' {
			return NotRequested
		}
	}

	switch suffix {
	case ".hint":
		return HintFile
	case ".data":
		return DataFile
	default:
		return NotRequested
	}
}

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

func getDataAndHintFiles(entries []os.DirEntry) ([]string, []string) {
	var dataFiles, hintFiles []string

	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		kind := classifyFile(e.Name())
		switch kind {
		case HintFile:
			hintFiles = append(hintFiles, e.Name())
		case DataFile:
			dataFiles = append(dataFiles, e.Name())
		default:
			// no-op
		}

	}
	return dataFiles, hintFiles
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

func loadSegments(dir string) (map[string]*Segment, string, error) {
	var activeID string

	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, "", fmt.Errorf("cannot read dir %s: %w", dir, err)
	}

	dataFiles, _ := getDataAndHintFiles(entries)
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
			var mmap []byte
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

				mmap, err = mmapReadOnly(f)
				if err != nil {
					return nil, "", fmt.Errorf("failed to mmap: %w", err)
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
				mmap:   mmap,
			}

			segments[name] = segment

			if isLast {
				activeID = segment.id
			}
		}
	}

	return segments, activeID, nil
}

func (tc *tinycask) replay() error {
	ids := slices.Sorted(maps.Keys(tc.segments))

	entries, _ := os.ReadDir(tc.dir)
	_, hintFiles := getDataAndHintFiles(entries)

	var skipList []string
	for _, h := range hintFiles {
		skipList = append(skipList, h[:digits]+".data")
	}

	for _, id := range hintFiles {
		if err := tc.replayHint(id); err != nil {
			return err
		}
	}

	for _, id := range ids {
		if slices.Contains(skipList, id) {
			continue
		}
		if err := tc.replayFile(id); err != nil {
			return err
		}
	}

	return nil
}

func (tc *tinycask) replayHint(id string) error {
	f, err := os.OpenFile(filepath.Join(tc.dir, id), os.O_RDONLY, 0o644)
	if err != nil {
		return fmt.Errorf("failed to open readonly hint: %w", err)
	}
	dataID := id[:digits] + ".data"
	var off uint32
	for {
		hdr := make([]byte, HintHeader)
		if _, err := f.ReadAt(hdr, int64(off)); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return err
		}
		keySize := binary.LittleEndian.Uint32(hdr[offHintKeySize:offHintValueSize])
		recordSize := HintHeader + keySize
		record := make([]byte, recordSize)
		if _, err := f.ReadAt(record, int64(off)); err != nil {
			if errors.Is(err, io.EOF) {
				break // EOF
			}
			return err
		}
		hb, err := hintDecode(record)
		if err != nil {
			return err
		}
		tc.applyRecord(hb.Key, hb.Epoch, Entry{
			FileID:       dataID,
			RecordOffset: hb.RecordOff,
			RecordSize:   Header + hb.KeySize + hb.ValueSize,
			ValueSize:    hb.ValueSize,
			Epoch:        hb.Epoch,
		}, false)
		off += recordSize
	}
	return nil
}

func (tc *tinycask) replayFile(id string) error {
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

		tc.applyRecord(block.Key, block.Epoch, Entry{
			Epoch:        block.Epoch,
			RecordOffset: off,
			FileID:       seg.id,
			RecordSize:   recordSize,
			ValueSize:    block.ValueSize,
		}, block.Type == DELETE)
		off += recordSize
	}

	if id == tc.activeID {
		segment := tc.activeSegment()
		segment.offset = off
		if err := segment.f.Truncate(int64(off)); err != nil {
			return fmt.Errorf("truncate torn tail of %s: %w", segment.id, err)
		}
	}
	return nil
}

func (tc *tinycask) applyRecord(key string, epoch int64, entry Entry, isDelete bool) {
	prev, ok := tc.keydir[key]
	if ok && prev.Epoch > epoch {
		tc.dead[entry.FileID] += entry.RecordSize
		return
	}
	if ok {
		tc.dead[prev.FileID] += prev.RecordSize
	}
	if isDelete {
		delete(tc.keydir, key)
		return
	}
	tc.keydir[key] = entry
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

	// Never rotate an empty active segment: an oversized record (bigger than the
	// threshold on its own) is written where it is rather than pushed onto a fresh
	// empty file, which would just leave the current one wasted. Mirrors the
	// tmpOff>0 guard in Merge's slot roll.
	if tc.activeSegment().offset > 0 &&
		Header+len(key)+len(val)+int(tc.activeSegment().offset) > int(tc.opts.Threshold) {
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

func (tc *tinycask) markDead(old Entry) {
	tc.dead[old.FileID] += old.RecordSize
}

func (tc *tinycask) Put(key string, val []byte) error {
	tc.mu.Lock()
	defer tc.mu.Unlock()

	old, hadOld := tc.keydir[key]

	entry, err := tc.appendLocked(key, val, PUT)
	if err != nil {
		return err
	}

	if hadOld {
		tc.markDead(old)
	}
	tc.keydir[key] = entry
	return nil
}

func (tc *tinycask) readVal(e Entry) ([]byte, error) {
	seg, ok := tc.segments[e.FileID]
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrSegmentMissing, e.FileID)
	}
	return readValFrom(seg.f, seg.mmap, e)
}

func readValFrom(f *os.File, mmap []byte, e Entry) ([]byte, error) {
	if len(mmap) > 0 {
		record := mmap[e.RecordOffset : e.RecordOffset+e.RecordSize]
		val, err := decodeValue(record)
		if err != nil {
			return nil, ErrChecksumFailed
		}

		out := make([]byte, len(val))
		copy(out, val)
		return out, nil
	}
	buf := make([]byte, e.RecordSize)
	if _, err := f.ReadAt(buf, int64(e.RecordOffset)); err != nil {
		return nil, err
	}
	val, err := decodeValue(buf)
	if err != nil {
		return nil, ErrChecksumFailed
	}
	return val, nil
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

	old, found := tc.keydir[key]
	if !found {
		return nil // no-op, skip tombstone
	}
	if _, err := tc.appendLocked(key, nil, DELETE); err != nil {
		return err
	}
	tc.markDead(old)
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
	tc.mu.RLock()
	if tc.broken {
		tc.mu.RUnlock()
		return ErrCorrupted
	}
	keys := make([]string, 0, len(tc.keydir))
	for k := range tc.keydir {
		keys = append(keys, k)
	}
	tc.mu.RUnlock()

	for _, k := range keys {
		tc.mu.RLock()
		e, ok := tc.keydir[k]
		if !ok {
			tc.mu.RUnlock()
			continue // deleted since the key snapshot
		}
		val, err := tc.readVal(e)
		tc.mu.RUnlock()
		if err != nil {
			return fmt.Errorf("fold: read key %q: %w", k, err)
		}
		if !fn(k, val) {
			return nil
		}
	}
	return nil
}

func (tc *tinycask) Sync() error {
	tc.mu.RLock()
	if tc.broken {
		tc.mu.RUnlock()
		return ErrCorrupted
	}
	seg := tc.activeSegment()
	tc.mu.RUnlock()
	if err := seg.f.Sync(); err != nil {
		return fmt.Errorf("sync failed: %w", err)
	}
	return nil
}

type HintBlock struct {
	Epoch     int64
	Key       string
	KeySize   uint32
	ValueSize uint32
	RecordOff uint32
}

type tmpSlot struct {
	dataID string
	data   *os.File
	hint   *os.File
}

type snapKey struct {
	key string
	e   Entry
}

type mergeLayout struct {
	reused   []string
	obsolete []string
}

func (tc *tinycask) Merge() error {
	plan, ok, err := tc.beginMerge()
	if err != nil || !ok {
		return err
	}
	defer tc.endMerge()

	res, err := tc.copyLive(plan)
	if err != nil {
		cleanupTemps(tc.dir, res.tmps)
		return err
	}

	newSegs, err := tc.stageFiles(res.tmps, res.layout)
	if err != nil {
		return fmt.Errorf("merge: stage files: %w", err)
	}

	tc.commitInMemory(res.layout, res.entries, plan, newSegs)
	return nil
}

func (tc *tinycask) commitInMemory(layout mergeLayout, staged map[string]Entry, plan map[string]struct{}, newSegs map[string]*Segment) {
	tc.mu.Lock()
	defer tc.mu.Unlock()

	for id, seg := range newSegs {
		if old, ok := tc.segments[id]; ok {
			unmapSeg(old)     // release mapping before dropping the old fd
			_ = old.f.Close() // stale fd its file was replaced by rename
		}
		tc.segments[id] = seg
		tc.dead[id] = 0
	}

	for _, id := range layout.obsolete {
		if old, ok := tc.segments[id]; ok {
			unmapSeg(old)     // release mapping before dropping the old fd
			_ = old.f.Close() // file already removed from disk in stageFiles
		}
		delete(tc.segments, id)
		delete(tc.dead, id)
	}

	for k, v := range staged {
		cur, ok := tc.keydir[k]
		if !ok {
			// Deleted mid copy
			continue
		}
		if _, inSet := plan[cur.FileID]; !inSet {
			// Moved to active
			continue
		}
		tc.keydir[k] = v
	}
}

type mergeResult struct {
	entries map[string]Entry
	tmps    []tmpSlot
	layout  mergeLayout
}

type mergeWriter struct {
	dir       string
	threshold int
	targetIDs []string

	data *os.File
	hint *os.File
	slot int
	off  uint32
	tmps []tmpSlot
}

func (w *mergeWriter) open() error {
	data, hint, err := openTemp(w.dir, w.targetIDs[w.slot])
	if err != nil {
		return err
	}
	w.data, w.hint = data, hint
	w.tmps = append(w.tmps, tmpSlot{w.targetIDs[w.slot], w.data, w.hint})
	return nil
}

func (w *mergeWriter) ensureSlot(rec uint32) error {
	switch {
	case w.data == nil:
		return w.open()
	case w.off > 0 && int(w.off)+int(rec) > w.threshold && w.slot+1 < len(w.targetIDs):
		if err := w.sync(); err != nil {
			return err
		}
		w.slot++
		w.off = 0
		return w.open()
	}
	return nil
}

func (w *mergeWriter) sync() error {
	return syncPair(w.data, w.hint)
}

func syncPair(data, hint *os.File) error {
	if err := data.Sync(); err != nil {
		return err
	}
	return hint.Sync()
}

func (tc *tinycask) copyLive(plan map[string]struct{}) (mergeResult, error) {
	targetIDs := slices.Sorted(maps.Keys(plan))

	var snapshot []snapKey
	for k, e := range tc.keydir {
		if _, ok := plan[e.FileID]; ok {
			snapshot = append(snapshot, snapKey{key: k, e: e})
		}
	}

	fds := make(map[string]*os.File, len(plan))
	for id := range plan {
		fds[id] = tc.segments[id].f
	}
	tc.mu.Unlock()

	staged := map[string]Entry{}

	w := &mergeWriter{dir: tc.dir, threshold: int(tc.opts.Threshold), targetIDs: targetIDs}
	for _, sk := range snapshot {
		k, e := sk.key, sk.e
		val, err := readValFrom(fds[e.FileID], nil, e)
		if err != nil {
			return mergeResult{}, fmt.Errorf("merge: read live key %q: %w", k, err)
		}

		rec := uint32(Header) + uint32(len(k)) + uint32(len(val))
		if err := w.ensureSlot(rec); err != nil {
			return mergeResult{}, err
		}

		if _, err = w.data.Write(encode(e.Epoch, PUT, []byte(k), val)); err != nil {
			return mergeResult{}, fmt.Errorf("merge: write record %q: %w", k, err)
		}
		hintEnc := hintEncode(HintBlock{
			Epoch: e.Epoch, Key: k, KeySize: uint32(len(k)),
			ValueSize: e.ValueSize, RecordOff: w.off,
		}, []byte(k))
		if _, err = w.hint.Write(hintEnc); err != nil {
			return mergeResult{}, fmt.Errorf("merge: write hint %q: %w", k, err)
		}

		staged[k] = Entry{
			FileID: targetIDs[w.slot], RecordOffset: w.off,
			RecordSize: rec, ValueSize: e.ValueSize, Epoch: e.Epoch,
		}
		w.off += rec
	}

	var layout mergeLayout
	if w.data == nil {
		layout.obsolete = targetIDs
	} else {
		layout.reused = targetIDs[:w.slot+1]
		layout.obsolete = targetIDs[w.slot+1:]
	}
	for _, tmp := range w.tmps {
		if err := syncPair(tmp.data, tmp.hint); err != nil {
			return mergeResult{}, err
		}
	}
	return mergeResult{entries: staged, tmps: w.tmps, layout: layout}, nil
}

// cleanupTemps discards temp segment debris left by a failed copyLive.
func cleanupTemps(dir string, tmps []tmpSlot) {
	for _, tmp := range tmps {
		base := strings.TrimSuffix(tmp.dataID, ".data")
		tmp.data.Close()
		tmp.hint.Close()
		os.Remove(filepath.Join(dir, base+".data.merge"))
		os.Remove(filepath.Join(dir, base+".hint.merge"))
	}
}

func (tc *tinycask) beginMerge() (map[string]struct{}, bool, error) {
	tc.mu.Lock()
	if tc.broken {
		tc.mu.Unlock()
		return nil, false, ErrCorrupted
	}
	if tc.isMerging {
		tc.mu.Unlock()
		return nil, false, ErrMergeInProgress
	}
	mergeSet := make(map[string]struct{}, len(tc.segments)-1)
	for _, v := range tc.segments {
		if v.id == tc.activeID {
			continue
		}
		mergeSet[v.id] = struct{}{}
	}
	if len(mergeSet) == 0 {
		tc.mu.Unlock()
		return nil, false, nil
	}
	tc.isMerging = true
	return mergeSet, true, nil
}

func (tc *tinycask) endMerge() {
	tc.mu.Lock()
	tc.isMerging = false
	tc.mu.Unlock()
}

func (tc *tinycask) stageFiles(tmps []tmpSlot, layout mergeLayout) (map[string]*Segment, error) {
	for _, tmp := range tmps {
		base := strings.TrimSuffix(tmp.dataID, ".data")
		dataTmp := filepath.Join(tc.dir, base+".data.merge")
		hintTmp := filepath.Join(tc.dir, base+".hint.merge")
		dataDst := filepath.Join(tc.dir, tmp.dataID)
		hintDst := filepath.Join(tc.dir, base+".hint")

		if err := tmp.data.Close(); err != nil {
			return nil, fmt.Errorf("merge: close temp data %s: %w", base, err)
		}
		if err := tmp.hint.Close(); err != nil {
			return nil, fmt.Errorf("merge: close temp hint %s: %w", base, err)
		}

		if err := tc.rename(dataTmp, dataDst); err != nil {
			return nil, fmt.Errorf("merge: rename %s: %w", dataTmp, err)
		}

		if err := tc.rename(hintTmp, hintDst); err != nil {
			return nil, fmt.Errorf("merge: rename %s: %w", hintTmp, err)
		}
	}
	if err := fsyncDir(tc.dir); err != nil {
		return nil, fmt.Errorf("merge: fsync dir after rename: %w", err)
	}

	for _, id := range layout.obsolete {
		base := strings.TrimSuffix(id, ".data")
		if err := tc.remove(filepath.Join(tc.dir, id)); err != nil {
			return nil, fmt.Errorf("merge: remove obsolete %s: %w", id, err)
		}

		if err := tc.remove(filepath.Join(tc.dir, base+".hint")); err != nil && !os.IsNotExist(err) {
			return nil, fmt.Errorf("merge: failed to remove hint file %s: %w", filepath.Join(tc.dir, base+".hint"), err)
		}
	}

	if err := fsyncDir(tc.dir); err != nil {
		return nil, fmt.Errorf("merge: fsync dir after obsolete cleanup: %w", err)
	}

	newSegs := make(map[string]*Segment, len(layout.reused))
	closeStaged := func() {
		for _, s := range newSegs {
			unmapSeg(s)
			_ = s.f.Close()
		}
	}
	for _, id := range layout.reused {
		f, err := os.OpenFile(filepath.Join(tc.dir, id), os.O_RDONLY, 0o644)
		if err != nil {
			closeStaged()
			return nil, fmt.Errorf("merge: failed to open file: %w", err)
		}

		info, err := f.Stat()
		if err != nil {
			_ = f.Close()
			closeStaged()
			return nil, fmt.Errorf("merge: cannot stat file: %w", err)
		}

		mmap, err := mmapReadOnly(f)
		if err != nil {
			_ = f.Close()
			closeStaged()
			return nil, fmt.Errorf("merge: failed to mmap: %w", err)
		}

		newSegs[id] = &Segment{
			f:      f,
			id:     id,
			offset: uint32(info.Size()),
			mmap:   mmap,
		}
	}

	return newSegs, nil
}

func (tc *tinycask) checkIfEligibleForMerge() bool {
	tc.mu.RLock()
	defer tc.mu.RUnlock()

	var totalDead, totalSize uint32
	for id, seg := range tc.segments {
		if id == tc.activeID {
			continue
		}
		totalSize += seg.offset
		totalDead += tc.dead[id]
	}

	immutables := len(tc.segments) - 1

	return totalSize > 0 &&
		float64(totalDead)/float64(totalSize) >= tc.opts.AutoMergeThreshold &&
		immutables >= tc.opts.AutoMergeMinSegments
}

func fsyncDir(dir string) (err error) {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer func() {
		if cerr := d.Close(); cerr != nil && err == nil {
			err = cerr
		}
	}()
	return d.Sync()
}

func openTemp(dir, dataID string) (tmpData *os.File, tmpHint *os.File, err error) {
	base := strings.TrimSuffix(dataID, ".data")
	dataPath := filepath.Join(dir, base+".data.merge")
	hintPath := filepath.Join(dir, base+".hint.merge")

	tmpData, err = os.OpenFile(dataPath, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, nil, fmt.Errorf("open temp data %s: %w", dataPath, err)
	}

	tmpHint, err = os.OpenFile(hintPath, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		_ = tmpData.Close()
		return nil, nil, fmt.Errorf("open temp hint %s: %w", hintPath, err)
	}

	return tmpData, tmpHint, nil
}

func (tc *tinycask) Close() error {
	tc.closeOnce.Do(func() { close(tc.done) })
	tc.wg.Wait()
	var errs []error
	for _, seg := range tc.segments {
		if tc.opts.SyncOption.Kind == None {
			if err := seg.f.Sync(); err != nil {
				errs = append(errs, fmt.Errorf("sync segment %s: %w", seg.id, err))
			}
		}

		unmapSeg(seg)

		if err := seg.f.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close segment %s: %w", seg.id, err))
		}
	}
	return errors.Join(errs...)
}
