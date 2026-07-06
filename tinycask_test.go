package main

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// newDB returns a fresh store backed by an isolated temp dir. It returns the
// concrete *tinycask for the few tests that need white-box access (broken).
func newDB(t *testing.T) *tinycask {
	t.Helper()
	db, _ := newDBDir(t)
	return db
}

// newDBDir is newDB but also returns the backing directory, for tests that must
// reach the on-disk segment file directly (corruption tests).
func newDBDir(t *testing.T) (*tinycask, string) {
	t.Helper()
	dir := t.TempDir()
	db, err := Open(dir)
	require.NoError(t, err, "Open")
	t.Cleanup(func() { _ = db.Close() })
	return db.(*tinycask), dir
}

// segPath returns the path to the first segment file inside dir.
func segPath(dir string) string {
	return filepath.Join(dir, fmt.Sprintf(dataFilePrefix, 1))
}

// Happy path through the storage layer: write -> keydir -> ReadAt -> decode.
// Byte-level codec edges (binary, multibyte, huge) are covered by FuzzRoundTrip;
// here we only need value edges the DB path can mishandle.
func TestPutGet_RoundTrip(t *testing.T) {
	cases := []struct {
		name string
		key  string
		val  []byte
	}{
		{"ascii", "oz", []byte("testing-put")},
		{"empty value", "k", []byte{}},
		{"large value", "big", bytes.Repeat([]byte("v"), 1<<16)},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db := newDB(t)

			require.NoError(t, db.Put(tc.key, tc.val), "Put")

			got, err := db.Get(tc.key)
			require.NoError(t, err, "Get")
			require.Equal(t, tc.val, got, "value round-trip")
		})
	}
}

func TestPut_Overwrite_LatestWins(t *testing.T) {
	db := newDB(t)

	require.NoError(t, db.Put("k", []byte("v1")))
	require.NoError(t, db.Put("k", []byte("v2")))

	got, err := db.Get("k")
	require.NoError(t, err)
	require.Equal(t, []byte("v2"), got, "Get should return the most recent write")
}

// Proves record offsets advance correctly: a wrong offset makes the second or
// third Get read a different record and fail.
func TestPutGet_MultipleKeys(t *testing.T) {
	db := newDB(t)

	want := map[string][]byte{
		"a":     []byte("alpha"),
		"b":     []byte("bravo"),
		"third": []byte("charlie"),
	}
	for k, v := range want {
		require.NoError(t, db.Put(k, v), "Put %q", k)
	}
	for k, v := range want {
		got, err := db.Get(k)
		require.NoError(t, err, "Get %q", k)
		require.Equal(t, v, got, "value for %q", k)
	}
}

func TestGet_NotFound(t *testing.T) {
	db := newDB(t)

	_, err := db.Get("missing")
	require.ErrorIs(t, err, ErrKeyNotFound)
}

func TestPut_EmptyKey(t *testing.T) {
	db := newDB(t)

	err := db.Put("", []byte("v"))
	require.ErrorIs(t, err, ErrEmptyKey)
}

func TestGet_EmptyKey(t *testing.T) {
	db := newDB(t)

	_, err := db.Get("")
	require.ErrorIs(t, err, ErrEmptyKey)
}

func TestPut_BrokenRejected(t *testing.T) {
	db := newDB(t)
	db.broken = true

	err := db.Put("k", []byte("v"))
	require.ErrorIs(t, err, ErrCorrupted)
}

func TestGet_BrokenRejected(t *testing.T) {
	db := newDB(t)
	db.broken = true

	_, err := db.Get("k")
	require.ErrorIs(t, err, ErrCorrupted)
}

// Reopening a populated file must rebuild the keydir from disk so reads see the
// data written by the previous instance.
func TestReplay_ReopenSeesData(t *testing.T) {
	dir := t.TempDir()

	db1, err := Open(dir)
	require.NoError(t, err, "Open #1")
	require.NoError(t, db1.Put("a", []byte("alpha")))
	require.NoError(t, db1.Put("b", []byte("bravo")))
	require.NoError(t, db1.Close())

	db2, err := Open(dir)
	require.NoError(t, err, "Open #2")
	t.Cleanup(func() { _ = db2.Close() })

	got, err := db2.Get("a")
	require.NoError(t, err, "Get a after replay")
	require.Equal(t, []byte("alpha"), got)

	got, err = db2.Get("b")
	require.NoError(t, err, "Get b after replay")
	require.Equal(t, []byte("bravo"), got)
}

// Replay must apply records in order so the last write to a key wins.
func TestReplay_OverwriteLatestWins(t *testing.T) {
	dir := t.TempDir()

	db1, err := Open(dir)
	require.NoError(t, err, "Open #1")
	require.NoError(t, db1.Put("k", []byte("v1")))
	require.NoError(t, db1.Put("k", []byte("v2")))
	require.NoError(t, db1.Close())

	db2, err := Open(dir)
	require.NoError(t, err, "Open #2")
	t.Cleanup(func() { _ = db2.Close() })

	got, err := db2.Get("k")
	require.NoError(t, err, "Get after replay")
	require.Equal(t, []byte("v2"), got, "latest write must win after replay")
}

// After replay, tc.offset must point at end of file so new writes append past
// the replayed records instead of overwriting them.
func TestReplay_OffsetContinues(t *testing.T) {
	dir := t.TempDir()

	db1, err := Open(dir)
	require.NoError(t, err, "Open #1")
	require.NoError(t, db1.Put("a", []byte("alpha")))
	require.NoError(t, db1.Close())

	db2, err := Open(dir)
	require.NoError(t, err, "Open #2")
	t.Cleanup(func() { _ = db2.Close() })

	require.NoError(t, db2.Put("b", []byte("bravo")), "Put after replay")

	got, err := db2.Get("a")
	require.NoError(t, err, "old key still readable")
	require.Equal(t, []byte("alpha"), got)

	got, err = db2.Get("b")
	require.NoError(t, err, "new key readable")
	require.Equal(t, []byte("bravo"), got)
}

// Opening an empty file must succeed with an empty keydir, not error on EOF.
func TestReplay_EmptyFile(t *testing.T) {
	dir := t.TempDir()

	db, err := Open(dir)
	require.NoError(t, err, "Open empty file")
	t.Cleanup(func() { _ = db.Close() })

	_, err = db.Get("missing")
	require.ErrorIs(t, err, ErrKeyNotFound)
}

// A corrupt record on disk must fail replay with a checksum error, not load
// silent bad data into the keydir.
func TestReplay_CorruptedRecord(t *testing.T) {
	dir := t.TempDir()

	db1, err := Open(dir)
	require.NoError(t, err, "Open #1")
	require.NoError(t, db1.Put("k", []byte("value")))
	require.NoError(t, db1.Close())

	seg := segPath(dir)
	info, err := os.Stat(seg)
	require.NoError(t, err)
	last := info.Size() - 1

	fd, err := os.OpenFile(seg, os.O_RDWR, 0o644)
	require.NoError(t, err)
	one := make([]byte, 1)
	_, err = fd.ReadAt(one, last)
	require.NoError(t, err)
	one[0] ^= 0xFF
	_, err = fd.WriteAt(one, last)
	require.NoError(t, err)
	require.NoError(t, fd.Close())

	_, err = Open(dir)
	require.ErrorIs(t, err, ErrChecksumFailed)
}

func TestReplay_TruncatedRecordBody_Dropped(t *testing.T) {
	dir := t.TempDir()

	db1, err := Open(dir)
	require.NoError(t, err, "Open #1")
	require.NoError(t, db1.Put("good", []byte("kept")))
	require.NoError(t, db1.Put("tail", []byte("torn-value")))
	require.NoError(t, db1.Close())

	// Drop the final byte: "tail"'s header is intact but its body is one short,
	// so the record ReadAt returns io.EOF.
	seg := segPath(dir)
	info, err := os.Stat(seg)
	require.NoError(t, err)
	require.NoError(t, os.Truncate(seg, info.Size()-1), "truncate body")

	db2, err := Open(dir)
	require.NoError(t, err, "replay must not error on a torn trailing record")
	t.Cleanup(func() { _ = db2.Close() })

	got, err := db2.Get("good")
	require.NoError(t, err, "complete record before the torn tail must survive")
	require.Equal(t, []byte("kept"), got)

	_, err = db2.Get("tail")
	require.ErrorIs(t, err, ErrKeyNotFound, "torn trailing record must be dropped")

	// Offset must sit at the end of the last good record, so a fresh write
	// overwrites the torn bytes instead of stacking past them.
	require.NoError(t, db2.Put("tail", []byte("rewritten")), "Put after replay")
	got, err = db2.Get("tail")
	require.NoError(t, err)
	require.Equal(t, []byte("rewritten"), got)
}

func TestReplay_TruncatedHeader_Dropped(t *testing.T) {
	dir := t.TempDir()

	db1, err := Open(dir)
	require.NoError(t, err, "Open #1")
	require.NoError(t, db1.Put("good", []byte("kept")))
	require.NoError(t, db1.Close())

	// Append a few stray bytes (fewer than Header) after the complete record.
	seg := segPath(dir)
	info, err := os.Stat(seg)
	require.NoError(t, err)
	require.Less(t, 5, Header, "stray fragment must be shorter than a header")
	require.NoError(t, os.Truncate(seg, info.Size()+5), "append partial header")

	db2, err := Open(dir)
	require.NoError(t, err, "replay must not error on a torn trailing header")
	t.Cleanup(func() { _ = db2.Close() })

	got, err := db2.Get("good")
	require.NoError(t, err, "complete record before the torn header must survive")
	require.Equal(t, []byte("kept"), got)
}

func TestDelete_ThenGet(t *testing.T) {
	db := newDB(t)

	require.NoError(t, db.Put("k", []byte("v")))
	require.NoError(t, db.Delete("k"))

	_, err := db.Get("k")
	require.ErrorIs(t, err, ErrKeyNotFound)
}

func TestDelete_Missing_NoOp(t *testing.T) {
	db := newDB(t)

	require.NoError(t, db.Delete("missing"), "deleting absent key is a no-op success")
}

func TestDelete_EmptyKey(t *testing.T) {
	db := newDB(t)

	err := db.Delete("")
	require.ErrorIs(t, err, ErrEmptyKey)
}

func TestDelete_BrokenRejected(t *testing.T) {
	db := newDB(t)
	db.broken = true

	err := db.Delete("k")
	require.ErrorIs(t, err, ErrCorrupted)
}

func TestDelete_ThenPut_Resurrects(t *testing.T) {
	db := newDB(t)

	require.NoError(t, db.Put("k", []byte("v1")))
	require.NoError(t, db.Delete("k"))
	require.NoError(t, db.Put("k", []byte("v2")))

	got, err := db.Get("k")
	require.NoError(t, err)
	require.Equal(t, []byte("v2"), got)
}

// Replay must drop a key whose last record is a tombstone.
func TestReplay_DeleteTombstone(t *testing.T) {
	dir := t.TempDir()

	db1, err := Open(dir)
	require.NoError(t, err, "Open #1")
	require.NoError(t, db1.Put("k", []byte("v")))
	require.NoError(t, db1.Delete("k"))
	require.NoError(t, db1.Close())

	db2, err := Open(dir)
	require.NoError(t, err, "Open #2")
	t.Cleanup(func() { _ = db2.Close() })

	_, err = db2.Get("k")
	require.ErrorIs(t, err, ErrKeyNotFound)
}

// Put after delete must survive replay: last write wins across a tombstone.
func TestReplay_DeleteThenPut(t *testing.T) {
	dir := t.TempDir()

	db1, err := Open(dir)
	require.NoError(t, err, "Open #1")
	require.NoError(t, db1.Put("k", []byte("v1")))
	require.NoError(t, db1.Delete("k"))
	require.NoError(t, db1.Put("k", []byte("v2")))
	require.NoError(t, db1.Close())

	db2, err := Open(dir)
	require.NoError(t, err, "Open #2")
	t.Cleanup(func() { _ = db2.Close() })

	got, err := db2.Get("k")
	require.NoError(t, err)
	require.Equal(t, []byte("v2"), got)
}

// Fold must visit every live key with its current value.
func TestFold_VisitsAll(t *testing.T) {
	db := newDB(t)

	want := map[string][]byte{
		"a": []byte("alpha"),
		"b": []byte("bravo"),
		"c": []byte("charlie"),
	}
	for k, v := range want {
		require.NoError(t, db.Put(k, v))
	}

	got := map[string][]byte{}
	err := db.Fold(func(k string, v []byte) bool {
		got[k] = append([]byte(nil), v...) // copy: v may alias internal buffers
		return true
	})
	require.NoError(t, err)
	require.Equal(t, want, got)
}

// Returning false from fn stops iteration early.
func TestFold_StopEarly(t *testing.T) {
	db := newDB(t)
	for _, k := range []string{"a", "b", "c", "d"} {
		require.NoError(t, db.Put(k, []byte(k)))
	}

	calls := 0
	err := db.Fold(func(k string, v []byte) bool {
		calls++
		return false // stop after the first
	})
	require.NoError(t, err, "early stop is not an error")
	require.Equal(t, 1, calls, "fn must be called exactly once")
}

// Deleted keys must not be visited.
func TestFold_SkipsDeleted(t *testing.T) {
	db := newDB(t)
	require.NoError(t, db.Put("keep", []byte("v")))
	require.NoError(t, db.Put("gone", []byte("v")))
	require.NoError(t, db.Delete("gone"))

	var seen []string
	err := db.Fold(func(k string, v []byte) bool {
		seen = append(seen, k)
		return true
	})
	require.NoError(t, err)
	require.Equal(t, []string{"keep"}, seen)
}

// Fold returns the latest value after overwrite.
func TestFold_LatestValue(t *testing.T) {
	db := newDB(t)
	require.NoError(t, db.Put("k", []byte("v1")))
	require.NoError(t, db.Put("k", []byte("v2")))

	var got []byte
	err := db.Fold(func(k string, v []byte) bool {
		got = append([]byte(nil), v...)
		return true
	})
	require.NoError(t, err)
	require.Equal(t, []byte("v2"), got)
}

// Fold on an empty store visits nothing and succeeds.
func TestFold_Empty(t *testing.T) {
	db := newDB(t)

	calls := 0
	err := db.Fold(func(k string, v []byte) bool {
		calls++
		return true
	})
	require.NoError(t, err)
	require.Equal(t, 0, calls)
}

func TestFold_BrokenRejected(t *testing.T) {
	db := newDB(t)
	db.broken = true

	err := db.Fold(func(k string, v []byte) bool { return true })
	require.ErrorIs(t, err, ErrCorrupted)
}

// A corrupt on-disk record must surface as an error during Fold, not be
// silently skipped.
func TestFold_CorruptedRecord(t *testing.T) {
	db, dir := newDBDir(t)
	require.NoError(t, db.Put("k", []byte("value")))

	seg := segPath(dir)
	info, err := os.Stat(seg)
	require.NoError(t, err)
	last := info.Size() - 1

	fd, err := os.OpenFile(seg, os.O_RDWR, 0o644)
	require.NoError(t, err)
	one := make([]byte, 1)
	_, err = fd.ReadAt(one, last)
	require.NoError(t, err)
	one[0] ^= 0xFF
	_, err = fd.WriteAt(one, last)
	require.NoError(t, err)
	require.NoError(t, fd.Close())

	err = db.Fold(func(k string, v []byte) bool { return true })
	require.Error(t, err, "corrupt record must fail Fold")
}

// Corrupting the on-disk record must surface as a checksum failure on Get,
// not silent bad data.
func TestGet_CorruptedRecord(t *testing.T) {
	db, dir := newDBDir(t)
	require.NoError(t, db.Put("k", []byte("value")))

	// Flip the last byte (inside the value region) via a separate fd so the
	// keydir still points at the now-corrupt record.
	seg := segPath(dir)
	info, err := os.Stat(seg)
	require.NoError(t, err)
	last := info.Size() - 1

	fd, err := os.OpenFile(seg, os.O_RDWR, 0o644)
	require.NoError(t, err)
	one := make([]byte, 1)
	_, err = fd.ReadAt(one, last)
	require.NoError(t, err)
	one[0] ^= 0xFF
	_, err = fd.WriteAt(one, last)
	require.NoError(t, err)
	require.NoError(t, fd.Close())

	_, err = db.Get("k")
	require.ErrorIs(t, err, ErrChecksumFailed)
}

// --- Rotation ---

func bigVal() []byte { return bytes.Repeat([]byte("v"), int(maxValueSize)) }

func countSegs(t *testing.T, dir string) int {
	t.Helper()
	m, err := filepath.Glob(filepath.Join(dir, "*.data"))
	require.NoError(t, err)
	return len(m)
}

// A single sub-threshold write must not rotate: one record fits one segment.
func TestRotate_NoRotationUnderThreshold(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir, WithThresholdOf(minThreshold))
	require.NoError(t, err, "Open")
	t.Cleanup(func() { _ = db.Close() })

	require.NoError(t, db.Put("k", bigVal()))
	require.Equal(t, 1, countSegs(t, dir), "sub-threshold write must stay in one segment")
}

// Crossing the threshold opens a new segment, advances activeID, and keeps the
// pre-rotation key readable from the now-inactive segment.
func TestRotate_CrossThreshold(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir, WithThresholdOf(minThreshold))
	require.NoError(t, err, "Open")
	t.Cleanup(func() { _ = db.Close() })
	tc := db.(*tinycask)

	require.NoError(t, db.Put("a", bigVal()))
	first := tc.activeID
	require.NoError(t, db.Put("b", bigVal())) // would exceed threshold -> rotate

	require.NotEqual(t, first, tc.activeID, "second write must rotate to a new segment")
	require.Equal(t, 2, countSegs(t, dir), "rotation must create a second segment file")

	for _, k := range []string{"a", "b"} {
		v, err := db.Get(k)
		require.NoError(t, err, "Get %q across segments", k)
		require.True(t, bytes.Equal(bigVal(), v), "value for %q", k)
	}
}

// Reopen must replay every segment in order so keys written before and after a
// rotation are both visible after restart.
func TestRotate_ReplayMultiSegment(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir, WithThresholdOf(minThreshold))
	require.NoError(t, err, "Open #1")
	require.NoError(t, db.Put("a", bigVal()))
	require.NoError(t, db.Put("b", bigVal())) // rotates
	require.NoError(t, db.Close())
	require.Equal(t, 2, countSegs(t, dir), "precondition: two segments on disk")

	db2, err := Open(dir, WithThresholdOf(minThreshold))
	require.NoError(t, err, "Open #2")
	t.Cleanup(func() { _ = db2.Close() })

	for _, k := range []string{"a", "b"} {
		v, err := db2.Get(k)
		require.NoError(t, err, "Get %q after multi-segment replay", k)
		require.True(t, bytes.Equal(bigVal(), v), "value for %q", k)
	}
}

// Close must be idempotent: dOnce guards close(done) and the fds are closed
// once. A second Close should not panic (double close(done)) or double-close fds.
func TestClose_DoubleClose(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir, WithSyncStrat(Strat{Kind: Interval, IntervalMs: 5}))
	require.NoError(t, err, "Open")

	require.NoError(t, db.Put("k", []byte("v")), "Put")

	require.NotPanics(t, func() {
		_ = db.Close()
		_ = db.Close()
	}, "second Close must not panic")
}

// The interval-sync goroutine touches activeSegment().f.Sync() while Put writes
// to the same fd. Run with -race: Close must wg.Wait() the goroutine before
// closing the fds, otherwise the ticker can Sync a closed file (or race a write).
func TestInterval_ConcurrentWrites(t *testing.T) {
	dir := t.TempDir()
	// 1ms interval => ticker fires repeatedly during the write loop.
	db, err := Open(dir, WithSyncStrat(Strat{Kind: Interval, IntervalMs: 1}))
	require.NoError(t, err, "Open")

	for i := range 500 {
		key := fmt.Sprintf("k%d", i)
		require.NoError(t, db.Put(key, []byte("value")), "Put")
	}

	// Close while the ticker is live; wg.Wait() must drain the goroutine before
	// the fd-close loop runs.
	require.NoError(t, db.Close(), "Close")

	got, err := Open(dir)
	require.NoError(t, err, "reopen")
	v, err := got.Get("k499")
	require.NoError(t, err, "Get after reopen")
	require.Equal(t, []byte("value"), v)
	require.NoError(t, got.Close())
}

// createSegment uses O_EXCL|O_CREATE, so a name that already exists on disk must
// fail with a wrapped os.ErrExist rather than silently reopening (which would let
// two writers share one active fd, or clobber an existing segment).
func TestCreateSegment_AlreadyExists(t *testing.T) {
	dir := t.TempDir()
	name := fmt.Sprintf(dataFilePrefix, 1)

	seg, err := createSegment(dir, name)
	require.NoError(t, err, "first create")
	require.NoError(t, seg.f.Close())

	_, err = createSegment(dir, name)
	require.Error(t, err, "second create on existing name must fail")
	require.ErrorIs(t, err, os.ErrExist, "must wrap os.ErrExist")
	require.Contains(t, err.Error(), "already exists", "message names the collision")
}

// The EEXIST guard must not touch the existing file: O_EXCL means we never open
// the fd, so prior segment bytes survive a failed create. Guards against data loss.
func TestCreateSegment_ExistingDataUntouched(t *testing.T) {
	dir := t.TempDir()
	name := fmt.Sprintf(dataFilePrefix, 1)
	path := filepath.Join(dir, name)

	want := []byte("existing segment bytes")
	require.NoError(t, os.WriteFile(path, want, 0o644), "seed file")

	_, err := createSegment(dir, name)
	require.ErrorIs(t, err, os.ErrExist, "create over existing file must fail")

	got, err := os.ReadFile(path)
	require.NoError(t, err, "read seeded file")
	require.Equal(t, want, got, "failed create must not truncate or modify the file")
}

// A non-colliding name takes the success path: empty segment, zero offset, id set,
// and a live fd that accepts writes. Asserts the branch the EEXIST guard sits in.
func TestCreateSegment_FreshNameSucceeds(t *testing.T) {
	dir := t.TempDir()
	name := fmt.Sprintf(dataFilePrefix, 7)

	seg, err := createSegment(dir, name)
	require.NoError(t, err, "create fresh")
	t.Cleanup(func() { _ = seg.f.Close() })

	require.Equal(t, name, seg.id, "id is the file name")
	require.Equal(t, uint32(0), seg.offset, "fresh segment starts at offset 0")

	n, err := seg.f.WriteString("ok")
	require.NoError(t, err, "fd must be writable (O_RDWR)")
	require.Equal(t, 2, n)
}

func taggedVal(tag string) []byte {
	v := bytes.Repeat([]byte("x"), int(maxValueSize))
	copy(v, tag)
	return v
}

func immutableSegs(t *testing.T, dir, activeID string) []string {
	t.Helper()
	m, err := filepath.Glob(filepath.Join(dir, "*.data"))
	require.NoError(t, err)
	var out []string
	for _, p := range m {
		if filepath.Base(p) != activeID {
			out = append(out, p)
		}
	}
	return out
}

// --- Merge / compaction (Option A: low-id reuse) ---

// mergeTemps returns leftover *.merge temp files. A clean merge leaves none.
func mergeTemps(t *testing.T, dir string) []string {
	t.Helper()
	m, err := filepath.Glob(filepath.Join(dir, "*.merge"))
	require.NoError(t, err)
	return m
}

// seedForMerge writes a..e (each big enough to rotate under minThreshold), then
// overwrites a and c and deletes b, leaving stale copies + a tombstone scattered
// across immutable segments. Returns the live snapshot the DB must hold afterward.
func seedForMerge(t *testing.T, db Tinycask) map[string][]byte {
	t.Helper()
	for _, k := range []string{"a", "b", "c", "d", "e"} {
		require.NoError(t, db.Put(k, taggedVal(k+"-v1")), "Put %q", k)
	}
	require.NoError(t, db.Put("a", taggedVal("a-v2")), "overwrite a")
	require.NoError(t, db.Put("c", taggedVal("c-v2")), "overwrite c")
	require.NoError(t, db.Delete("b"), "delete b")
	return map[string][]byte{
		"a": taggedVal("a-v2"),
		"c": taggedVal("c-v2"),
		"d": taggedVal("d-v1"),
		"e": taggedVal("e-v1"),
	}
}

func TestMerge_CompactsAndPreservesState(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir, WithThresholdOf(minThreshold))
	require.NoError(t, err, "Open")
	t.Cleanup(func() { _ = db.Close() })
	tc := db.(*tinycask)

	want := seedForMerge(t, db)

	activeBefore := tc.activeID
	segsBefore := countSegs(t, dir)
	require.GreaterOrEqual(t, len(immutableSegs(t, dir, activeBefore)), 3,
		"precondition: >=3 immutable segments to compact")

	require.NoError(t, db.Merge(), "Merge")

	for k, v := range want {
		got, err := db.Get(k)
		require.NoError(t, err, "Get %q after merge", k)
		require.Equal(t, v, got, "latest value for %q after merge", k)
	}
	_, err = db.Get("b")
	require.ErrorIs(t, err, ErrKeyNotFound, "deleted key must stay gone after merge")

	require.Less(t, countSegs(t, dir), segsBefore, "merge must reduce the segment count")
	require.Equal(t, activeBefore, tc.activeID, "merge must not touch the active segment")
	require.Empty(t, mergeTemps(t, dir), "merge must leave no .merge temps")

	require.NoError(t, db.Put("f", taggedVal("f-v1")), "Put after merge")
	got, err := db.Get("f")
	require.NoError(t, err, "Get new key after merge")
	require.Equal(t, taggedVal("f-v1"), got)
}

// Merged data + hints must be durable: a fresh Open replays disk into the same
// state, proving the rename/fsync commit and epoch-tiebreak replay hold.
func TestMerge_SurvivesReopen(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir, WithThresholdOf(minThreshold))
	require.NoError(t, err, "Open")

	want := seedForMerge(t, db)
	require.NoError(t, db.Merge(), "Merge")
	require.NoError(t, db.Close(), "Close before reopen")

	db2, err := Open(dir, WithThresholdOf(minThreshold))
	require.NoError(t, err, "reopen")
	t.Cleanup(func() { _ = db2.Close() })

	for k, v := range want {
		got, err := db2.Get(k)
		require.NoError(t, err, "Get %q after reopen", k)
		require.Equal(t, v, got, "value for %q after reopen", k)
	}
	_, err = db2.Get("b")
	require.ErrorIs(t, err, ErrKeyNotFound, "deleted key must stay gone after reopen")
}

func TestReplay_DeleteAfterMerge_StaysGone(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir, WithThresholdOf(minThreshold))
	require.NoError(t, err, "Open")

	want := seedForMerge(t, db)
	require.NoError(t, db.Merge(), "Merge")

	require.NoError(t, db.Delete("d"), "delete after merge")
	delete(want, "d")
	require.NoError(t, db.Close(), "Close before reopen")

	db2, err := Open(dir, WithThresholdOf(minThreshold))
	require.NoError(t, err, "reopen")
	t.Cleanup(func() { _ = db2.Close() })

	_, err = db2.Get("d")
	require.ErrorIs(t, err, ErrKeyNotFound, "key deleted after merge must stay gone")

	for k, v := range want {
		got, err := db2.Get(k)
		require.NoError(t, err, "surviving key %q readable after reopen", k)
		require.Equal(t, v, got, "value for %q after reopen", k)
	}
}

func sumImmutableDead(tc *tinycask) uint32 {
	var total uint32
	for id := range tc.segments {
		if id == tc.activeID {
			continue
		}
		total += tc.dead[id]
	}
	return total
}

func TestReplay_DeadAccounting(t *testing.T) {
	recSize := func(key string, val []byte) uint32 { return uint32(Header + len(key) + len(val)) }
	val := []byte("0123456789") // 10 bytes; record = Header + 1 + 10

	t.Run("all live keys report zero dead", func(t *testing.T) {
		dir := t.TempDir()
		db, err := Open(dir, WithThresholdOf(100))
		require.NoError(t, err)
		for _, k := range []string{"a", "b", "c", "d", "e", "f"} {
			require.NoError(t, db.Put(k, val))
		}
		require.NoError(t, db.Close())

		db2, err := Open(dir, WithThresholdOf(100))
		require.NoError(t, err)
		t.Cleanup(func() { _ = db2.Close() })
		tc := db2.(*tinycask)

		require.Greater(t, len(tc.segments), 1, "precondition: writes rotated into immutable segments")
		require.Equal(t, uint32(0), sumImmutableDead(tc), "no overwrites -> zero dead after reopen")
	})

	t.Run("superseded record counted dead in its own file", func(t *testing.T) {
		dir := t.TempDir()
		db, err := Open(dir, WithThresholdOf(60)) // one record per segment
		require.NoError(t, err)
		require.NoError(t, db.Put("a", val)) // a-v1 -> lands in an immutable file
		require.NoError(t, db.Put("b", val))
		require.NoError(t, db.Put("a", val)) // a-v2 supersedes a-v1
		require.NoError(t, db.Close())

		db2, err := Open(dir, WithThresholdOf(60))
		require.NoError(t, err)
		t.Cleanup(func() { _ = db2.Close() })
		tc := db2.(*tinycask)

		require.Equal(t, recSize("a", val), sumImmutableDead(tc),
			"exactly the superseded a-v1 record must be dead")
	})
}

func TestMerge_AllDead(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir, WithThresholdOf(minThreshold))
	require.NoError(t, err, "Open")
	t.Cleanup(func() { _ = db.Close() })
	tc := db.(*tinycask)

	keys := []string{"a", "b", "c"}
	for _, k := range keys {
		require.NoError(t, db.Put(k, taggedVal(k)))
	}
	for _, k := range keys {
		require.NoError(t, db.Delete(k))
	}
	require.NotEmpty(t, immutableSegs(t, dir, tc.activeID),
		"precondition: immutable segments exist to drop")

	require.NoError(t, db.Merge(), "Merge")

	for _, k := range keys {
		_, err := db.Get(k)
		require.ErrorIs(t, err, ErrKeyNotFound, "%q must stay gone", k)
	}
	require.Empty(t, mergeTemps(t, dir), "merge must leave no .merge temps")
}

func TestMerge_NoImmutables(t *testing.T) {
	db := newDB(t) // default threshold -> no rotation -> single active segment
	require.NoError(t, db.Put("a", []byte("v1")))
	require.NoError(t, db.Put("b", []byte("v2")))

	require.NoError(t, db.Merge(), "Merge with only an active segment must be a no-op")

	got, err := db.Get("a")
	require.NoError(t, err)
	require.Equal(t, []byte("v1"), got)
}

func TestMerge_Idempotent(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir, WithThresholdOf(minThreshold))
	require.NoError(t, err, "Open")
	t.Cleanup(func() { _ = db.Close() })

	want := seedForMerge(t, db)

	require.NoError(t, db.Merge(), "first merge")
	segs := countSegs(t, dir)

	require.NoError(t, db.Merge(), "second merge")
	require.Equal(t, segs, countSegs(t, dir), "re-merging stable data must not change segment count")

	for k, v := range want {
		got, err := db.Get(k)
		require.NoError(t, err, "Get %q after re-merge", k)
		require.Equal(t, v, got, "value for %q after re-merge", k)
	}
	require.Empty(t, mergeTemps(t, dir), "merge must leave no .merge temps")
}

func writeSeg(t *testing.T, dir, name string, recs ...[]byte) {
	t.Helper()
	var buf []byte
	for _, r := range recs {
		buf = append(buf, r...)
	}
	require.NoError(t, os.WriteFile(filepath.Join(dir, name), buf, 0o644))
}

func TestReplay_EpochTiebreak(t *testing.T) {
	dir := t.TempDir()
	writeSeg(t, dir, fmt.Sprintf(dataFilePrefix, 1), encode(100, PUT, []byte("k"), []byte("new")))
	writeSeg(t, dir, fmt.Sprintf(dataFilePrefix, 2), encode(50, PUT, []byte("k"), []byte("old")))

	db, err := Open(dir)
	require.NoError(t, err, "Open")
	t.Cleanup(func() { _ = db.Close() })

	got, err := db.Get("k")
	require.NoError(t, err, "Get k")
	require.Equal(t, []byte("new"), got, "higher epoch must win regardless of file id")
}

func TestReplay_StaleTombstoneIgnored(t *testing.T) {
	dir := t.TempDir()
	writeSeg(t, dir, fmt.Sprintf(dataFilePrefix, 1), encode(100, PUT, []byte("k"), []byte("live")))
	writeSeg(t, dir, fmt.Sprintf(dataFilePrefix, 2), encode(50, DELETE, []byte("k"), nil))

	db, err := Open(dir)
	require.NoError(t, err, "Open")
	t.Cleanup(func() { _ = db.Close() })

	got, err := db.Get("k")
	require.NoError(t, err, "stale older tombstone must not delete newer live key")
	require.Equal(t, []byte("live"), got)
}

func TestAutoMerge_BackgroundCompacts(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(
		dir,
		WithThresholdOf(minThreshold), // every big value rotates -> many immutables
		WithAutoMerge(true),
		WithMergeThreshold(minMergeThreshold+0.01), // trip on the slightest garbage
		WithMinSegments(minMinSegments),
		WithMergeCheckInterval(minMergeCheckMs), // poll as fast as allowed
	)
	require.NoError(t, err, "Open")
	t.Cleanup(func() { _ = db.Close() })

	want := seedForMerge(t, db) // overwrites a,c + deletes b => dead bytes + live survivors
	segsBefore := countSegs(t, dir)

	require.Eventually(t, func() bool {
		return countSegs(t, dir) < segsBefore && len(mergeTemps(t, dir)) == 0
	}, 5*time.Second, 5*time.Millisecond, "auto-merge must compact without manual Merge()")

	for k, v := range want {
		got, err := db.Get(k)
		require.NoError(t, err, "Get %q after auto-merge", k)
		require.Equal(t, v, got, "live value for %q must survive auto-merge", k)
	}
	_, err = db.Get("b")
	require.ErrorIs(t, err, ErrKeyNotFound, "deleted key must stay gone after auto-merge")
}

func requireNoAutoMerge(t *testing.T, dir string, segsBefore int) {
	t.Helper()
	require.Never(t, func() bool {
		return countSegs(t, dir) != segsBefore || len(mergeTemps(t, dir)) != 0
	}, 300*time.Millisecond, 5*time.Millisecond, "auto-merge must not fire")
}

func TestAutoMerge_SkipsBelowThreshold(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(
		dir,
		WithThresholdOf(minThreshold), // one record per segment
		WithAutoMerge(true),
		WithMergeThreshold(0.5), // need >=50% dead to compact
		WithMinSegments(minMinSegments),
		WithMergeCheckInterval(minMergeCheckMs),
	)
	require.NoError(t, err, "Open")
	t.Cleanup(func() { _ = db.Close() })

	for i := range 10 {
		require.NoError(t, db.Put(fmt.Sprintf("k%d", i), taggedVal(fmt.Sprintf("k%d", i))))
	}
	require.NoError(t, db.Put("k0", taggedVal("k0-v2"))) // ~1/10 immutable bytes now dead

	segsBefore := countSegs(t, dir)
	requireNoAutoMerge(t, dir, segsBefore)

	// Live data still intact and readable.
	got, err := db.Get("k0")
	require.NoError(t, err)
	require.Equal(t, taggedVal("k0-v2"), got)
}

func TestAutoMerge_SkipsTooFewSegments(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(
		dir,
		WithThresholdOf(minThreshold),
		WithAutoMerge(true),
		WithMergeThreshold(minMergeThreshold+0.01), // ratio gate trivially satisfied
		WithMinSegments(1000),                      // never reached in this test
		WithMergeCheckInterval(minMergeCheckMs),
	)
	require.NoError(t, err, "Open")
	t.Cleanup(func() { _ = db.Close() })

	want := seedForMerge(t, db)
	segsBefore := countSegs(t, dir)
	requireNoAutoMerge(t, dir, segsBefore)

	for k, v := range want {
		got, err := db.Get(k)
		require.NoError(t, err, "Get %q", k)
		require.Equal(t, v, got)
	}
}

func TestAutoMerge_CompactsAllDeadSegments(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(
		dir,
		WithThresholdOf(minThreshold),
		WithAutoMerge(true),
		WithMergeThreshold(0.5),
		WithMinSegments(minMinSegments),
		WithMergeCheckInterval(minMergeCheckMs),
	)
	require.NoError(t, err, "Open")
	t.Cleanup(func() { _ = db.Close() })

	keys := []string{"a", "b", "c"}
	for _, k := range keys {
		require.NoError(t, db.Put(k, taggedVal(k)))
	}
	for _, k := range keys {
		require.NoError(t, db.Delete(k))
	}
	segsBefore := countSegs(t, dir)

	require.Eventually(t, func() bool {
		return countSegs(t, dir) < segsBefore && len(mergeTemps(t, dir)) == 0
	}, 5*time.Second, 5*time.Millisecond, "auto-merge must reclaim fully-dead segments")

	for _, k := range keys {
		_, err := db.Get(k)
		require.ErrorIs(t, err, ErrKeyNotFound, "%q must stay gone", k)
	}
}

func TestGetDataAndHintFile(t *testing.T) {
	dir := t.TempDir()
	names := []string{
		"000000001.data",
		"000000001.hint",
		"000000002.data",
		"000000003.hint",
		"not-a-segment.txt",
	}
	for _, n := range names {
		require.NoError(t, os.WriteFile(filepath.Join(dir, n), nil, 0o644))
	}
	require.NoError(t, os.Mkdir(filepath.Join(dir, "subdir"), 0o755))

	entries, err := os.ReadDir(dir)
	require.NoError(t, err)

	dataFiles, hintFiles := getDataAndHintFiles(entries)

	// digits "000000001" seen first as .data, so its .hint is skipped.
	require.ElementsMatch(t, []string{"000000001.data", "000000002.data"}, dataFiles)
	require.ElementsMatch(t, []string{"000000001.hint", "000000003.hint"}, hintFiles)
}

func crashState(t *testing.T, dir string, truth map[string][]byte) {
	t.Helper()

	db, err := Open(dir, WithThresholdOf(minThreshold))
	require.NoError(t, err, "reopen from disk")
	defer func() { _ = db.Close() }()

	for k, want := range truth {
		got, err := db.Get(k)
		require.NoError(t, err, "recovered Get %q", k)
		require.Equal(t, want, got, "recovered value for %q", k)
	}

	// No extra/resurrected keys: recovered set must be exactly truth.
	seen := 0
	for k := range db.Keys() {
		seen++
		_, ok := truth[k]
		require.True(t, ok, "recovered unexpected key %q not in truth", k)
	}
	require.Equal(t, len(truth), seen, "recovered key count must match truth")
}

func TestCrash_ReopenAfterEachOp(t *testing.T) {
	dir := t.TempDir()

	db, err := Open(dir, WithThresholdOf(minThreshold))
	require.NoError(t, err, "initial Open")

	truth := map[string][]byte{}

	steps := []struct {
		name string
		do   func()
	}{
		{"put a", func() { v := taggedVal("a-v1"); require.NoError(t, db.Put("a", v)); truth["a"] = v }},
		{"put b", func() { v := taggedVal("b-v1"); require.NoError(t, db.Put("b", v)); truth["b"] = v }},
		{"put c", func() { v := taggedVal("c-v1"); require.NoError(t, db.Put("c", v)); truth["c"] = v }},
		{"put d", func() { v := taggedVal("d-v1"); require.NoError(t, db.Put("d", v)); truth["d"] = v }},
		{"put e", func() { v := taggedVal("e-v1"); require.NoError(t, db.Put("e", v)); truth["e"] = v }},
		{"overwrite a", func() { v := taggedVal("a-v2"); require.NoError(t, db.Put("a", v)); truth["a"] = v }},
		{"overwrite c", func() { v := taggedVal("c-v2"); require.NoError(t, db.Put("c", v)); truth["c"] = v }},
		{"delete b", func() { require.NoError(t, db.Delete("b")); delete(truth, "b") }},
		{"merge", func() { require.NoError(t, db.Merge()) }},
		{"put f after merge", func() { v := taggedVal("f-v1"); require.NoError(t, db.Put("f", v)); truth["f"] = v }},
		{"delete d after merge", func() { require.NoError(t, db.Delete("d")); delete(truth, "d") }},
		{"resurrect b", func() { v := taggedVal("b-v2"); require.NoError(t, db.Put("b", v)); truth["b"] = v }},
	}

	for _, s := range steps {
		s.do()

		// Simulate "we stopped here": drop the running DB and rebuild from disk.
		require.NoError(t, db.Close(), "Close after %q", s.name)
		crashState(t, dir, truth)

		db, err = Open(dir, WithThresholdOf(minThreshold))
		require.NoError(t, err, "reopen to continue after %q", s.name)
	}

	require.NoError(t, db.Close())
}

// installFault swaps tc's injectable file ops so the chosen op errors on its nth
// call. Instance-scoped: no global state, nothing to restore — the fault dies
// with the *tinycask.
func installFault(tc *tinycask, which string, nth int) {
	calls := 0
	trip := func() error {
		calls++
		if calls == nth {
			return fmt.Errorf("injected crash on %s call %d", which, nth)
		}
		return nil
	}
	switch which {
	case "rename":
		tc.rename = func(a, b string) error {
			if err := trip(); err != nil {
				return err
			}
			return os.Rename(a, b)
		}
	case "remove":
		tc.remove = func(p string) error {
			if err := trip(); err != nil {
				return err
			}
			return os.Remove(p)
		}
	}
}

func TestCrash_MergeFaultInjection_ReopenRecovers(t *testing.T) {
	points := []struct {
		which string
		nth   int
	}{
		{"rename", 1}, // before any file changes on disk
		{"rename", 2}, // slot-0 data swapped in, its hint not yet
		{"rename", 3}, // into the next reused slot
		{"remove", 1}, // all renames done; deleting the first obsolete .data
		{"remove", 2}, // deleting the first obsolete .hint
	}

	for _, p := range points {
		t.Run(fmt.Sprintf("%s_%d", p.which, p.nth), func(t *testing.T) {
			dir := t.TempDir()
			db, err := Open(dir, WithThresholdOf(minThreshold))
			require.NoError(t, err, "Open")

			truth := seedForMerge(t, db)
			require.GreaterOrEqual(t, len(immutableSegs(t, dir, db.(*tinycask).activeID)), 3,
				"precondition: several immutable segments to compact")

			installFault(db.(*tinycask), p.which, p.nth)
			err = db.Merge()
			require.Error(t, err, "injected fault must surface from Merge")
			require.Contains(t, err.Error(), "injected crash", "must be our fault, not a real one")

			// Simulate the crash: abandon the running DB, rebuild purely from disk.
			_ = db.Close() // best-effort

			crashState(t, dir, truth) // every acknowledged write survives

			db2, err := Open(dir, WithThresholdOf(minThreshold))
			require.NoError(t, err, "reopen after crash")
			_, err = db2.Get("b")
			require.ErrorIs(t, err, ErrKeyNotFound, "deleted key must stay gone after crash")
			require.NoError(t, db2.Close())
		})
	}
}

func TestCrash_MergeFaultInjection_InMemoryUsable(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir, WithThresholdOf(minThreshold))
	require.NoError(t, err, "Open")
	t.Cleanup(func() { _ = db.Close() })
	tc := db.(*tinycask)

	truth := seedForMerge(t, db)

	installFault(tc, "rename", 7)
	err = db.Merge()
	require.Error(t, err, "injected fault must surface")

	for k, want := range truth {
		got, err := db.Get(k)
		if tc.broken {
			require.ErrorIs(t, err, ErrCorrupted, "broken DB must reject uniformly")
			continue
		}
		require.NoError(t, err, "live key %q must stay readable after a failed merge", k)
		require.Equal(t, want, got, "value for %q", k)
	}
}

// Race regression for the interval-sync goroutine. With a tiny threshold every
// Put rotates the active segment (writes tc.segments + tc.activeID), while the
// 1ms ticker fsyncs the active segment. Before the fix the ticker read
// activeSegment() with no lock -> concurrent map read/write, a fatal race.
// Run under -race; must be clean.
func TestRace_IntervalSyncDuringRotation(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir, WithThresholdOf(128), WithSyncStrat(Strat{Kind: Interval, IntervalMs: 1}))
	require.NoError(t, err, "Open")

	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		val := make([]byte, 64) // header + key + 64 > 128 => rotate ~every Put
		for i := 0; ; i++ {
			select {
			case <-done:
				return
			default:
			}
			if err := db.Put(fmt.Sprintf("k%d", i), val); err != nil {
				t.Errorf("Put: %v", err)
				return
			}
		}
	}()

	time.Sleep(200 * time.Millisecond) // let the ticker and rotation interleave
	close(done)
	wg.Wait()
	require.NoError(t, db.Close(), "Close")
}

// Race regression for Fold vs Merge. Fold reads each value; Merge unmaps and
// closes the old segments those values live in. Before the fix Fold read values
// after releasing the lock, so a concurrent Merge could free the mmap mid-read
// (segfault) or race the segments map. A writer keeps producing dead bytes so
// every Merge has work. Run under -race; must be clean.
func TestRace_FoldDuringMerge(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir, WithThresholdOf(256))
	require.NoError(t, err, "Open")

	const nKeys = 200
	val := make([]byte, 32)
	for round := 0; round < 3; round++ { // seed many immutable segments
		for i := 0; i < nKeys; i++ {
			require.NoError(t, db.Put(fmt.Sprintf("k%d", i), val), "seed Put")
		}
	}

	done := make(chan struct{})
	var wg sync.WaitGroup
	stopped := func() bool {
		select {
		case <-done:
			return true
		default:
			return false
		}
	}

	wg.Add(3)
	go func() { // writer: keeps creating dead bytes to merge
		defer wg.Done()
		for i := 0; !stopped(); i++ {
			if err := db.Put(fmt.Sprintf("k%d", i%nKeys), val); err != nil {
				t.Errorf("Put: %v", err)
				return
			}
		}
	}()
	go func() { // merger: unmaps/closes old segments repeatedly
		defer wg.Done()
		for !stopped() {
			if err := db.Merge(); err != nil {
				t.Errorf("Merge: %v", err)
				return
			}
		}
	}()
	go func() { // folder: must never touch an unmapped/closed segment
		defer wg.Done()
		for !stopped() {
			if err := db.Fold(func(_ string, _ []byte) bool { return true }); err != nil {
				t.Errorf("Fold: %v", err)
				return
			}
		}
	}()

	time.Sleep(300 * time.Millisecond)
	close(done)
	wg.Wait()
	require.NoError(t, db.Close(), "Close")
}
