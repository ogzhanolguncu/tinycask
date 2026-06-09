package main

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

// newDB returns a fresh store backed by an isolated temp file. It returns the
// concrete *tinycask for the few tests that need white-box access (broken, dir).
func newDB(t *testing.T) *tinycask {
	t.Helper()
	path := filepath.Join(t.TempDir(), "test.data")
	db, err := Open(path)
	require.NoError(t, err, "Open")
	t.Cleanup(func() { _ = db.Close() })
	return db.(*tinycask)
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

// Corrupting the on-disk record must surface as a checksum failure on Get,
// not silent bad data.
func TestGet_CorruptedRecord(t *testing.T) {
	db := newDB(t)
	require.NoError(t, db.Put("k", []byte("value")))

	// Flip the last byte (inside the value region) via a separate fd so the
	// keydir still points at the now-corrupt record.
	info, err := os.Stat(db.dir)
	require.NoError(t, err)
	last := info.Size() - 1

	fd, err := os.OpenFile(db.dir, os.O_RDWR, 0o644)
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
