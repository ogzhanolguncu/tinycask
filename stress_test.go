package main

import (
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

func openAt(t *testing.T, dir string, opts ...Option) *tinycask {
	t.Helper()
	db, err := Open(dir, opts...)
	require.NoError(t, err, "Open")
	t.Cleanup(func() { _ = db.Close() })
	return db.(*tinycask)
}

func TestConcurrent_HammerWithMerge(t *testing.T) {
	dir := t.TempDir()
	db := openAt(
		t, dir,
		WithThresholdOf(4<<10), // tiny segments -> lots of rotation
		WithAutoMerge(true),
		WithMinSegments(2),
		WithMergeThreshold(0.1), // merge eagerly
		WithMergeCheckInterval(1),
	)

	const (
		writers   = 8
		opsPerKey = 400
		keysEach  = 4
	)

	var mu sync.Mutex
	want := map[string][]byte{}

	var wg sync.WaitGroup
	for w := range writers {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(w) + 1))
			for i := range opsPerKey {
				key := fmt.Sprintf("w%d-k%d", w, rng.Intn(keysEach))
				switch rng.Intn(3) {
				case 0, 1: // bias toward Put
					val := fmt.Appendf(nil, "v%d-%d", w, i)
					require.NoError(t, db.Put(key, val))
					mu.Lock()
					want[key] = val
					mu.Unlock()
				case 2:
					require.NoError(t, db.Delete(key))
					mu.Lock()
					want[key] = nil
					mu.Unlock()
				}
				// Concurrent reader on our own key; must never error unexpectedly.
				if _, err := db.Get(key); err != nil && err != ErrKeyNotFound {
					t.Errorf("Get(%q): unexpected error %v", key, err)
				}
			}
		}(w)
	}
	wg.Wait()

	assertState(t, db, want)

	require.NoError(t, db.Close())
	db2 := openAt(t, dir)
	assertState(t, db2, want)
}

func TestModel_RandomOpsVsMap(t *testing.T) {
	dir := t.TempDir()
	db := openAt(t, dir, WithThresholdOf(2<<10))

	oracle := map[string][]byte{}
	rng := rand.New(rand.NewSource(42))

	const ops = 5000
	const keyspace = 30

	for i := range ops {
		key := fmt.Sprintf("k%d", rng.Intn(keyspace))
		switch rng.Intn(10) {
		case 0, 1, 2, 3, 4, 5: // Put (60%)
			val := fmt.Appendf(nil, "val-%d-%d", i, rng.Intn(1<<16))
			require.NoError(t, db.Put(key, val))
			oracle[key] = val
		case 6, 7: // Delete (20%)
			require.NoError(t, db.Delete(key))
			delete(oracle, key)
		case 8: // Merge (10%)
			require.NoError(t, db.Merge())
		case 9: // Get already covered below; use slot to reopen mid-stream (10%)
			require.NoError(t, db.Close())
			db = openAt(t, dir, WithThresholdOf(2<<10))
		}

		// Spot-check the touched key every op.
		got, err := db.Get(key)
		if want, ok := oracle[key]; ok {
			require.NoErrorf(t, err, "op %d: Get(%q)", i, key)
			require.Equalf(t, want, got, "op %d: Get(%q) value", i, key)
		} else {
			require.ErrorIsf(t, err, ErrKeyNotFound, "op %d: Get(%q) should be missing", i, key)
		}
	}

	assertMapState(t, db, oracle)

	require.NoError(t, db.Close())
	db = openAt(t, dir, WithThresholdOf(2<<10))
	assertMapState(t, db, oracle)
}

func assertState(t *testing.T, db *tinycask, want map[string][]byte) {
	t.Helper()
	for key, val := range want {
		got, err := db.Get(key)
		if val == nil {
			require.ErrorIsf(t, err, ErrKeyNotFound, "key %q should be deleted", key)
			continue
		}
		require.NoErrorf(t, err, "Get(%q)", key)
		require.Equalf(t, val, got, "value for %q", key)
	}
}

func assertMapState(t *testing.T, db *tinycask, oracle map[string][]byte) {
	t.Helper()
	var got []string
	for k := range db.Keys() {
		got = append(got, k)
	}
	var wantKeys []string
	for k := range oracle {
		wantKeys = append(wantKeys, k)
	}
	sort.Strings(got)
	sort.Strings(wantKeys)
	require.Equal(t, wantKeys, got, "key set mismatch")

	for key, val := range oracle {
		v, err := db.Get(key)
		require.NoErrorf(t, err, "Get(%q)", key)
		require.Equalf(t, val, v, "value for %q", key)
	}
}
