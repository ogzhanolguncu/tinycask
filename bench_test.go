package main

import (
	"fmt"
	"sync/atomic"
	"testing"
)

// BenchmarkReadPath is the A/B that answers "what did mmap buy us?". It grabs a
// real immutable, mmapped segment plus one of its keydir entries, then calls
// readValFrom twice on the exact same record:
//
//   - mmap:  readValFrom(f, seg.mmap, e) — slice the page-cache-backed mapping,
//     decode, and copy out. No syscall on a warm page.
//   - pread: readValFrom(f, nil, e)      — the pre-mmap path: make([]byte) +
//     ReadAt (pread(2)) + decode.
//
// Same file, same offset, same decode/copy work — the only difference is the
// read mechanism, so the delta is the mmap win in isolation. Run:
//
//	go test -bench=BenchmarkReadPath -benchmem
func BenchmarkReadPath(b *testing.B) {
	dir := b.TempDir()

	const n = 5000
	val := make([]byte, 128)
	db, err := Open(dir, WithThresholdOf(4<<10)) // force rotation -> immutable segs
	if err != nil {
		b.Fatal(err)
	}
	keys := make([]string, n)
	for i := range n {
		keys[i] = fmt.Sprintf("key-%06d", i)
		if err := db.Put(keys[i], val); err != nil {
			b.Fatal(err)
		}
	}
	_ = db.Close()

	db2, err := Open(dir, WithThresholdOf(4<<10))
	if err != nil {
		b.Fatal(err)
	}
	defer db2.Close()

	tc := db2.(*tinycask)

	// Find a key living in a mmapped (non-active) segment.
	var e Entry
	var seg *Segment
	tc.mu.RLock()
	for _, k := range keys {
		ent, ok := tc.keydir[k]
		if !ok {
			continue
		}
		s := tc.segments[ent.FileID]
		if s != nil && len(s.mmap) > 0 {
			e, seg = ent, s
			break
		}
	}
	tc.mu.RUnlock()
	if seg == nil {
		b.Fatal("no mmapped segment found")
	}

	b.Run("mmap", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := readValFrom(seg.f, seg.mmap, e); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("pread", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := readValFrom(seg.f, nil, e); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// BenchmarkGet measures read latency on immutable segments (the mmap path).
// A small threshold forces rotation so most keys live in non-active segments;
// reopening maps those segments, so Get hits mmap rather than pread.
func BenchmarkGet(b *testing.B) {
	dir := b.TempDir()

	const n = 5000
	db, err := Open(dir, WithThresholdOf(4<<10)) // 4 KiB -> lots of rotation
	if err != nil {
		b.Fatal(err)
	}
	val := make([]byte, 128)
	keys := make([]string, n)
	for i := range n {
		keys[i] = fmt.Sprintf("key-%06d", i)
		if err := db.Put(keys[i], val); err != nil {
			b.Fatal(err)
		}
	}
	_ = db.Close()

	// Reopen: immutable segments now mmapped.
	db2, err := Open(dir, WithThresholdOf(4<<10))
	if err != nil {
		b.Fatal(err)
	}
	defer db2.Close()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := db2.Get(keys[i%n]); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkParallel is the workload the "lock-free keydir" question is actually
// about. Single-threaded BenchmarkGet can never show lock cost — this drives
// Get/Put concurrently across GOMAXPROCS goroutines so tc.mu contention shows up
// in ns/op.
//
// Two axes:
//   - mix: read ratio, from read-only baseline to 50/50. Writes take the
//     exclusive Lock; every writer blocks every reader for the duration Put
//     holds tc.mu.
//   - sync: None isolates the pure lock+map+mmap contention (the real
//     keydir-concurrency question). OSync layers on the fsync-under-lock cost
//     (tinycask.go:544) — that's the ms-scale window where a writer starves all
//     readers, and the thing a lock-free keydir would/wouldn't fix.
//
// Compare within a sync strategy: read-only vs write-50pct tells you how much
// the writer lock degrades reads. If read-only and write-heavy are close under
// None, the keydir lock is not your bottleneck.
//
//	go test -bench=BenchmarkParallel -benchmem -cpu=1,4,8
func BenchmarkParallel(b *testing.B) {
	const n = 5000
	val := make([]byte, 128)

	strats := []struct {
		name string
		opt  Option
	}{
		{"sync-none", WithSyncStrat(Strat{Kind: None})},
		{"sync-osync", WithSyncStrat(Strat{Kind: OSync})},
	}
	// writeEvery: 1 write per this many ops (0 = read-only baseline).
	mixes := []struct {
		name       string
		writeEvery int
	}{
		{"read-only", 0},
		{"write-1pct", 100},
		{"write-10pct", 10},
		{"write-50pct", 2},
	}

	for _, s := range strats {
		for _, m := range mixes {
			b.Run(s.name+"/"+m.name, func(b *testing.B) {
				dir := b.TempDir()
				// 64 KiB threshold: writers rotate segments occasionally (realistic)
				// without exploding disk over a long -benchtime run.
				const thresh = 64 << 10

				// Populate under None so setup pays zero fsyncs, then reopen under
				// the measured strategy — otherwise OSync setup does n fsyncs per
				// sub-bench and dwarfs the measurement.
				keys := make([]string, n)
				pop, err := Open(dir, WithThresholdOf(thresh), WithSyncStrat(Strat{Kind: None}))
				if err != nil {
					b.Fatal(err)
				}
				for i := range n {
					keys[i] = fmt.Sprintf("key-%06d", i)
					if err := pop.Put(keys[i], val); err != nil {
						b.Fatal(err)
					}
				}
				if err := pop.Close(); err != nil {
					b.Fatal(err)
				}

				db, err := Open(dir, WithThresholdOf(thresh), s.opt)
				if err != nil {
					b.Fatal(err)
				}
				defer db.Close()

				var gid atomic.Int64
				b.ReportAllocs()
				b.ResetTimer()
				b.RunParallel(func(pb *testing.PB) {
					// Each goroutine walks its own slice of the keyspace so they
					// don't hammer one hot map entry in lockstep. A local counter
					// (not math/rand, whose global lock would dominate) decides
					// read vs write.
					i := int(gid.Add(1)) * (n / 8)
					for pb.Next() {
						k := keys[i%n]
						if m.writeEvery > 0 && i%m.writeEvery == 0 {
							if err := db.Put(k, val); err != nil {
								b.Error(err)
								return
							}
						} else {
							if _, err := db.Get(k); err != nil {
								b.Error(err)
								return
							}
						}
						i++
					}
				})
			})
		}
	}
}
