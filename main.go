package main

import (
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"
)

func main() {
	const dir = "data"
	if err := os.RemoveAll(dir); err != nil {
		log.Fatal(err)
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		log.Fatal(err)
	}

	// Tiny threshold so every write rotates onto its own segment — makes the
	// stale copies merge has to reclaim visible on disk.
	tc, err := Open(dir, WithThresholdOf(40))
	if err != nil {
		log.Fatal(err)
	}

	// Seed: a..e, then overwrite a and c, then delete b. Old segments now hold
	// stale copies of a/c and a tombstone for b — all dead weight for merge.
	for _, k := range []string{"a", "b", "c", "d", "e"} {
		put(tc, k, k+"-v1")
	}
	put(tc, "a", "a-v2")
	put(tc, "c", "c-v2")
	del(tc, "b")

	fmt.Println("=== BEFORE merge ===")
	lsDir(dir)
	dumpLive(tc, "a", "b", "c", "d", "e")

	if err := tc.Merge(); err != nil {
		log.Fatal(err)
	}

	fmt.Println("\n=== AFTER merge ===")
	lsDir(dir)
	dumpLive(tc, "a", "b", "c", "d", "e")

	if err := tc.Close(); err != nil {
		log.Fatal(err)
	}

	// Reopen from disk: proves the merged segment + hint are durable and replay
	// reconstructs the same state (epoch tiebreak handles any leftovers).
	fmt.Println("\n=== AFTER reopen ===")
	tc2, err := Open(dir, WithThresholdOf(40))
	if err != nil {
		log.Fatal(err)
	}
	lsDir(dir)
	dumpLive(tc2, "a", "b", "c", "d", "e")

	if err := tc2.Close(); err != nil {
		log.Fatal(err)
	}
}

func put(tc Tinycask, key, val string) {
	if err := tc.Put(key, []byte(val)); err != nil {
		log.Fatalf("put %q: %v", key, err)
	}
}

func del(tc Tinycask, key string) {
	if err := tc.Delete(key); err != nil {
		log.Fatalf("delete %q: %v", key, err)
	}
}

// dumpLive prints Get for each key — ErrKeyNotFound shows as <deleted>.
func dumpLive(tc Tinycask, keys ...string) {
	for _, k := range keys {
		got, err := tc.Get(k)
		switch {
		case err == ErrKeyNotFound:
			fmt.Printf("  %s = <deleted>\n", k)
		case err != nil:
			log.Fatalf("get %q: %v", k, err)
		default:
			fmt.Printf("  %s = %q\n", k, got)
		}
	}
}

func lsDir(dir string) {
	ents, err := os.ReadDir(dir)
	if err != nil {
		log.Fatal(err)
	}
	names := make([]string, 0, len(ents))
	sizes := make(map[string]int64, len(ents))
	for _, e := range ents {
		info, _ := e.Info()
		names = append(names, e.Name())
		sizes[e.Name()] = info.Size()
	}
	sort.Strings(names)
	for _, n := range names {
		fmt.Printf("  %-20s %d bytes\n", filepath.Base(n), sizes[n])
	}
}
