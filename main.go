package main

import (
	"fmt"
	"log"
	"os"
)

func main() {
	const dir = "data"
	must(os.RemoveAll(dir))
	must(os.MkdirAll(dir, 0o755))

	tc, err := Open(dir, WithThresholdOf(40))
	must(err)

	keys := []string{"a", "b", "c", "d", "e"}

	for _, k := range keys {
		put(tc, k, k+"-v1")
	}
	put(tc, "a", "a-v2")
	put(tc, "c", "c-v2")
	del(tc, "b")

	report("BEFORE merge", dir, tc, keys)
	must(tc.Merge())
	report("AFTER merge", dir, tc, keys)
	must(tc.Close())

	tc2, err := Open(dir, WithThresholdOf(40))
	must(err)
	report("AFTER reopen", dir, tc2, keys)
	must(tc2.Close())
}

func report(title, dir string, tc Tinycask, keys []string) {
	fmt.Printf("\n=== %s ===\n", title)
	ents, err := os.ReadDir(dir)
	must(err)
	for _, e := range ents {
		info, _ := e.Info()
		fmt.Printf("  %-20s %d bytes\n", e.Name(), info.Size())
	}
	for _, k := range keys {
		switch v, err := tc.Get(k); {
		case err == ErrKeyNotFound:
			fmt.Printf("  %s = <deleted>\n", k)
		case err != nil:
			log.Fatalf("get %q: %v", k, err)
		default:
			fmt.Printf("  %s = %q\n", k, v)
		}
	}
}

func put(tc Tinycask, key, val string) { must(tc.Put(key, []byte(val))) }
func del(tc Tinycask, key string)      { must(tc.Delete(key)) }

func must(err error) {
	if err != nil {
		log.Fatal(err)
	}
}
