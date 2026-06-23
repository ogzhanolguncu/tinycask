package main

import (
	"fmt"
	"log"
	"os"
	"path/filepath"
)

func main() {
	const dir = "data"
	if err := os.RemoveAll(dir); err != nil {
		log.Fatal(err)
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		log.Fatal(err)
	}

	tc, err := Open(dir, WithThresholdOf(70))
	if err != nil {
		log.Fatal(err)
	}

	for i := range 5 {
		val := fmt.Sprintf("hot-v%d", i)
		if err := tc.Put("hot", []byte(val)); err != nil {
			log.Fatal(err)
		}
	}

	fmt.Println("=== BEFORE merge ===")
	lsDir(dir)

	if err := tc.Merge(); err != nil {
		log.Fatal(err)
	}

	fmt.Println("\n=== AFTER merge ===")
	lsDir(dir)

	got, err := tc.Get("hot")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("\nGet(\"hot\") = %q\n", got)

	if err := tc.Close(); err != nil {
		log.Fatal(err)
	}
}

func lsDir(dir string) {
	ents, err := os.ReadDir(dir)
	if err != nil {
		log.Fatal(err)
	}
	for _, e := range ents {
		info, _ := e.Info()
		fmt.Printf("  %-18s %d bytes\n", filepath.Base(e.Name()), info.Size())
	}
}
