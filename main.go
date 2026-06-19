package main

import (
	"log"
)

func main() {
	tc, err := Open("data", WithThresholdOf(2<<20))
	if err != nil {
		log.Fatal(err)
	}

	for k := range tc.Keys() {
		log.Print(k)
	}

	// val1 := make([]byte, 1<<20)
	// val2 := make([]byte, 1<<20)
	//
	// key1 := "hohoho"
	// key2 := "heheh"
	//
	// tc.Put(key1, val1)
	// tc.Put(key2, val2)
}
