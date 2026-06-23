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
	log.Println("MERGING")

	tc.Merge()
	log.Println()
	for k := range tc.Keys() {
		log.Print(k)
	}
}
