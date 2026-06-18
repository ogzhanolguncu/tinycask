package main

import (
	"log"
)

func main() {
	tc, _ := Open("data")
	for k := range tc.Keys() {
		log.Print(k)
	}
	test, _ := generateNextSegFileName("data")
	log.Print(test)
}
