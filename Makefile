.PHONY: run test fuzz fuzz-decode

run:
	go run .

test:
	go test -v ./...

fuzz:
	go test -fuzz=FuzzRoundTrip -fuzztime=30s .

fuzz-decode:
	go test -fuzz=FuzzDecodeNeverPanics -fuzztime=30s .

fuzz-all: fuzz fuzz-decode
