.PHONY: run test test-race cover fuzz fuzz-decode fuzz-all

run:
	go run .

test:
	go test -v ./...

test-race:
	go test -race ./...

cover:
	go test -cover -coverprofile=coverage.out ./...
	go tool cover -func=coverage.out

fuzz:
	go test -fuzz=FuzzRoundTrip -fuzztime=30s .

fuzz-decode:
	go test -fuzz=FuzzDecodeNeverPanics -fuzztime=30s .

fuzz-all: fuzz fuzz-decode
