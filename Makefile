.PHONY: run test test-race build vet clean

run:
	go run .

test:
	go test -v ./...

test-race:
	go test -race -v ./...

build:
	go build -o bin/mini_raft .

vet:
	go vet ./...

clean:
	rm -rf bin
