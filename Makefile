.PHONY: run sink test test-race vet build fmt tidy

run:
	go run ./cmd/relay -db relay.db

sink:
	go run ./cmd/webhook-sink

test:
	go test ./... -count=1

test-race:
	go test -race ./... -count=1

vet:
	go vet ./...

build:
	mkdir -p bin
	go build -o bin/relay ./cmd/relay
	go build -o bin/webhook-sink ./cmd/webhook-sink

fmt:
	gofmt -w .

tidy:
	go mod tidy
