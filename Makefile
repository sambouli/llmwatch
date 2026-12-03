# llmwatch: build, test, run.
# `test` is the whole suite: Go unit + HTTP handler tests, and the dashboard
# logic tests run through node (embedded in the Go suite too, so CI by
# convention only needs `go test`).

BIN     := llmwatch
GOFMT   := /usr/local/go/bin/gofmt

.PHONY: build test test-go test-js vet fmt cover run

build:
	go build -o $(BIN) ./

test: test-go

test-go:
	go test ./...

test-js:
	node dashboard.test.js

vet:
	go vet ./...

fmt:
	$(GOFMT) -w *.go

cover:
	go test ./... -cover

run: build
	$(BIN) -config config.yaml
