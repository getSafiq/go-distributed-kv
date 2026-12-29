.PHONY: build test lint fmt clean

build:
	go build -o bin/kvnode ./cmd/kvnode
	go build -o bin/kvctl ./cmd/kvctl

test:
	go test -race -v -cover ./...

lint:
	@test -z "$$(gofmt -l .)" || (echo "Run gofmt -s -w ." && exit 1)
	go vet ./...

fmt:
	gofmt -s -w .

clean:
	rm -rf bin/ data/ coverage.out
