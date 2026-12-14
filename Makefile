.PHONY: build test smoke

build:
	go build -o bin/cloudbench ./cmd/cloudbench

test:
	go vet ./...
	go test -race ./...

smoke: build
	bash scripts/smoke.sh
