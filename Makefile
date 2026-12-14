.PHONY: build test vet bench eval
build:
	CGO_ENABLED=1 go build -trimpath -ldflags "-s -w" -o bin/tickflow ./cmd/tickflow
test:
	go test -race ./...
vet:
	go vet ./...
	test -z "$$(gofmt -l .)"
bench: build
	./bin/tickflow bench
	go test -run x -bench Decode ./internal/tick
eval: build
	./bin/tickflow eval
