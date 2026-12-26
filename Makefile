# RL Probe Makefile

.PHONY: all build test clean run

BINARY_NAME=rl-probe

all: swagger test build

swagger:
	@echo "Generating Swagger Docs..."
	swag init -g cmd/rl-probe/main.go

build:
	@echo "Building $(BINARY_NAME)..."
	go build -o bin/$(BINARY_NAME) cmd/rl-probe/main.go

test:
	@echo "Running tests..."
	go test -v ./...

run: build
	@echo "Running $(BINARY_NAME)..."
	./bin/$(BINARY_NAME) config validate --file testdata/config.yaml

clean:
	@echo "Cleaning up..."
	rm -rf bin/
	rm -rf docs/
