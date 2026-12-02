BINARY := notimux
PKG      := ./cmd/notimux
VERSION  ?= dev

.PHONY: build test vet fmt fmt-check lint ci clean

build:
	go build -ldflags "-X main.version=$(VERSION)" -o $(BINARY) $(PKG)

test:
	go test ./...

vet:
	go vet ./...

fmt:
	gofmt -w .

fmt-check:
	@out=$$(gofmt -l .); \
	if [ -n "$$out" ]; then \
		echo "gofmt needed on:"; echo "$$out"; exit 1; \
	fi

# golangci-lint when installed; go vet as the floor.
lint:
	@if command -v golangci-lint >/dev/null 2>&1; then \
		golangci-lint run; \
	else \
		go vet ./...; \
	fi

# What CI runs.
ci: fmt-check vet test

clean:
	rm -f $(BINARY)
