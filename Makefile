VERSION ?= 0.1.0
LDFLAGS := -s -w -X main.version=$(VERSION)
GO_PACKAGES := ./cmd/... ./internal/...

.PHONY: build check fmt lint test web proto release clean

build: ## Build bin/mesh for this machine
	go build -trimpath -ldflags "$(LDFLAGS)" -o bin/ ./cmd/mesh

check: lint test

fmt:
	golangci-lint fmt ./...

lint:
	golangci-lint run --allow-parallel-runners ./...

test:
	go test -race $(GO_PACKAGES)

web: ## Rebuild the dashboard embedded in the binary
	cd web && npm ci && npm run check && npm run build

proto: ## Regenerate internal/gen
	buf lint
	buf generate

release: ## Cross-compile for macOS, Windows and Linux
	GOOS=darwin GOARCH=arm64 go build -trimpath -ldflags "$(LDFLAGS)" -o dist/mesh-darwin-arm64 ./cmd/mesh
	GOOS=darwin GOARCH=amd64 go build -trimpath -ldflags "$(LDFLAGS)" -o dist/mesh-darwin-amd64 ./cmd/mesh
	GOOS=windows GOARCH=amd64 go build -trimpath -ldflags "$(LDFLAGS)" -o dist/mesh-windows-amd64.exe ./cmd/mesh
	GOOS=linux GOARCH=amd64 go build -trimpath -ldflags "$(LDFLAGS)" -o dist/mesh-linux-amd64 ./cmd/mesh

clean:
	rm -rf bin dist
