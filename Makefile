VERSION ?= 0.1.0
LDFLAGS := -s -w -X main.version=$(VERSION)
GO_PACKAGES := ./cmd/... ./internal/...

.PHONY: build check fmt lint test e2e fault bench web proto demo release macos clean

build: ## Build bin/mesh for this machine
	go build -trimpath -ldflags "$(LDFLAGS)" -o bin/ ./cmd/mesh

check: lint test

fmt:
	golangci-lint fmt ./...

lint:
	golangci-lint run --allow-parallel-runners ./...

test:
	go test -race $(GO_PACKAGES)

demo: ## Three nodes and the sample services on this machine
	./scripts/demo.sh

e2e: ## End-to-end tests with real node processes
	go test -tags e2e -parallel 64 -timeout 30m ./test/e2e

# Parent tests hold a cluster while their subtests wait for a free test slot, so
# the end-to-end tests need more slots than cores.
fault: ## 100 randomized fault runs, and 100 with agent tasks
	FAULT_RUNS=100 FAULT_SUMMARY=$(CURDIR)/results/faults.json \
	TASK_FAULT_RUNS=100 TASK_FAULT_SUMMARY=$(CURDIR)/results/task-faults.json \
	go test -tags e2e -parallel 64 -timeout 120m ./test/fault

bench: ## Measure and write docs/RESULTS.md
	go run ./test/bench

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

macos: ## Build dist/mesh-macos.zip with the example services
	LDFLAGS="$(LDFLAGS)" scripts/macos-package.sh

clean:
	rm -rf bin dist
