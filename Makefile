###
# Params.
###

PROJECT_NAME := "ebi"
BIN_NAME := $(PROJECT_NAME)
BIN_DIR := bin
BIN_PATH := $(BIN_DIR)/$(BIN_NAME)

HAS_GODOC := $(shell command -v godoc;)

GOLANGCI_VERSION := v2.12.2
CI_TARGETS := verify build vet lint test coverage

default: ci

###
# Entries.
###

build:
	go build ./...

build-dev:
	@go build -gcflags="all=-N -l" -o $(BIN_PATH) && echo "Build OK"

ci: $(CI_TARGETS)

verify:
	go mod verify
	go mod tidy -diff

vet:
	go vet ./...

doc:
ifndef HAS_GODOC
	@echo "Could not find godoc, installing it"
	@go install golang.org/x/tools/cmd/godoc@latest
endif
	@echo "Open localhost:6060/pkg/github.com/thalesfsp/$(PROJECT_NAME)/ in your browser\n"
	@godoc -http :6060

lint:
	go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_VERSION) run -c .golangci.yml --timeout 10m ./...

graphify:
	@graphify extract . --code-only && graphify cluster-only . --no-label && echo "Graphify OK"

test:
	VENDOR_ENVIRONMENT=testing go test -timeout 2m -v -race -cover -coverprofile=coverage.out ./...

coverage: test
	go tool cover -func=coverage.out

.PHONY: default ci build-dev doc graphify $(CI_TARGETS)
