.PHONY: all proto protoc build server client clean test help

# Default target
all: proto build

# Protocol buffer compiler
PROTOC := protoc
PROTOC_GEN_GO := protoc-gen-go
PROTOC_GEN_GO_GRPC := protoc-gen-go-grpc

# Directories
PROTO_DIR := proto
PROTO_OUT := proto
SERVER_DIR := server
CLIENT_DIR := client

# Proto files
PROTO_FILES := $(wildcard $(PROTO_DIR)/*.proto)

# Go files
GO_FILES := $(shell find . -name '*.go' -not -path './vendor/*')

help:
	@echo "Available targets:"
	@echo "  make proto     - Generate Go code from .proto files"
	@echo "  make build     - Build server and client binaries"
	@echo "  make server    - Build only the server binary"
	@echo "  make client    - Build only the client binary"
	@echo "  make clean     - Remove generated files and binaries"
	@echo "  make test      - Run tests"
	@echo "  make all       - Run proto generation and build (default)"

# Generate Go code from proto files
proto protoc: $(PROTO_FILES)
	@echo "Generating Go code from proto files..."
	@which $(PROTOC) > /dev/null || (echo "Error: protoc not found. Please install Protocol Buffers compiler." && exit 1)
	@which $(PROTOC_GEN_GO) > /dev/null || (echo "Error: protoc-gen-go not found. Run: go install google.golang.org/protobuf/cmd/protoc-gen-go@latest" && exit 1)
	@which $(PROTOC_GEN_GO_GRPC) > /dev/null || (echo "Error: protoc-gen-go-grpc not found. Run: go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest" && exit 1)
	$(PROTOC) --go_out=. --go_opt=paths=source_relative \
		--go-grpc_out=. --go-grpc_opt=paths=source_relative \
		$(PROTO_FILES)
	@echo "Proto generation complete!"

# Build server and client
build: proto server client

# Build server binary
server: proto
	@echo "Building server..."
	@go build -o bin/server ./$(SERVER_DIR)
	@echo "Server binary created: bin/server"

# Build client binary
client: proto
	@echo "Building client..."
	@go build -o bin/client ./$(CLIENT_DIR)
	@echo "Client binary created: bin/client"

# Clean generated files and binaries
clean:
	@echo "Cleaning..."
	@rm -rf bin/
	@find $(PROTO_DIR) -name '*.pb.go' -delete
	@find $(PROTO_DIR) -name '*_grpc.pb.go' -delete
	@echo "Clean complete!"

# Run tests
test: proto
	@echo "Running tests..."
	@go test ./...

# Install dependencies
deps:
	@echo "Installing dependencies..."
	@go mod download
	@go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
	@go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest
	@echo "Dependencies installed!"

