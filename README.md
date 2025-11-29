# gRPC Bidirectional Streaming Project

A comprehensive gRPC-based communication system with bidirectional streaming, JWT authentication, health checking, and keepalive support.

## Features

- **Bidirectional Streaming**: Full-duplex communication between client and server
- **JWT Authentication**: Secure token-based authentication for stream establishment
- **Health Checking**: gRPC health check service integration
- **Keepalive**: Configurable keepalive settings for long-lived connections
- **Stream Management**: Server-side tracking and management of active client streams
- **Two Workflows**:
  1. **Client-to-Server Upload**: Clients send data chunks and receive immediate upload results
  2. **Server-to-Client Broadcast**: Server broadcasts data to all connected clients with delivery confirmations

## Project Structure

```
test-grpc/
├── proto/
│   └── service.proto          # Protocol buffer definitions
├── server/
│   └── main.go                # gRPC server implementation
├── client/
│   └── main.go                # gRPC client implementation
├── internal/
│   ├── auth/
│   │   └── jwt.go             # JWT token generation and validation
│   └── stream/
│       └── manager.go         # Stream state management
├── Makefile                   # Build automation
├── go.mod                     # Go module dependencies
└── README.md                  # This file
```

## Prerequisites

- Go 1.21 or later
- Protocol Buffers compiler (`protoc`)
- Go plugins for protoc:
  - `protoc-gen-go`
  - `protoc-gen-go-grpc`

## Installation

1. **Install Protocol Buffers compiler**:
   ```bash
   # macOS
   brew install protobuf
   
   # Linux
   sudo apt-get install protobuf-compiler
   ```

2. **Install Go plugins**:
   ```bash
   go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
   go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest
   ```

3. **Install dependencies**:
   ```bash
   make deps
   # or
   go mod download
   ```

## Building

### Build Everything
```bash
make all
```

This will:
1. Generate Go code from `.proto` files
2. Build both server and client binaries

### Build Individual Components
```bash
# Generate proto files only
make proto

# Build server only
make server

# Build client only
make client
```

Binaries will be created in the `bin/` directory:
- `bin/server` - gRPC server
- `bin/client` - gRPC client

## Usage

### Start the Server

```bash
# Default port (50051)
./bin/server

# Custom port
./bin/server -port 8080
```

The server will:
- Listen on the specified port (default: 50051)
- Enable gRPC keepalive (ping every 5s, timeout 1s)
- Start health check service
- Begin broadcasting data chunks every 10 seconds to all connected clients

### Run the Client

```bash
# Default settings (localhost:50051, client-id: client-1)
./bin/client

# Custom server address and client ID
./bin/client -addr localhost:50051 -client-id my-client-123
```

The client will:
- Generate a JWT token with the specified client ID
- Connect to the server with keepalive enabled
- Perform health check before and after connection
- Establish bidirectional stream with JWT authentication
- Send upload chunks every 5 seconds
- Receive and confirm server broadcasts

### Run Multiple Clients

You can run multiple clients simultaneously with different client IDs:

```bash
# Terminal 1
./bin/client -client-id client-1

# Terminal 2
./bin/client -client-id client-2

# Terminal 3
./bin/client -client-id client-3
```

All clients will receive server broadcasts independently.

## Configuration

### Server Keepalive Settings

The server is configured with the following keepalive parameters:
- **MinTime**: 5 seconds (minimum time between pings)
- **MaxConnectionIdle**: 15 seconds
- **MaxConnectionAge**: 30 seconds
- **Time**: 5 seconds (ping interval)
- **Timeout**: 1 second (ping ack timeout)

### Client Keepalive Settings

The client matches server settings:
- **Time**: 5 seconds (ping interval)
- **Timeout**: 1 second (ping ack timeout)
- **PermitWithoutStream**: true

### JWT Configuration

JWT tokens are generated with:
- **Expiration**: 60 minutes (configurable in client code)
- **Algorithm**: HS256
- **Secret**: Defined in `internal/auth/jwt.go` (change in production!)

**⚠️ Security Note**: In production, use environment variables or secure key management for the JWT secret.

## Protocol Details

### Bidirectional Streaming Service

The `StreamService.BidirectionalStream` RPC handles two types of messages:

#### Client-to-Server Messages (StreamRequest)
1. **UploadChunk**: Data chunk sent from client
   - Server responds with `UploadResult` immediately

2. **DeliveryResult**: Confirmation for server broadcasts
   - Sent by client after receiving broadcast chunks

#### Server-to-Client Messages (StreamResponse)
1. **UploadResult**: Response to client uploads
   - Contains success status, chunk ID, and timestamp

2. **BroadcastChunk**: Data chunk broadcast to all clients
   - Client responds with `DeliveryResult` immediately

## Health Check

The server implements the standard gRPC health check service. Clients can verify server availability:

```go
healthClient := healthpb.NewHealthClient(conn)
resp, err := healthClient.Check(ctx, &healthpb.HealthCheckRequest{})
```

## Stream Management

The server maintains a registry of all active client streams:
- Streams are keyed by `client_id` from JWT token
- Automatic cleanup on disconnect
- Broadcast capability to all connected clients
- Last-seen timestamp tracking

## Testing

Run tests:
```bash
make test
```

## Cleaning

Remove generated files and binaries:
```bash
make clean
```

## Troubleshooting

### "protoc not found"
Install Protocol Buffers compiler (see Prerequisites).

### "protoc-gen-go not found"
Run: `go install google.golang.org/protobuf/cmd/protoc-gen-go@latest`

### "protoc-gen-go-grpc not found"
Run: `go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest`

### Connection refused
Ensure the server is running before starting clients.

### Authentication errors
Verify JWT secret matches between client and server (default is in `internal/auth/jwt.go`).

## License

This project is provided as-is for demonstration purposes.

