package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/zhangzhongjun/test-grpc/internal/auth"
	"github.com/zhangzhongjun/test-grpc/internal/stream"
	pb "github.com/zhangzhongjun/test-grpc/proto"
)

var (
	port = flag.Int("port", 50051, "The gRPC server port")
)

// streamServer implements the StreamService
type streamServer struct {
	pb.UnimplementedStreamServiceServer
	streamManager *stream.Manager
}

// extractClientID extracts and validates JWT token from metadata
func (s *streamServer) extractClientID(ctx context.Context) (string, error) {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return "", status.Errorf(codes.Unauthenticated, "missing metadata")
	}

	tokens := md.Get("authorization")
	if len(tokens) == 0 {
		return "", status.Errorf(codes.Unauthenticated, "missing authorization token")
	}

	// Extract token (assuming format: "Bearer <token>" or just "<token>")
	token := tokens[0]
	if len(token) > 7 && token[:7] == "Bearer " {
		token = token[7:]
	}

	// Validate JWT token
	clientID, err := auth.ValidateToken(token)
	if err != nil {
		return "", status.Errorf(codes.Unauthenticated, "invalid token: %v", err)
	}

	return clientID, nil
}

// ClientToServerStream handles client-to-server streaming (client uploads)
func (s *streamServer) ClientToServerStream(stream pb.StreamService_ClientToServerStreamServer) error {
	// Extract and validate JWT token
	clientID, err := s.extractClientID(stream.Context())
	if err != nil {
		return err
	}

	log.Printf("Client %s connected for client-to-server stream", clientID)

	// Handle incoming upload chunks from client
	for {
		req, err := stream.Recv()
		if err != nil {
			log.Printf("Client-to-server stream error for client %s: %v", clientID, err)
			return err
		}

		// Update last seen
		s.streamManager.UpdateLastSeen(clientID)

		// Process the upload chunk
		chunk := req.UploadChunk
		log.Printf("Received upload chunk %s from client %s", chunk.ChunkId, clientID)

		// Process the chunk and send immediate response
		result := &pb.UploadResult{
			ChunkId:   chunk.ChunkId,
			Success:   true,
			Message:   fmt.Sprintf("Chunk %s processed successfully", chunk.ChunkId),
			Timestamp: time.Now().UnixNano(),
		}

		response := &pb.ClientToServerResponse{
			UploadResult: result,
		}

		if err := stream.Send(response); err != nil {
			log.Printf("Failed to send upload result to client %s: %v", clientID, err)
			return err
		}
	}
}

// ServerToClientStream handles server-to-client streaming (server broadcasts)
func (s *streamServer) ServerToClientStream(stream pb.StreamService_ServerToClientStreamServer) error {
	// Extract and validate JWT token
	clientID, err := s.extractClientID(stream.Context())
	if err != nil {
		return err
	}

	// Register the server-to-client stream for broadcasting
	if err := s.streamManager.RegisterServerToClientStream(clientID, stream); err != nil {
		return status.Errorf(codes.Internal, "failed to register stream: %v", err)
	}
	defer s.streamManager.UnregisterStream(clientID)

	log.Printf("Client %s connected for server-to-client stream", clientID)

	// Channel to handle stream errors
	errChan := make(chan error, 1)

	// Goroutine to handle delivery confirmations from client
	go func() {
		for {
			req, err := stream.Recv()
			if err != nil {
				errChan <- err
				return
			}

			// Update last seen
			s.streamManager.UpdateLastSeen(clientID)

			// Handle delivery confirmation
			delivery := req.DeliveryResult
			log.Printf("Received delivery confirmation for chunk %s from client %s: success=%v",
				delivery.ChunkId, clientID, delivery.Success)
		}
	}()

	// Wait for error or context cancellation
	select {
	case err := <-errChan:
		if err != nil {
			log.Printf("Server-to-client stream error for client %s: %v", clientID, err)
		}
		return err
	case <-stream.Context().Done():
		log.Printf("Client %s disconnected from server-to-client stream", clientID)
		return stream.Context().Err()
	}
}

func main() {
	flag.Parse()

	// Create gRPC server with keepalive settings
	kaep := keepalive.EnforcementPolicy{
		MinTime:             5 * time.Second, // Minimum time between pings
		PermitWithoutStream: true,            // Allow pings even when there are no active streams
	}

	kasp := keepalive.ServerParameters{
		MaxConnectionIdle:     15 * time.Second, // Close idle connections after 15s
		MaxConnectionAge:      0,                // 0 means no limit - allow long-lived connections
		MaxConnectionAgeGrace: 5 * time.Second,  // Grace period for closing
		Time:                  5 * time.Second,  // Send keepalive pings every 5s
		Timeout:               1 * time.Second,  // Wait 1s for ping ack before considering connection dead
	}

	grpcServer := grpc.NewServer(
		grpc.KeepaliveEnforcementPolicy(kaep),
		grpc.KeepaliveParams(kasp),
		grpc.Creds(insecure.NewCredentials()),
	)

	// Register health check service
	healthServer := health.NewServer()
	healthpb.RegisterHealthServer(grpcServer, healthServer)
	healthServer.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)

	// Register stream service
	streamManager := stream.NewManager()
	streamSrv := &streamServer{
		streamManager: streamManager,
	}
	pb.RegisterStreamServiceServer(grpcServer, streamSrv)

	// Start broadcast goroutine (demonstration)
	go func() {
		ticker := time.NewTicker(10 * time.Second)
		defer ticker.Stop()
		chunkCounter := 0

		for range ticker.C {
			chunkCounter++
			chunk := &pb.DataChunk{
				ChunkId:   fmt.Sprintf("broadcast-%d", chunkCounter),
				Data:      []byte(fmt.Sprintf("Broadcast message #%d", chunkCounter)),
				Timestamp: time.Now().UnixNano(),
				Metadata:  `{"type":"broadcast"}`,
			}

			errors := streamManager.BroadcastToAll(chunk)
			if len(errors) > 0 {
				log.Printf("Broadcast errors: %v", errors)
			} else {
				log.Printf("Broadcasted chunk %s to %d clients", chunk.ChunkId, streamManager.GetStreamCount())
			}
		}
	}()

	// Listen on the specified port
	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", *port))
	if err != nil {
		log.Fatalf("Failed to listen: %v", err)
	}

	log.Printf("gRPC server listening on port %d", *port)
	log.Printf("Health check service enabled")
	log.Printf("Keepalive enabled (ping every 5s, timeout 1s)")

	if err := grpcServer.Serve(lis); err != nil {
		log.Fatalf("Failed to serve: %v", err)
	}
}
