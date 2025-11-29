package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/zhangzhongjun/test-grpc/internal/auth"
	pb "github.com/zhangzhongjun/test-grpc/proto"
)

var (
	serverAddr = flag.String("addr", "localhost:50051", "The gRPC server address")
	clientID   = flag.String("client-id", "client-1", "Unique client identifier")
)

// checkHealth checks server health before connecting
func checkHealth(ctx context.Context, conn *grpc.ClientConn) error {
	healthClient := healthpb.NewHealthClient(conn)
	resp, err := healthClient.Check(ctx, &healthpb.HealthCheckRequest{})
	if err != nil {
		return fmt.Errorf("health check failed: %w", err)
	}

	if resp.Status != healthpb.HealthCheckResponse_SERVING {
		return fmt.Errorf("server not serving: %v", resp.Status)
	}

	return nil
}

// generateTokenAndContext generates JWT token and creates context with it
func generateTokenAndContext(clientID string) (string, context.Context, error) {
	token, err := auth.GenerateToken(clientID, 60) // 60 minutes expiration
	if err != nil {
		return "", nil, fmt.Errorf("failed to generate token: %w", err)
	}

	streamCtx := metadata.NewOutgoingContext(context.Background(), metadata.Pairs("authorization", token))
	return token, streamCtx, nil
}

// establishClientToServerStream creates a client-to-server stream for uploads
func establishClientToServerStream(conn *grpc.ClientConn, clientID string) (pb.StreamService_ClientToServerStreamClient, string, error) {
	token, streamCtx, err := generateTokenAndContext(clientID)
	if err != nil {
		return nil, "", err
	}

	client := pb.NewStreamServiceClient(conn)
	stream, err := client.ClientToServerStream(streamCtx)
	if err != nil {
		return nil, "", fmt.Errorf("failed to create client-to-server stream: %w", err)
	}

	return stream, token, nil
}

// establishServerToClientStream creates a server-to-client stream for broadcasts
func establishServerToClientStream(conn *grpc.ClientConn, clientID string) (pb.StreamService_ServerToClientStreamClient, string, error) {
	token, streamCtx, err := generateTokenAndContext(clientID)
	if err != nil {
		return nil, "", err
	}

	client := pb.NewStreamServiceClient(conn)
	stream, err := client.ServerToClientStream(streamCtx)
	if err != nil {
		return nil, "", fmt.Errorf("failed to create server-to-client stream: %w", err)
	}

	return stream, token, nil
}

// isReconnectableError checks if an error indicates we should reconnect the stream
func isReconnectableError(err error) bool {
	if err == nil {
		return false
	}

	// EOF means server closed the connection
	if err.Error() == "EOF" {
		return true
	}

	code := status.Code(err)
	// Reconnect on these error codes
	reconnectableCodes := []codes.Code{
		codes.Unavailable,
		codes.DeadlineExceeded,
		codes.Canceled,
		codes.Aborted,
		codes.Internal,
	}

	for _, c := range reconnectableCodes {
		if code == c {
			return true
		}
	}

	return false
}

// runClientToServerStream handles client-to-server stream (uploads)
func runClientToServerStream(stream pb.StreamService_ClientToServerStreamClient, clientID string, errChan chan<- error, wg *sync.WaitGroup) {
	// Goroutine to receive upload results from server
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			resp, err := stream.Recv()
			if err != nil {
				errChan <- err
				return
			}

			// Handle upload result
			result := resp.UploadResult
			log.Printf("Received upload result for chunk %s: success=%v, message=%s",
				result.ChunkId, result.Success, result.Message)
		}
	}()

	// Send data chunks periodically (Workflow 1: Client-to-Server Upload)
	wg.Add(1)
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		chunkCounter := 0

		for {
			select {
			case <-ticker.C:
				chunkCounter++
				chunk := &pb.DataChunk{
					ChunkId:   fmt.Sprintf("%s-upload-%d", clientID, chunkCounter),
					Data:      []byte(fmt.Sprintf("Upload data chunk #%d from %s", chunkCounter, clientID)),
					Timestamp: time.Now().UnixNano(),
					Metadata:  fmt.Sprintf(`{"client_id":"%s","chunk_number":%d}`, clientID, chunkCounter),
				}

				request := &pb.ClientToServerRequest{
					UploadChunk: chunk,
				}

				if err := stream.Send(request); err != nil {
					log.Printf("Failed to send chunk: %v", err)
					errChan <- err
					return
				}
				log.Printf("Sent upload chunk %s", chunk.ChunkId)

			case <-stream.Context().Done():
				return
			}
		}
	}()
}

// runServerToClientStream handles server-to-client stream (broadcasts)
func runServerToClientStream(stream pb.StreamService_ServerToClientStreamClient, clientID string, errChan chan<- error, wg *sync.WaitGroup) {
	// Goroutine to receive broadcasts from server
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			resp, err := stream.Recv()
			if err != nil {
				errChan <- err
				return
			}

			// Handle server broadcast
			chunk := resp.BroadcastChunk
			log.Printf("Received broadcast chunk %s: %s", chunk.ChunkId, string(chunk.Data))

			// Send immediate delivery confirmation
			deliveryResult := &pb.DeliveryResult{
				ChunkId:           chunk.ChunkId,
				Success:           true,
				ReceivedTimestamp: time.Now().UnixNano(),
				Message:           "Chunk received successfully",
			}

			request := &pb.ServerToClientRequest{
				DeliveryResult: deliveryResult,
			}

			if err := stream.Send(request); err != nil {
				errChan <- err
				return
			}
			log.Printf("Sent delivery confirmation for chunk %s", chunk.ChunkId)
		}
	}()
}

func main() {
	flag.Parse()

	// Configure keepalive to match server settings
	kaep := keepalive.ClientParameters{
		Time:                5 * time.Second, // Send keepalive pings every 5s
		Timeout:             1 * time.Second, // Wait 1s for ping ack
		PermitWithoutStream: true,            // Allow pings even when there are no active streams
	}

	// Create gRPC connection with keepalive and reconnection parameters using NewClient (non-deprecated API)
	conn, err := grpc.NewClient(*serverAddr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithKeepaliveParams(kaep),
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff:           backoff.DefaultConfig,
			MinConnectTimeout: 5 * time.Second, // Minimum time to wait for connection
		}),
	)
	if err != nil {
		log.Fatalf("Failed to create client: %v", err)
	}
	defer conn.Close()

	// Start periodic health check in background
	go func() {
		ticker := time.NewTicker(10 * time.Second) // Check every 10 seconds
		defer ticker.Stop()

		for {
			select {
			case <-ticker.C:
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				if err := checkHealth(ctx, conn); err != nil {
					log.Printf("Periodic health check failed: %v", err)
				} else {
					log.Println("Periodic health check passed")
				}
				cancel()
			}
		}
	}()

	// Main reconnection loop for streams
	for {
		// Establish client-to-server stream (for uploads)
		clientToServerStream, token1, err := establishClientToServerStream(conn, *clientID)
		if err != nil {
			log.Printf("Failed to establish client-to-server stream: %v, retrying...", err)
			time.Sleep(2 * time.Second)
			continue
		}
		log.Printf("Client-to-server stream established (token: %s...)", token1[:min(20, len(token1))])

		// Establish server-to-client stream (for broadcasts)
		serverToClientStream, token2, err := establishServerToClientStream(conn, *clientID)
		if err != nil {
			log.Printf("Failed to establish server-to-client stream: %v, retrying...", err)
			clientToServerStream.CloseSend()
			time.Sleep(2 * time.Second)
			continue
		}
		log.Printf("Server-to-client stream established (token: %s...)", token2[:min(20, len(token2))])

		// Channels to handle stream errors
		clientToServerErrChan := make(chan error, 1)
		serverToClientErrChan := make(chan error, 1)
		var wg sync.WaitGroup

		// Run both streams concurrently
		runClientToServerStream(clientToServerStream, *clientID, clientToServerErrChan, &wg)
		runServerToClientStream(serverToClientStream, *clientID, serverToClientErrChan, &wg)

		// Wait for either stream to error or context cancellation
		select {
		case err := <-clientToServerErrChan:
			if err != nil {
				if isReconnectableError(err) {
					log.Printf("Client-to-server stream error (reconnectable): %v (code: %v)", err, status.Code(err))
				} else {
					log.Printf("Client-to-server stream error (non-reconnectable, but will retry): %v (code: %v)", err, status.Code(err))
				}
			}
		case err := <-serverToClientErrChan:
			if err != nil {
				if isReconnectableError(err) {
					log.Printf("Server-to-client stream error (reconnectable): %v (code: %v)", err, status.Code(err))
				} else {
					log.Printf("Server-to-client stream error (non-reconnectable, but will retry): %v (code: %v)", err, status.Code(err))
				}
			}
		case <-clientToServerStream.Context().Done():
			ctxErr := clientToServerStream.Context().Err()
			log.Printf("Client-to-server stream context done: %v", ctxErr)
		case <-serverToClientStream.Context().Done():
			ctxErr := serverToClientStream.Context().Err()
			log.Printf("Server-to-client stream context done: %v", ctxErr)
		}

		// Wait for goroutines to finish
		log.Println("Waiting for stream goroutines to finish...")
		wg.Wait()

		log.Println("Streams closed, will reconnect in 2 seconds...")
		time.Sleep(2 * time.Second)
	}
}

// min returns the minimum of two integers
func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}
