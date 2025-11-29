package stream

import (
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/zhangzhongjun/test-grpc/proto"
)

// StreamInfo holds information about an active client's streams
type StreamInfo struct {
	ClientID             string
	ServerToClientStream pb.StreamService_ServerToClientStreamServer // For server broadcasts
	LastSeen             time.Time
	mu                   sync.RWMutex
}

// Manager manages all active client streams
type Manager struct {
	streams map[string]*StreamInfo
	mu      sync.RWMutex
}

// NewManager creates a new stream manager
func NewManager() *Manager {
	return &Manager{
		streams: make(map[string]*StreamInfo),
	}
}

// RegisterServerToClientStream registers a server-to-client stream for broadcasting
func (m *Manager) RegisterServerToClientStream(clientID string, stream pb.StreamService_ServerToClientStreamServer) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	// Check if client already exists
	if existing, ok := m.streams[clientID]; ok {
		// Try to close existing stream gracefully
		existing.mu.Lock()
		if existing.ServerToClientStream != nil {
			existing.ServerToClientStream = nil
		}
		existing.mu.Unlock()
	} else {
		// Create new stream info
		m.streams[clientID] = &StreamInfo{
			ClientID: clientID,
			LastSeen: time.Now(),
		}
	}

	// Update the stream
	m.streams[clientID].mu.Lock()
	m.streams[clientID].ServerToClientStream = stream
	m.streams[clientID].LastSeen = time.Now()
	m.streams[clientID].mu.Unlock()

	return nil
}

// UnregisterStream removes a client stream
func (m *Manager) UnregisterStream(clientID string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.streams, clientID)
}

// GetStream retrieves stream info by client ID
func (m *Manager) GetStream(clientID string) (*StreamInfo, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	streamInfo, ok := m.streams[clientID]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "stream not found for client_id: %s", clientID)
	}

	return streamInfo, nil
}

// UpdateLastSeen updates the last seen timestamp for a client
func (m *Manager) UpdateLastSeen(clientID string) {
	m.mu.RLock()
	streamInfo, ok := m.streams[clientID]
	m.mu.RUnlock()

	if ok {
		streamInfo.mu.Lock()
		streamInfo.LastSeen = time.Now()
		streamInfo.mu.Unlock()
	}
}

// BroadcastToAll sends a data chunk to all connected clients via their server-to-client streams
func (m *Manager) BroadcastToAll(chunk *pb.DataChunk) []error {
	m.mu.RLock()
	streams := make([]*StreamInfo, 0, len(m.streams))
	for _, streamInfo := range m.streams {
		streams = append(streams, streamInfo)
	}
	m.mu.RUnlock()

	var errors []error
	for _, streamInfo := range streams {
		streamInfo.mu.RLock()
		stream := streamInfo.ServerToClientStream
		streamInfo.mu.RUnlock()

		if stream != nil {
			response := &pb.ServerToClientResponse{
				BroadcastChunk: chunk,
			}
			if err := stream.Send(response); err != nil {
				errors = append(errors, err)
				// Remove failed stream
				m.UnregisterStream(streamInfo.ClientID)
			}
		}
	}

	return errors
}

// GetAllClients returns all active client IDs
func (m *Manager) GetAllClients() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()

	clients := make([]string, 0, len(m.streams))
	for clientID := range m.streams {
		clients = append(clients, clientID)
	}
	return clients
}

// GetStreamCount returns the number of active streams
func (m *Manager) GetStreamCount() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.streams)
}
