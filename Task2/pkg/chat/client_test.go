package chat

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

// MockTransport implements Transport for testing
type MockTransport struct {
	mu        sync.Mutex
	connected bool
	sent      []Message
	msgCh     chan Message
	errCh     chan error
	failSend  bool
}

func NewMockTransport() *MockTransport {
	return &MockTransport{
		msgCh: make(chan Message, 10),
		errCh: make(chan error, 1),
	}
}

func (m *MockTransport) Connect(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.connected = true
	return nil
}

func (m *MockTransport) Send(ctx context.Context, msg Message) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.connected {
		return errors.New("not connected")
	}
	if m.failSend {
		return errors.New("simulated send failure")
	}
	m.sent = append(m.sent, msg)
	return nil
}

func (m *MockTransport) Receive(ctx context.Context) (<-chan Message, <-chan error) {
	return m.msgCh, m.errCh
}

func (m *MockTransport) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.connected = false
	return nil
}

func (m *MockTransport) SimulateMessage(msg Message) {
	m.msgCh <- msg
}

func TestClient_NewClient(t *testing.T) {
	cfg := Config{
		APIKey:   "test-key",
		Endpoint: "ws://test",
	}
	mockTrans := NewMockTransport()
	client, err := NewClient(cfg, mockTrans)
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	defer client.Close()

	if client == nil {
		t.Fatal("Client is nil")
	}
}

func TestClient_SendMessage(t *testing.T) {
	cfg := Config{APIKey: "test", Endpoint: "ws://test"}
	mockTrans := NewMockTransport()
	client, _ := NewClient(cfg, mockTrans)
	defer client.Close()

	// Wait for connection (since it happens in a goroutine)
	time.Sleep(100 * time.Millisecond)

	err := client.SendMessage("general", "hello")
	if err != nil {
		t.Fatalf("SendMessage failed: %v", err)
	}

	mockTrans.mu.Lock()
	if len(mockTrans.sent) != 1 {
		t.Errorf("Expected 1 sent message, got %d", len(mockTrans.sent))
	} else {
		if mockTrans.sent[0].Body != "hello" {
			t.Errorf("Expected body 'hello', got '%s'", mockTrans.sent[0].Body)
		}
	}
	mockTrans.mu.Unlock()
}

func TestClient_ReceiveMessage(t *testing.T) {
	cfg := Config{APIKey: "test", Endpoint: "ws://test"}
	mockTrans := NewMockTransport()
	client, _ := NewClient(cfg, mockTrans)
	defer client.Close()

	var received Message
	var wg sync.WaitGroup
	wg.Add(1)

	client.RegisterHandler(func(m Message) {
		received = m
		wg.Done()
	})

	// Simulate incoming message
	expected := Message{Channel: "general", Body: "incoming", From: "server"}
	mockTrans.SimulateMessage(expected)

	// Wait for handler
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		if received.Body != expected.Body {
			t.Errorf("Expected body '%s', got '%s'", expected.Body, received.Body)
		}
	case <-time.After(1 * time.Second):
		t.Fatal("Timeout waiting for message")
	}
}
