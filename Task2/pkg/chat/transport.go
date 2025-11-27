// Package chat provides the core logic for the Realtime Chat SDK.
//
// This file (transport.go) defines the Transport interface and Message struct
// that abstract the underlying network protocol (e.g., WebSocket).
// This allows the SDK to be transport-agnostic.
package chat

import "context"

// Message is the canonical wire format for chat messages.
type Message struct {
	Channel string `json:"channel"`
	Body    string `json:"body"`
	From    string `json:"from,omitempty"`
	Ts      int64  `json:"ts,omitempty"`
}

// Transport abstracts the underlying realtime transport (WebSocket, gRPC, etc).
type Transport interface {
	Connect(ctx context.Context) error
	Send(ctx context.Context, msg Message) error
	// Receive returns a message and error channel. Implementations should close channels when terminating.
	Receive(ctx context.Context) (<-chan Message, <-chan error)
	Close() error
}
