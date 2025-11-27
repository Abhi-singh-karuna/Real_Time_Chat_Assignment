// Package chat provides the core logic for the Realtime Chat SDK.
//
// This file (config.go) defines the configuration options for the SDK Client,
// including API keys, endpoints, and timeout settings.
package chat

import "time"

// Config contains initialization parameters for the SDK.
type Config struct {
	APIKey         string
	Endpoint       string        // wss://host:port/path
	ReconnectDelay time.Duration // base delay for reconnects; 0 => 500ms
	MaxRetries     int           // 0 => infinite
}
