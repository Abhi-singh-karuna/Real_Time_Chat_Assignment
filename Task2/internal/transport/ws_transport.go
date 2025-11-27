// Package transport provides specific transport implementations.
//
// This file (ws_transport.go) implements the Transport interface using WebSockets.
// It handles connection establishment, reading/writing messages, and thread safety.
package transport

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sync"
	"time"

	"github.com/abhishek/realtime-sdk/pkg/chat"
	"github.com/gorilla/websocket"
)

type WSTransport struct {
	endpoint string
	apiKey   string

	connMu sync.Mutex
	conn   *websocket.Conn

	msgCh chan chat.Message
	errCh chan error
}

// NewWSTransport constructs the transport.
// endpoint: wss://host:port/path
func NewWSTransport(endpoint, apiKey string) *WSTransport {
	return &WSTransport{
		endpoint: endpoint,
		apiKey:   apiKey,
		msgCh:    make(chan chat.Message, 128),
		errCh:    make(chan error, 1),
	}
}

func (w *WSTransport) Connect(ctx context.Context) error {
	w.connMu.Lock()
	defer w.connMu.Unlock()
	if w.conn != nil {
		return nil
	}
	dialer := websocket.DefaultDialer
	header := http.Header{}
	if w.apiKey != "" {
		header.Add("X-API-Key", w.apiKey)
	}

	// Recreate channels for the new connection
	w.msgCh = make(chan chat.Message, 128)
	w.errCh = make(chan error, 1)

	conn, _, err := dialer.DialContext(ctx, w.endpoint, header)
	if err != nil {
		return err
	}
	w.conn = conn
	// start read pump
	go w.readPump(ctx)
	return nil
}

func (w *WSTransport) readPump(ctx context.Context) {
	defer func() {
		w.connMu.Lock()
		if w.conn != nil {
			_ = w.conn.Close()
			w.conn = nil
		}
		w.connMu.Unlock()
		close(w.msgCh)
		close(w.errCh)
	}()

	w.conn.SetReadLimit(65536)
	_ = w.conn.SetReadDeadline(time.Now().Add(60 * time.Second))
	w.conn.SetPongHandler(func(string) error {
		_ = w.conn.SetReadDeadline(time.Now().Add(60 * time.Second))
		return nil
	})

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}
		_, data, err := w.conn.ReadMessage()
		if err != nil {
			w.errCh <- err
			return
		}
		var m chat.Message
		if err := json.Unmarshal(data, &m); err != nil {
			// ignore malformed frames
			continue
		}
		select {
		case w.msgCh <- m:
		case <-ctx.Done():
			return
		}
	}
}

func (w *WSTransport) Send(ctx context.Context, msg chat.Message) error {
	w.connMu.Lock()
	defer w.connMu.Unlock()
	if w.conn == nil {
		return errors.New("not connected")
	}
	data, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	// set a write deadline to avoid hanging
	_ = w.conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
	return w.conn.WriteMessage(websocket.TextMessage, data)
}

func (w *WSTransport) Receive(ctx context.Context) (<-chan chat.Message, <-chan error) {
	return w.msgCh, w.errCh
}

func (w *WSTransport) Close() error {
	w.connMu.Lock()
	defer w.connMu.Unlock()
	if w.conn == nil {
		return nil
	}
	// send a close frame
	_ = w.conn.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
	err := w.conn.Close()
	w.conn = nil
	return err
}
