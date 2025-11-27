package main

import (
	"encoding/json"
	"flag"
	"log"
	"net/http"
	"sync"

	"github.com/gorilla/websocket"
)

type Message struct {
	Channel string `json:"channel"`
	Body    string `json:"body"`
	From    string `json:"from,omitempty"`
	Ts      int64  `json:"ts,omitempty"`
}

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool { return true },
}

type client struct {
	conn   *websocket.Conn
	apiKey string
	sendMu sync.Mutex
}

type server struct {
	mu      sync.RWMutex
	clients map[*client]struct{}
}

func newServer() *server {
	return &server{
		clients: make(map[*client]struct{}),
	}
}

func (s *server) add(c *client) {
	s.mu.Lock()
	s.clients[c] = struct{}{}
	s.mu.Unlock()
}

func (s *server) remove(c *client) {
	s.mu.Lock()
	delete(s.clients, c)
	s.mu.Unlock()
}

func (s *server) broadcast(sender *client, msg Message) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for c := range s.clients {
		// Don't echo back to sender
		if c == sender {
			continue
		}
		go func(cl *client) {
			cl.sendMu.Lock()
			defer cl.sendMu.Unlock()
			_ = cl.conn.WriteJSON(msg)
		}(c)
	}
}

func main() {
	addr := flag.String("addr", ":8080", "http listen address")
	apikey := flag.String("apikey", "demo-key", "expected API key header")
	flag.Parse()

	srv := newServer()

	http.HandleFunc("/realtime", func(w http.ResponseWriter, r *http.Request) {
		// 1. Validate API Key
		key := r.Header.Get("X-API-Key")
		if key == "" {
			http.Error(w, "missing API key", http.StatusUnauthorized)
			return
		}

		// 2. Upgrade HTTP connection to WebSocket
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			log.Println("upgrade:", err)
			return
		}

		// 3. Register new client
		c := &client{conn: conn, apiKey: key}
		srv.add(c)

		// Ensure cleanup on exit
		defer func() {
			srv.remove(c)
			_ = conn.Close()
		}()

		// 4. Read Loop: Handle incoming messages
		for {
			var msg Message
			if err := conn.ReadJSON(&msg); err != nil {
				log.Println("read error:", err)
				return
			}
			// attach sender
			if msg.From == "" {
				msg.From = c.apiKey
			}
			// simple logging
			b, _ := json.Marshal(msg)
			log.Printf("recv: %s\n", string(b))
			// broadcast to everyone (simple)
			srv.broadcast(c, msg)
		}
	})

	log.Printf("demo server listening on %s (api-key: %s). Connect clients to ws://localhost%s/realtime\n", *addr, *apikey, *addr)
	log.Fatal(http.ListenAndServe(*addr, nil))
}
