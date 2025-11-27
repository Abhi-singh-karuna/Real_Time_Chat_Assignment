// Package main provides an interactive example client.
//
// This file (main.go) demonstrates how to initialize the SDK, connect to the server,
// and send/receive messages in real-time using the terminal.
package main

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"time"

	transport "github.com/abhishek/realtime-sdk/internal/transport"
	"github.com/abhishek/realtime-sdk/pkg/chat"
)

func main() {
	endpoint := flag.String("endpoint", "ws://localhost:8080/realtime", "ws endpoint")
	apikey := flag.String("apikey", "demo-key", "api key header")
	flag.Parse()

	cfg := chat.Config{
		APIKey:         *apikey,
		Endpoint:       *endpoint,
		ReconnectDelay: 500 * time.Millisecond,
		MaxRetries:     0,
	}
	ws := transport.NewWSTransport(cfg.Endpoint, cfg.APIKey)
	client, err := chat.NewClient(cfg, ws)
	if err != nil {
		log.Fatal(err)
	}

	// register a handler
	client.RegisterHandler(func(m chat.Message) {
		fmt.Printf("[recv] [%s] %s: %s\n", m.Channel, m.From, m.Body)
	})

	// send messages from stdin
	_, cancel := context.WithCancel(context.Background())
	go func() {
		scanner := bufio.NewScanner(os.Stdin)
		fmt.Println("Connected! Type a message and press Enter to send.")
		for scanner.Scan() {
			text := scanner.Text()
			if text == "" {
				continue
			}
			err := client.SendMessage("general", text)
			if err != nil {
				fmt.Println("send error:", err)
			}
		}
		if err := scanner.Err(); err != nil {
			fmt.Println("read error:", err)
		}
		cancel()
	}()

	// wait for interrupt
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt)
	<-sig
	cancel()
	_ = client.Close()
	fmt.Println("client shutdown complete")
}
