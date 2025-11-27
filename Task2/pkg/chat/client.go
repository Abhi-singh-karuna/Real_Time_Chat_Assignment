// Package chat provides the core logic for the Realtime Chat SDK.
// It defines the Client, Config, and Transport interface.
//
// This file (client.go) contains the main Client struct and its methods
// for connecting, sending messages, and handling events.
package chat

import (
	"context"
	"errors"
	"sync"
	"time"
)

var ErrClosed = errors.New("client closed")

type MessageHandler func(Message)

type Client struct {
	cfg    Config
	trans  Transport
	ctx    context.Context
	cancel context.CancelFunc

	mu       sync.RWMutex
	closed   bool
	handlers []MessageHandler

	sendMu sync.Mutex
	wg     sync.WaitGroup
}

// NewClient creates a client and starts background connect/receive loops.
func NewClient(cfg Config, trans Transport) (*Client, error) {
	if cfg.Endpoint == "" {
		return nil, errors.New("endpoint required")
	}
	ctx, cancel := context.WithCancel(context.Background())
	c := &Client{
		cfg:    cfg,
		trans:  trans,
		ctx:    ctx,
		cancel: cancel,
	}
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		c.run()
	}()
	return c, nil
}

func (c *Client) run() {
	retries := 0
	for {
		select {
		case <-c.ctx.Done():
			return
		default:
		}

		if err := c.trans.Connect(c.ctx); err != nil {
			retries++
			if c.cfg.MaxRetries > 0 && retries >= c.cfg.MaxRetries {
				return
			}
			c.sleepBackoff(retries)
			continue
		}

		// connected; reset retry counter
		retries = 0
		msgCh, errCh := c.trans.Receive(c.ctx)

	readLoop:
		for {
			select {
			case <-c.ctx.Done():
				_ = c.trans.Close()
				return
			case err, ok := <-errCh:
				if !ok || err != nil {
					_ = c.trans.Close()
					break readLoop
				}
			case msg, ok := <-msgCh:
				if !ok {
					_ = c.trans.Close()
					break readLoop
				}
				c.dispatch(msg)
			}
		}
		// try reconnect after backoff
		retries++
		if c.cfg.MaxRetries > 0 && retries >= c.cfg.MaxRetries {
			return
		}
		c.sleepBackoff(retries)
	}
}

func (c *Client) sleepBackoff(retries int) {
	base := c.cfg.ReconnectDelay
	if base == 0 {
		base = 500 * time.Millisecond
	}
	wait := base * (1 << uint(retries-1))
	if wait > 30*time.Second {
		wait = 30 * time.Second
	}
	// small jitter
	time.Sleep(wait + time.Duration((retries%3)*100)*time.Millisecond)
}

func (c *Client) dispatch(m Message) {
	c.mu.RLock()
	hs := append([]MessageHandler(nil), c.handlers...)
	c.mu.RUnlock()
	for _, h := range hs {
		c.wg.Add(1)
		go func(fn MessageHandler, msg Message) {
			defer c.wg.Done()
			defer func() { _ = recover() }()
			fn(msg)
		}(h, m)
	}
}

func (c *Client) RegisterHandler(h MessageHandler) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.handlers = append(c.handlers, h)
}

// SendMessage sends a chat message to the server.
func (c *Client) SendMessage(channel, body string) error {
	c.mu.RLock()
	if c.closed {
		c.mu.RUnlock()
		return ErrClosed
	}
	c.mu.RUnlock()
	m := Message{Channel: channel, Body: body}
	c.sendMu.Lock()
	defer c.sendMu.Unlock()
	return c.trans.Send(c.ctx, m)
}

// Close cancels context, asks transport to close, and waits for background tasks.
func (c *Client) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return ErrClosed
	}
	c.closed = true
	c.mu.Unlock()

	c.cancel()
	_ = c.trans.Close()
	// wait for goroutines to finish
	c.wg.Wait()
	return nil
}
