package main

import (
	"bytes"
	"context"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestShutdownInterruptsLongPoll(t *testing.T) {
	inner, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	polled := make(chan struct{})
	ln := &spyListener{Listener: inner, marker: "ReceiveMessage", seen: polled, once: new(sync.Once)}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- run(ctx, ln) }()

	post := func(op, body string) {
		req, _ := http.NewRequest("POST", "http://"+ln.Addr().String()+"/", bytes.NewBufferString(body))
		req.Header.Set("X-Amz-Target", "AmazonSQS."+op)
		if resp, err := http.DefaultClient.Do(req); err == nil {
			resp.Body.Close()
		}
	}
	post("CreateQueue", `{"QueueName":"q"}`)
	go post("ReceiveMessage", `{"QueueUrl":"http://x/000000000000/q","WaitTimeSeconds":20}`)
	select { // the server has read the long-poll request: it is in flight
	case <-polled:
	case <-time.After(5 * time.Second):
		t.Fatal("long poll never reached the server")
	}

	start := time.Now()
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("run returned %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("shutdown blocked by long poll")
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("shutdown took %v", d)
	}
}

// spyListener closes seen once any accepted connection has delivered a
// request whose bytes contain marker.
type spyListener struct {
	net.Listener
	marker string
	seen   chan struct{}
	once   *sync.Once
}

func (l *spyListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &spyConn{Conn: c, l: l}, nil
}

type spyConn struct {
	net.Conn
	l *spyListener
}

func (c *spyConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if strings.Contains(string(p[:n]), c.l.marker) {
		c.l.once.Do(func() { close(c.l.seen) })
	}
	return n, err
}
