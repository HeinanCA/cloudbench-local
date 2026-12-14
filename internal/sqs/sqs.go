// Package sqs is an in-memory emulator of the SQS AWS JSON 1.0 protocol.
package sqs

import (
	"crypto/md5"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
)

const (
	// DefaultVisibilityTimeout is the queue default, in seconds.
	DefaultVisibilityTimeout = 30
	// MaxVisibilityTimeout is the SQS upper bound, in seconds.
	MaxVisibilityTimeout = 43200
	// MaxReceiveMessages is the per-call receive cap.
	MaxReceiveMessages = 10
	// MaxWaitSeconds is the long-poll cap.
	MaxWaitSeconds = 20
	// MaxMessageBytes bounds a single message body.
	MaxMessageBytes = 256 * 1024
	// MaxRequestBytes bounds a whole JSON request body.
	MaxRequestBytes = MaxMessageBytes + 64*1024
	maxQueueNameLen = 80
	accountID       = "000000000000"
)

type message struct {
	id        string
	body      string
	md5       string
	visibleAt time.Time
	receipt   string // current receipt handle; replaced on every receive
}

type queue struct {
	name       string
	visibility int
	messages   []*message
}

// Server is the in-memory SQS emulator. All state is guarded by mu.
type Server struct {
	mu     sync.Mutex
	queues map[string]*queue
	now    func() time.Time
}

// New returns an empty SQS server.
func New() *Server {
	return &Server{queues: map[string]*queue{}, now: time.Now}
}

func newID() string {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		panic(fmt.Sprintf("crypto/rand unavailable: %v", err))
	}
	h := hex.EncodeToString(b)
	return h[:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:]
}

func validQueueName(name string) bool {
	if name == "" || len(name) > maxQueueNameLen {
		return false
	}
	for _, c := range name {
		ok := c == '-' || c == '_' || (c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
		if !ok {
			return false
		}
	}
	return true
}

// queueLocked returns the queue or a QueueDoesNotExist error. Caller holds mu.
func (s *Server) queueLocked(name string) (*queue, error) {
	q, ok := s.queues[name]
	if !ok {
		return nil, newAPIError("QueueDoesNotExist", "The specified queue does not exist.")
	}
	return q, nil
}

func (s *Server) createQueue(name string, visibility int) error {
	if !validQueueName(name) {
		return newAPIError("InvalidParameterValue", "Can only include alphanumeric characters, hyphens, or underscores. 1 to 80 in length.")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.queues[name]; !ok {
		s.queues[name] = &queue{name: name, visibility: visibility}
	}
	return nil
}

func (s *Server) hasQueue(name string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.queueLocked(name)
	return err
}

func (s *Server) listQueues(prefix string) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	names := []string{}
	for n := range s.queues {
		if strings.HasPrefix(n, prefix) {
			names = append(names, n)
		}
	}
	sort.Strings(names)
	return names
}

func (s *Server) deleteQueue(name string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := s.queueLocked(name); err != nil {
		return err
	}
	delete(s.queues, name)
	return nil
}

func (s *Server) send(name, body string) (id, sum string, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	q, err := s.queueLocked(name)
	if err != nil {
		return "", "", err
	}
	digest := md5.Sum([]byte(body))
	m := &message{id: newID(), body: body, md5: hex.EncodeToString(digest[:]), visibleAt: s.now()}
	q.messages = append(q.messages, m)
	return m.id, m.md5, nil
}

// received is a copy of a message handed to a consumer.
type received struct {
	ID, Body, MD5, Receipt string
}

// receive makes one non-blocking attempt. vis < 0 means the queue default.
func (s *Server) receive(name string, max, vis int) ([]received, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	q, err := s.queueLocked(name)
	if err != nil {
		return nil, err
	}
	if vis < 0 {
		vis = q.visibility
	}
	now := s.now()
	out := []received{}
	for _, m := range q.messages {
		if len(out) == max {
			break
		}
		if m.visibleAt.After(now) {
			continue
		}
		m.visibleAt = now.Add(time.Duration(vis) * time.Second)
		m.receipt = newID() + newID()
		out = append(out, received{ID: m.id, Body: m.body, MD5: m.md5, Receipt: m.receipt})
	}
	return out, nil
}

// findLocked locates a message by its current receipt handle.
func (q *queue) find(receipt string) (int, *message) {
	if receipt == "" {
		return -1, nil
	}
	for i, m := range q.messages {
		if m.receipt == receipt {
			return i, m
		}
	}
	return -1, nil
}

// deleteMessage is a no-op for a stale or unknown handle, as in AWS.
func (s *Server) deleteMessage(name, receipt string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	q, err := s.queueLocked(name)
	if err != nil {
		return err
	}
	if i, _ := q.find(receipt); i >= 0 {
		q.messages = append(q.messages[:i:i], q.messages[i+1:]...)
	}
	return nil
}

func (s *Server) changeVisibility(name, receipt string, timeout int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	q, err := s.queueLocked(name)
	if err != nil {
		return err
	}
	_, m := q.find(receipt)
	if m == nil {
		return newAPIError("ReceiptHandleIsInvalid", "The input receipt handle is invalid.")
	}
	m.visibleAt = s.now().Add(time.Duration(timeout) * time.Second)
	return nil
}

func (s *Server) attributes(name string) (map[string]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	q, err := s.queueLocked(name)
	if err != nil {
		return nil, err
	}
	now := s.now()
	visible, hidden := 0, 0
	for _, m := range q.messages {
		if m.visibleAt.After(now) {
			hidden++
		} else {
			visible++
		}
	}
	return map[string]string{
		"ApproximateNumberOfMessages":           fmt.Sprint(visible),
		"ApproximateNumberOfMessagesNotVisible": fmt.Sprint(hidden),
		"VisibilityTimeout":                     fmt.Sprint(q.visibility),
	}, nil
}

func (s *Server) purge(name string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	q, err := s.queueLocked(name)
	if err != nil {
		return err
	}
	q.messages = nil
	return nil
}
