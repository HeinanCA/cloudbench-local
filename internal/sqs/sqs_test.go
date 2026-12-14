package sqs

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

type harness struct {
	t     *testing.T
	url   string
	clock *fakeClock
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	clock := &fakeClock{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	srv := New()
	srv.now = clock.Now
	ts := httptest.NewServer(srv)
	t.Cleanup(ts.Close)
	return &harness{t: t, url: ts.URL, clock: clock}
}

// call posts an AWS JSON 1.0 request and returns status plus decoded body.
func (h *harness) call(op string, in map[string]any) (int, map[string]any) {
	h.t.Helper()
	raw, err := json.Marshal(in)
	if err != nil {
		h.t.Fatal(err)
	}
	req, err := http.NewRequest(http.MethodPost, h.url+"/", bytes.NewReader(raw))
	if err != nil {
		h.t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/x-amz-json-1.0")
	req.Header.Set("X-Amz-Target", "AmazonSQS."+op)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		h.t.Fatal(err)
	}
	defer resp.Body.Close()
	out := map[string]any{}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		h.t.Fatalf("%s: undecodable body: %v", op, err)
	}
	if ct := resp.Header.Get("Content-Type"); ct != "application/x-amz-json-1.0" {
		h.t.Fatalf("%s: content-type %q", op, ct)
	}
	return resp.StatusCode, out
}

func (h *harness) mustOK(op string, in map[string]any) map[string]any {
	h.t.Helper()
	status, out := h.call(op, in)
	if status != http.StatusOK {
		h.t.Fatalf("%s: status %d body %v", op, status, out)
	}
	return out
}

func (h *harness) createQueue(name string) string {
	h.t.Helper()
	return h.mustOK("CreateQueue", map[string]any{"QueueName": name})["QueueUrl"].(string)
}

func (h *harness) receive(url string, extra map[string]any) []map[string]any {
	h.t.Helper()
	in := map[string]any{"QueueUrl": url}
	for k, v := range extra {
		in[k] = v
	}
	out := h.mustOK("ReceiveMessage", in)
	raw, _ := out["Messages"].([]any)
	msgs := make([]map[string]any, 0, len(raw))
	for _, m := range raw {
		msgs = append(msgs, m.(map[string]any))
	}
	return msgs
}

func (h *harness) attr(url, name string) string {
	h.t.Helper()
	out := h.mustOK("GetQueueAttributes", map[string]any{"QueueUrl": url, "AttributeNames": []string{"All"}})
	return out["Attributes"].(map[string]any)[name].(string)
}

func TestQueueLifecycle(t *testing.T) {
	h := newHarness(t)
	u1 := h.createQueue("orders")
	if u2 := h.createQueue("orders"); u2 != u1 {
		t.Fatalf("CreateQueue not idempotent: %q vs %q", u1, u2)
	}
	h.createQueue("other")
	got := h.mustOK("GetQueueUrl", map[string]any{"QueueName": "orders"})["QueueUrl"]
	if got != u1 {
		t.Fatalf("GetQueueUrl = %v, want %v", got, u1)
	}
	list := h.mustOK("ListQueues", map[string]any{"QueueNamePrefix": "ord"})["QueueUrls"].([]any)
	if len(list) != 1 || list[0] != u1 {
		t.Fatalf("ListQueues(prefix=ord) = %v", list)
	}
	h.mustOK("DeleteQueue", map[string]any{"QueueUrl": u1})
	status, out := h.call("GetQueueUrl", map[string]any{"QueueName": "orders"})
	if status != 400 || out["__type"] != "com.amazonaws.sqs#QueueDoesNotExist" {
		t.Fatalf("after delete: %d %v", status, out)
	}
}

func TestSendReceiveDelete(t *testing.T) {
	h := newHarness(t)
	u := h.createQueue("q")
	sent := h.mustOK("SendMessage", map[string]any{"QueueUrl": u, "MessageBody": "hello"})
	if sent["MD5OfMessageBody"] != "5d41402abc4b2a76b9719d911017c592" || sent["MessageId"] == "" {
		t.Fatalf("SendMessage = %v", sent)
	}
	msgs := h.receive(u, nil)
	if len(msgs) != 1 || msgs[0]["Body"] != "hello" || msgs[0]["MessageId"] != sent["MessageId"] {
		t.Fatalf("receive = %v", msgs)
	}
	if again := h.receive(u, nil); len(again) != 0 {
		t.Fatalf("message visible while in flight: %v", again)
	}
	if h.attr(u, "ApproximateNumberOfMessagesNotVisible") != "1" || h.attr(u, "ApproximateNumberOfMessages") != "0" {
		t.Fatal("attribute counts wrong while in flight")
	}
	h.mustOK("DeleteMessage", map[string]any{"QueueUrl": u, "ReceiptHandle": msgs[0]["ReceiptHandle"]})
	if h.attr(u, "ApproximateNumberOfMessagesNotVisible") != "0" {
		t.Fatal("message still in flight after delete")
	}
	if h.attr(u, "VisibilityTimeout") != "30" {
		t.Fatalf("VisibilityTimeout = %s", h.attr(u, "VisibilityTimeout"))
	}
}

func TestVisibilityTimeoutAndStaleReceiptHandle(t *testing.T) {
	h := newHarness(t)
	u := h.createQueue("q")
	h.mustOK("SendMessage", map[string]any{"QueueUrl": u, "MessageBody": "m"})
	first := h.receive(u, map[string]any{"VisibilityTimeout": 10})[0]
	h.clock.Advance(11 * time.Second)
	second := h.receive(u, map[string]any{"VisibilityTimeout": 10})
	if len(second) != 1 || second[0]["MessageId"] != first["MessageId"] {
		t.Fatalf("message did not reappear: %v", second)
	}
	if second[0]["ReceiptHandle"] == first["ReceiptHandle"] {
		t.Fatal("re-receive reused the receipt handle")
	}
	h.mustOK("DeleteMessage", map[string]any{"QueueUrl": u, "ReceiptHandle": first["ReceiptHandle"]})
	if h.attr(u, "ApproximateNumberOfMessagesNotVisible") != "1" {
		t.Fatal("stale receipt handle deleted a re-received message")
	}
	h.mustOK("DeleteMessage", map[string]any{"QueueUrl": u, "ReceiptHandle": second[0]["ReceiptHandle"]})
	if h.attr(u, "ApproximateNumberOfMessagesNotVisible") != "0" {
		t.Fatal("current receipt handle did not delete")
	}
}

func TestChangeMessageVisibility(t *testing.T) {
	h := newHarness(t)
	u := h.createQueue("q")
	h.mustOK("SendMessage", map[string]any{"QueueUrl": u, "MessageBody": "m"})
	m := h.receive(u, nil)[0]
	h.mustOK("ChangeMessageVisibility", map[string]any{"QueueUrl": u, "ReceiptHandle": m["ReceiptHandle"], "VisibilityTimeout": 0})
	if got := h.receive(u, nil); len(got) != 1 {
		t.Fatalf("message not visible after timeout 0: %v", got)
	}
}

func TestPurgeQueue(t *testing.T) {
	h := newHarness(t)
	u := h.createQueue("q")
	for i := 0; i < 3; i++ {
		h.mustOK("SendMessage", map[string]any{"QueueUrl": u, "MessageBody": "m"})
	}
	h.mustOK("PurgeQueue", map[string]any{"QueueUrl": u})
	if h.attr(u, "ApproximateNumberOfMessages") != "0" {
		t.Fatal("queue not empty after purge")
	}
}

func TestErrors(t *testing.T) {
	h := newHarness(t)
	u := h.createQueue("q")
	cases := []struct {
		name, op, wantType string
		in                 map[string]any
	}{
		{"missing queue", "SendMessage", "QueueDoesNotExist", map[string]any{"QueueUrl": "http://x/000000000000/nope", "MessageBody": "a"}},
		{"too many messages", "ReceiveMessage", "InvalidParameterValue", map[string]any{"QueueUrl": u, "MaxNumberOfMessages": 11}},
		{"bad wait", "ReceiveMessage", "InvalidParameterValue", map[string]any{"QueueUrl": u, "WaitTimeSeconds": 21}},
		{"bad queue name", "CreateQueue", "InvalidParameterValue", map[string]any{"QueueName": "bad name!"}},
		{"unknown op", "Frobnicate", "InvalidAction", map[string]any{}},
	}
	for _, c := range cases {
		status, out := h.call(c.op, c.in)
		if status != 400 || out["__type"] != "com.amazonaws.sqs#"+c.wantType {
			t.Errorf("%s: got %d %v", c.name, status, out)
		}
		if msg, _ := out["message"].(string); msg == "" {
			t.Errorf("%s: empty message", c.name)
		}
	}
}

func TestLongPollReturnsWhenMessageArrives(t *testing.T) {
	h := newHarness(t)
	u := h.createQueue("q")
	go func() {
		time.Sleep(150 * time.Millisecond)
		h.call("SendMessage", map[string]any{"QueueUrl": u, "MessageBody": "late"})
	}()
	start := time.Now()
	msgs := h.receive(u, map[string]any{"WaitTimeSeconds": 5})
	if len(msgs) != 1 || msgs[0]["Body"] != "late" {
		t.Fatalf("long poll = %v", msgs)
	}
	if time.Since(start) > 3*time.Second {
		t.Fatal("long poll did not return promptly")
	}
}

func TestLongPollTimesOutEmpty(t *testing.T) {
	h := newHarness(t)
	u := h.createQueue("q")
	start := time.Now()
	if msgs := h.receive(u, map[string]any{"WaitTimeSeconds": 1}); len(msgs) != 0 {
		t.Fatalf("unexpected messages %v", msgs)
	}
	if time.Since(start) < 900*time.Millisecond {
		t.Fatal("long poll returned before WaitTimeSeconds")
	}
}

func TestParallelConsumersNeverShareInvisibleMessage(t *testing.T) {
	h := newHarness(t)
	u := h.createQueue("q")
	const total, consumers = 60, 8
	for i := 0; i < total; i++ {
		h.mustOK("SendMessage", map[string]any{"QueueUrl": u, "MessageBody": "m"})
	}
	var mu sync.Mutex
	seen := map[string]int{}
	var wg sync.WaitGroup
	for c := 0; c < consumers; c++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				msgs := h.receive(u, map[string]any{"MaxNumberOfMessages": 10, "VisibilityTimeout": 600})
				if len(msgs) == 0 {
					return
				}
				mu.Lock()
				for _, m := range msgs {
					seen[m["MessageId"].(string)]++
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if len(seen) != total {
		t.Fatalf("received %d distinct messages, want %d", len(seen), total)
	}
	for id, n := range seen {
		if n != 1 {
			t.Fatalf("message %s received %d times", id, n)
		}
	}
}

func TestUnsupportedFieldsRejected(t *testing.T) {
	h := newHarness(t)
	u := h.createQueue("q")
	cases := []struct {
		name, op string
		in       map[string]any
	}{
		{"delay", "SendMessage", map[string]any{"QueueUrl": u, "MessageBody": "a", "DelaySeconds": 5}},
		{"message attributes", "SendMessage", map[string]any{"QueueUrl": u, "MessageBody": "a", "MessageAttributes": map[string]any{"k": map[string]any{"DataType": "String", "StringValue": "v"}}}},
		{"fifo", "CreateQueue", map[string]any{"QueueName": "f.fifo", "Attributes": map[string]string{"FifoQueue": "true"}}},
		{"redrive", "CreateQueue", map[string]any{"QueueName": "r", "Attributes": map[string]string{"RedrivePolicy": "{}"}}},
		{"retention", "CreateQueue", map[string]any{"QueueName": "m", "Attributes": map[string]string{"MessageRetentionPeriod": "60"}}},
		{"empty body", "SendMessage", map[string]any{"QueueUrl": u, "MessageBody": ""}},
		{"empty receipt", "DeleteMessage", map[string]any{"QueueUrl": u, "ReceiptHandle": ""}},
	}
	for _, c := range cases {
		if status, out := h.call(c.op, c.in); status != 400 {
			t.Errorf("%s: got %d %v, want 400", c.name, status, out)
		}
	}
	if got := h.attr(u, "ApproximateNumberOfMessages"); got != "0" {
		t.Fatalf("rejected sends left %s messages", got)
	}
	if status, out := h.call("ListQueues", nil); status != 200 || len(out["QueueUrls"].([]any)) != 1 {
		t.Fatalf("rejected creates left queues: %v", out)
	}
	h.mustOK("CreateQueue", map[string]any{"QueueName": "ok", "Attributes": map[string]string{"VisibilityTimeout": "10"}})
}
