package server

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

func sqsCall(t *testing.T, base, op string, in map[string]any) (int, map[string]any) {
	t.Helper()
	raw, _ := json.Marshal(in)
	req, err := http.NewRequest("POST", base+"/", bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-Amz-Target", "AmazonSQS."+op)
	req.Header.Set("Content-Type", "application/x-amz-json-1.0")
	req.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=test/20260101/us-east-1/sqs/aws4_request, SignedHeaders=host, Signature=ignored")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	out := map[string]any{}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, out
}

func s3Do(t *testing.T, method, url, body string, hdr map[string]string) (*http.Response, string) {
	t.Helper()
	req, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp, string(b)
}

func TestRouterSplitsSQSAndS3(t *testing.T) {
	ts := httptest.NewServer(New())
	defer ts.Close()

	status, out := sqsCall(t, ts.URL, "CreateQueue", map[string]any{"QueueName": "e2e"})
	if status != 200 || out["QueueUrl"] == nil {
		t.Fatalf("CreateQueue via router: %d %v", status, out)
	}
	u := out["QueueUrl"].(string)
	sqsCall(t, ts.URL, "SendMessage", map[string]any{"QueueUrl": u, "MessageBody": "ping"})
	_, rcv := sqsCall(t, ts.URL, "ReceiveMessage", map[string]any{"QueueUrl": u})
	msgs, _ := rcv["Messages"].([]any)
	if len(msgs) != 1 || msgs[0].(map[string]any)["Body"] != "ping" {
		t.Fatalf("receive via router: %v", rcv)
	}

	if resp, _ := s3Do(t, "PUT", ts.URL+"/e2e-bucket", "", nil); resp.StatusCode != 200 {
		t.Fatalf("CreateBucket via router: %d", resp.StatusCode)
	}
	s3Do(t, "PUT", ts.URL+"/e2e-bucket/obj", "payload", nil)
	if _, got := s3Do(t, "GET", ts.URL+"/e2e-bucket/obj", "", nil); got != "payload" {
		t.Fatalf("GetObject via router = %q", got)
	}
	// A request without the SQS target header is S3, not SQS.
	if resp, b := s3Do(t, "GET", ts.URL+"/", "", nil); resp.StatusCode != 200 || !strings.Contains(b, "e2e-bucket") {
		t.Fatalf("ListBuckets via router: %d %s", resp.StatusCode, b)
	}
}

func TestChunkedUploadThroughRouter(t *testing.T) {
	ts := httptest.NewServer(New())
	defer ts.Close()
	s3Do(t, "PUT", ts.URL+"/chunky", "", nil)
	body := "5\r\nhello\r\n6\r\n world\r\n0\r\nx-amz-checksum-crc32:AAAAAA==\r\n\r\n"
	resp, _ := s3Do(t, "PUT", ts.URL+"/chunky/o", body, map[string]string{
		"Content-Encoding":     "aws-chunked",
		"X-Amz-Content-Sha256": "STREAMING-UNSIGNED-PAYLOAD-TRAILER",
	})
	if resp.StatusCode != 200 || resp.Header.Get("ETag") != `"5eb63bbbe01eeed093cb22bb8f5acdc3"` {
		t.Fatalf("chunked put: %d %v", resp.StatusCode, resp.Header)
	}
	if _, got := s3Do(t, "GET", ts.URL+"/chunky/o", "", nil); got != "hello world" {
		t.Fatalf("stored %q", got)
	}
}

func TestParallelConsumersThroughRouter(t *testing.T) {
	ts := httptest.NewServer(New())
	defer ts.Close()
	_, out := sqsCall(t, ts.URL, "CreateQueue", map[string]any{"QueueName": "par"})
	u := out["QueueUrl"].(string)
	const total = 40
	for i := 0; i < total; i++ {
		sqsCall(t, ts.URL, "SendMessage", map[string]any{"QueueUrl": u, "MessageBody": "m"})
	}
	var mu sync.Mutex
	seen := map[string]int{}
	var wg sync.WaitGroup
	for c := 0; c < 6; c++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				_, r := sqsCall(t, ts.URL, "ReceiveMessage", map[string]any{"QueueUrl": u, "MaxNumberOfMessages": 5, "VisibilityTimeout": 600})
				ms, _ := r["Messages"].([]any)
				if len(ms) == 0 {
					return
				}
				mu.Lock()
				for _, m := range ms {
					seen[m.(map[string]any)["MessageId"].(string)]++
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if len(seen) != total {
		t.Fatalf("distinct messages %d, want %d", len(seen), total)
	}
	for id, n := range seen {
		if n != 1 {
			t.Fatalf("%s delivered %d times", id, n)
		}
	}
}
