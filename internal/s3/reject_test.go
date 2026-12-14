package s3

import (
	"net/http"
	"net/url"
	"runtime"
	"strings"
	"sync"
	"testing"
)

func TestUnsupportedRequestsRejectedWithoutStateChange(t *testing.T) {
	e := newEnv(t)
	e.expect("PUT", "/bkt", "", nil, 200)
	e.expect("PUT", "/bkt/obj", "original", nil, 200)
	cases := []struct {
		name, method, path string
		hdr                map[string]string
	}{
		{"copy source", "PUT", "/bkt/copy", map[string]string{"x-amz-copy-source": "/bkt/obj"}},
		{"put tagging", "PUT", "/bkt/obj?tagging", nil},
		{"put acl", "PUT", "/bkt/obj?acl", nil},
		{"upload part", "PUT", "/bkt/obj?partNumber=1&uploadId=x", nil},
		{"abort upload", "DELETE", "/bkt/obj?uploadId=x", nil},
		{"delete version", "DELETE", "/bkt/obj?versionId=x", nil},
		{"get object acl", "GET", "/bkt/obj?acl", nil},
		{"bucket location", "GET", "/bkt?location", nil},
		{"bucket versioning get", "GET", "/bkt?versioning", nil},
		{"bucket versioning put", "PUT", "/bkt?versioning", nil},
		{"list uploads", "GET", "/bkt?uploads", nil},
		{"list versions", "GET", "/bkt?versions", nil},
		{"list v1", "GET", "/bkt?prefix=a", nil},
		{"list v1 marker", "GET", "/bkt?marker=a", nil},
		{"list v2 plus subresource", "GET", "/bkt?list-type=2&acl", nil},
		{"delete bucket policy", "DELETE", "/bkt?policy", nil},
	}
	for _, c := range cases {
		resp, b := e.do(c.method, c.path, "x", c.hdr)
		if resp.StatusCode != 501 || !strings.Contains(b, "<Code>NotImplemented</Code>") {
			t.Errorf("%s: got %d %q", c.name, resp.StatusCode, b)
		}
	}
	if _, b := e.expect("GET", "/bkt/obj", "", nil, 200); b != "original" {
		t.Fatalf("object changed: %q", b)
	}
	e.expectErr("GET", "/bkt/copy", 404, "NoSuchKey")
	e.expect("GET", "/bkt?list-type=2&encoding-type=url&prefix=o", "", nil, 200)
	e.expect("PUT", "/bkt/obj?x-id=PutObject", "again", nil, 200)
}

func TestChunkedHugeSizeDoesNotPanicOrAllocate(t *testing.T) {
	if _, err := decodeAWSChunked(strings.NewReader("1\r\nA\r\n7fffffffffffffff\r\n"), 1<<20); err != errChunkedLimit {
		t.Fatalf("overflow err = %v", err)
	}
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, err := decodeAWSChunked(strings.NewReader("40000000\r\nshort"), 1<<40)
	runtime.ReadMemStats(&after)
	if err == nil {
		t.Fatal("expected error for truncated chunk")
	}
	if got := after.TotalAlloc - before.TotalAlloc; got > 64<<20 {
		t.Fatalf("allocated %d bytes from a header alone", got)
	}
}

func TestChunkedSizeMustBePlainHex(t *testing.T) {
	for _, in := range []string{"-0\r\n\r\n", "+5\r\nhello\r\n"} {
		if _, err := decodeAWSChunked(strings.NewReader(in), 100); err != errBadChunk {
			t.Errorf("%q: err = %v, want errBadChunk", in, err)
		}
	}
}

func TestChunkedLimitAppliesToDecodedSize(t *testing.T) {
	e := newEnv(t)
	e.srv.MaxBodyBytes = 12
	e.expect("PUT", "/bkt", "", nil, 200)
	hdr := map[string]string{"X-Amz-Content-Sha256": "STREAMING-UNSIGNED-PAYLOAD-TRAILER", "Content-Encoding": "aws-chunked"}
	e.expect("PUT", "/bkt/small", "a\r\n0123456789\r\n0\r\n\r\n", hdr, 200) // framed 24 > 12, decoded 10 <= 12
	_, b := e.expect("PUT", "/bkt/big", "14\r\n01234567890123456789\r\n0\r\n\r\n", hdr, 413)
	if !strings.Contains(b, "<Code>EntityTooLarge</Code>") {
		t.Fatalf("body %q", b)
	}
}

func TestDefaultContentType(t *testing.T) {
	e := newEnv(t)
	e.expect("PUT", "/bkt", "", nil, 200)
	e.expect("PUT", "/bkt/k", "<html>", nil, 200)
	for _, m := range []string{"GET", "HEAD"} {
		resp, _ := e.expect(m, "/bkt/k", "", nil, 200)
		if ct := resp.Header.Get("Content-Type"); ct != "binary/octet-stream" {
			t.Errorf("%s Content-Type = %q", m, ct)
		}
	}
}

func TestConcurrentAccessIsRaceFree(t *testing.T) {
	e := newEnv(t)
	e.expect("PUT", "/shared", "", nil, 200)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				e.do("PUT", "/shared/k", "v", nil)
				e.do("GET", "/shared/k", "", nil)
				e.do("GET", "/shared?list-type=2", "", nil)
				e.do("DELETE", "/shared/k", "", nil)
				e.do("PUT", "/churn", "", nil)
				e.do("DELETE", "/churn", "", nil)
			}
		}()
	}
	wg.Wait()
}

func TestVirtualHostedRequestsRejectedWithoutStateChange(t *testing.T) {
	for _, host := range []string{"bkt.localhost:4566", "bkt.s3.localhost.localstack.cloud:4566", "bkt.s3.amazonaws.com", "bkt.s3.us-east-1.amazonaws.com"} {
		e := newEnv(t)
		resp, b := e.do("PUT", "/file.txt", "body", map[string]string{"Host": host})
		if resp.StatusCode != 501 || !strings.Contains(b, "<Code>NotImplemented</Code>") {
			t.Errorf("%s: got %d %q", host, resp.StatusCode, b)
		}
		if _, b := e.expect("GET", "/", "", nil, 200); strings.Contains(b, "file.txt") {
			t.Errorf("%s: bucket created: %s", host, b)
		}
	}
	e := newEnv(t)
	for _, host := range []string{"localhost:4566", "127.0.0.1:4566", "[::1]:4566", "minio:9000"} {
		e.expect("PUT", "/ok"+strings.NewReplacer(".", "", ":", "", "[", "", "]", "").Replace(host), "", map[string]string{"Host": host}, 200)
	}
}

func TestEmptyCopySourceHeaderStillRejected(t *testing.T) {
	e := newEnv(t)
	e.expect("PUT", "/bkt", "", nil, 200)
	for _, name := range []string{"empty single", "empty first of duplicate"} {
		req, _ := http.NewRequest("PUT", e.url+"/bkt/copy", strings.NewReader("x"))
		req.Header["X-Amz-Copy-Source"] = []string{""}
		if name != "empty single" {
			req.Header["X-Amz-Copy-Source"] = []string{"", "/bkt/obj"}
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != 501 {
			t.Errorf("%s: got %d", name, resp.StatusCode)
		}
	}
	e.expectErr("GET", "/bkt/copy", 404, "NoSuchKey")
}

func TestListEncodingTypeURL(t *testing.T) {
	e := newEnv(t)
	e.expect("PUT", "/bkt", "", nil, 200)
	e.expect("PUT", "/bkt/d%20x/a%20b%01c", "payload", nil, 200)
	_, b := e.expect("GET", "/bkt?list-type=2&encoding-type=url&prefix=d%20x/&delimiter=/", "", nil, 200)
	if !strings.Contains(b, "<EncodingType>url</EncodingType>") || !strings.Contains(b, "<Key>d%20x/a%20b%01c</Key>") || !strings.Contains(b, "<Prefix>d%20x/</Prefix>") {
		t.Fatalf("not url-encoded: %q", b)
	}
	_, b = e.expect("GET", "/bkt?list-type=2&encoding-type=url&delimiter=/", "", nil, 200)
	if !strings.Contains(b, "<CommonPrefixes><Prefix>d%20x/</Prefix></CommonPrefixes>") {
		t.Fatalf("common prefix not encoded: %q", b)
	}
	// the listed key, once decoded, must GET
	key, err := url.PathUnescape("d%20x/a%20b%01c")
	if err != nil || key != "d x/a b\x01c" {
		t.Fatalf("decode: %q %v", key, err)
	}
	if _, b := e.expect("GET", "/bkt/d%20x/a%20b%01c", "", nil, 200); b != "payload" {
		t.Fatalf("get: %q", b)
	}
	// without encoding-type the key is raw and no EncodingType is emitted
	_, b = e.expect("GET", "/bkt?list-type=2", "", nil, 200)
	if strings.Contains(b, "EncodingType") || !strings.Contains(b, "<Key>d x/a b") {
		t.Fatalf("unexpected plain listing: %q", b)
	}
	e.expectErr("GET", "/bkt?list-type=2&encoding-type=base64", 400, "InvalidArgument")
}
