package s3

import (
	"encoding/xml"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

type env struct {
	t   *testing.T
	url string
	srv *Server
}

func newEnv(t *testing.T) *env {
	t.Helper()
	srv := New()
	ts := httptest.NewServer(srv)
	t.Cleanup(ts.Close)
	return &env{t: t, url: ts.URL, srv: srv}
}

func (e *env) do(method, path, body string, hdr map[string]string) (*http.Response, string) {
	e.t.Helper()
	req, err := http.NewRequest(method, e.url+path, strings.NewReader(body))
	if err != nil {
		e.t.Fatal(err)
	}
	for k, v := range hdr {
		if k == "Host" {
			req.Host = v
			continue
		}
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		e.t.Fatal(err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		e.t.Fatal(err)
	}
	return resp, string(b)
}

func (e *env) expect(method, path, body string, hdr map[string]string, status int) (*http.Response, string) {
	e.t.Helper()
	resp, b := e.do(method, path, body, hdr)
	if resp.StatusCode != status {
		e.t.Fatalf("%s %s: status %d, want %d, body %q", method, path, resp.StatusCode, status, b)
	}
	return resp, b
}

func (e *env) expectErr(method, path string, status int, code string) {
	e.t.Helper()
	_, b := e.expect(method, path, "", nil, status)
	if method != http.MethodHead && !strings.Contains(b, "<Code>"+code+"</Code>") {
		e.t.Fatalf("%s %s: body %q lacks code %s", method, path, b, code)
	}
}

func TestBucketLifecycle(t *testing.T) {
	e := newEnv(t)
	e.expect("PUT", "/my-bucket", "", nil, 200)
	e.expectErr("PUT", "/my-bucket", 409, "BucketAlreadyOwnedByYou")
	e.expect("HEAD", "/my-bucket", "", nil, 200)
	e.expectErr("HEAD", "/nope-bucket", 404, "NoSuchBucket")
	e.expectErr("PUT", "/Bad_Bucket", 400, "InvalidBucketName")
	_, list := e.expect("GET", "/", "", nil, 200)
	if !strings.Contains(list, "<Name>my-bucket</Name>") || !strings.Contains(list, "<ListAllMyBucketsResult") {
		t.Fatalf("ListBuckets = %s", list)
	}
	e.expect("PUT", "/my-bucket/k", "v", nil, 200)
	e.expectErr("DELETE", "/my-bucket", 409, "BucketNotEmpty")
	e.expect("DELETE", "/my-bucket/k", "", nil, 204)
	e.expect("DELETE", "/my-bucket", "", nil, 204)
	e.expectErr("DELETE", "/my-bucket", 404, "NoSuchBucket")
}

func TestObjectRoundTrip(t *testing.T) {
	e := newEnv(t)
	e.expect("PUT", "/bkt", "", nil, 200)
	resp, _ := e.expect("PUT", "/bkt/dir/hello.txt", "hello world", map[string]string{"Content-Type": "text/plain"}, 200)
	const etag = `"5eb63bbbe01eeed093cb22bb8f5acdc3"`
	if resp.Header.Get("ETag") != etag {
		t.Fatalf("PUT ETag = %q", resp.Header.Get("ETag"))
	}
	resp, body := e.expect("GET", "/bkt/dir/hello.txt", "", nil, 200)
	if body != "hello world" || resp.Header.Get("ETag") != etag || resp.Header.Get("Content-Type") != "text/plain" {
		t.Fatalf("GET = %q %v", body, resp.Header)
	}
	resp, body = e.expect("HEAD", "/bkt/dir/hello.txt", "", nil, 200)
	if body != "" || resp.Header.Get("Content-Length") != "11" {
		t.Fatalf("HEAD = %q %v", body, resp.Header)
	}
	e.expectErr("GET", "/bkt/missing", 404, "NoSuchKey")
	e.expectErr("GET", "/nobucket/k", 404, "NoSuchBucket")
	e.expect("DELETE", "/bkt/missing", "", nil, 204)
	e.expect("DELETE", "/bkt/dir/hello.txt", "", nil, 204)
	e.expectErr("GET", "/bkt/dir/hello.txt", 404, "NoSuchKey")
}

func TestRange(t *testing.T) {
	e := newEnv(t)
	e.expect("PUT", "/bkt", "", nil, 200)
	e.expect("PUT", "/bkt/n", "0123456789", nil, 200)
	cases := []struct {
		rng, body, crange string
		status            int
	}{
		{"bytes=2-5", "2345", "bytes 2-5/10", 206},
		{"bytes=7-", "789", "bytes 7-9/10", 206},
		{"bytes=-3", "789", "bytes 7-9/10", 206},
		{"bytes=5-100", "56789", "bytes 5-9/10", 206},
		{"bytes=20-", "", "", 416},
	}
	for _, c := range cases {
		resp, body := e.do("GET", "/bkt/n", "", map[string]string{"Range": c.rng})
		if resp.StatusCode != c.status || (c.status == 206 && (body != c.body || resp.Header.Get("Content-Range") != c.crange)) {
			t.Errorf("%s: %d %q %q", c.rng, resp.StatusCode, body, resp.Header.Get("Content-Range"))
		}
		if c.status == 416 && !strings.Contains(body, "<Code>InvalidRange</Code>") {
			t.Errorf("%s: body %q", c.rng, body)
		}
	}
}

type listResult struct {
	Prefix      string   `xml:"Prefix"`
	KeyCount    int      `xml:"KeyCount"`
	IsTruncated bool     `xml:"IsTruncated"`
	NextToken   string   `xml:"NextContinuationToken"`
	Keys        []string `xml:"Contents>Key"`
	Prefixes    []string `xml:"CommonPrefixes>Prefix"`
}

func (e *env) list(query string) listResult {
	e.t.Helper()
	_, b := e.expect("GET", "/bkt?list-type=2&"+query, "", nil, 200)
	var r listResult
	if err := xml.Unmarshal([]byte(b), &r); err != nil {
		e.t.Fatalf("bad list xml: %v: %s", err, b)
	}
	return r
}

func seed(e *env, keys ...string) {
	e.expect("PUT", "/bkt", "", nil, 200)
	for _, k := range keys {
		e.expect("PUT", "/bkt/"+k, "x", nil, 200)
	}
}

func TestListDelimiterAndPrefix(t *testing.T) {
	e := newEnv(t)
	seed(e, "c", "b/1", "a/2", "a/1")
	r := e.list("delimiter=/")
	if strings.Join(r.Keys, ",") != "c" || strings.Join(r.Prefixes, ",") != "a/,b/" || r.KeyCount != 3 {
		t.Fatalf("delimiter list = %+v", r)
	}
	r = e.list("prefix=a/")
	if strings.Join(r.Keys, ",") != "a/1,a/2" || r.Prefix != "a/" {
		t.Fatalf("prefix list = %+v", r)
	}
}

func TestListPagination(t *testing.T) {
	e := newEnv(t)
	seed(e, "e", "d", "c", "b", "a")
	var got []string
	token := ""
	for pages := 0; pages < 10; pages++ {
		q := "max-keys=2"
		if token != "" {
			q += "&continuation-token=" + token
		}
		r := e.list(q)
		if len(r.Keys) > 2 {
			t.Fatalf("page too big: %+v", r)
		}
		got = append(got, r.Keys...)
		if !r.IsTruncated {
			break
		}
		token = r.NextToken
	}
	if strings.Join(got, ",") != "a,b,c,d,e" {
		t.Fatalf("paginated keys = %v", got)
	}
}

func TestListPaginationWithCommonPrefixes(t *testing.T) {
	e := newEnv(t)
	seed(e, "a/1", "a/2", "a/3", "b/1", "c")
	r := e.list("delimiter=/&max-keys=1")
	if len(r.Prefixes) != 1 || r.Prefixes[0] != "a/" || !r.IsTruncated {
		t.Fatalf("page1 = %+v", r)
	}
	r = e.list("delimiter=/&max-keys=1&continuation-token=" + r.NextToken)
	if len(r.Prefixes) != 1 || r.Prefixes[0] != "b/" {
		t.Fatalf("page2 = %+v", r)
	}
}

func TestAWSChunkedSigned(t *testing.T) {
	e := newEnv(t)
	e.expect("PUT", "/bkt", "", nil, 200)
	body := "5;chunk-signature=aaaa\r\nhello\r\n6;chunk-signature=bbbb\r\n world\r\n0;chunk-signature=cccc\r\n\r\n"
	resp, _ := e.expect("PUT", "/bkt/signed", body, map[string]string{
		"Content-Encoding":             "aws-chunked",
		"X-Amz-Content-Sha256":         "STREAMING-AWS4-HMAC-SHA256-PAYLOAD",
		"X-Amz-Decoded-Content-Length": "11",
	}, 200)
	if resp.Header.Get("ETag") != `"5eb63bbbe01eeed093cb22bb8f5acdc3"` {
		t.Fatalf("ETag = %q", resp.Header.Get("ETag"))
	}
	if _, got := e.expect("GET", "/bkt/signed", "", nil, 200); got != "hello world" {
		t.Fatalf("stored %q", got)
	}
}

func TestAWSChunkedUnsignedTrailer(t *testing.T) {
	e := newEnv(t)
	e.expect("PUT", "/bkt", "", nil, 200)
	body := "5\r\nhello\r\n6\r\n world\r\n0\r\nx-amz-checksum-crc32:AAAAAA==\r\n\r\n"
	e.expect("PUT", "/bkt/trailer", body, map[string]string{
		"Content-Encoding":             "aws-chunked",
		"X-Amz-Content-Sha256":         "STREAMING-UNSIGNED-PAYLOAD-TRAILER",
		"X-Amz-Trailer":                "x-amz-checksum-crc32",
		"X-Amz-Decoded-Content-Length": "11",
	}, 200)
	if _, got := e.expect("GET", "/bkt/trailer", "", nil, 200); got != "hello world" {
		t.Fatalf("stored %q", got)
	}
}

func TestAWSChunkedMalformed(t *testing.T) {
	e := newEnv(t)
	e.expect("PUT", "/bkt", "", nil, 200)
	hdr := map[string]string{"X-Amz-Content-Sha256": "STREAMING-UNSIGNED-PAYLOAD-TRAILER", "Content-Encoding": "aws-chunked"}
	_, b := e.expect("PUT", "/bkt/bad", "zz\r\nhello\r\n", hdr, 400)
	if !strings.Contains(b, "<Code>") {
		t.Fatalf("no xml error: %q", b)
	}
	e.expectErr("GET", "/bkt/bad", 404, "NoSuchKey")
}

func TestBodyLimit(t *testing.T) {
	e := newEnv(t)
	e.srv.MaxBodyBytes = 4
	e.expect("PUT", "/bkt", "", nil, 200)
	_, b := e.expect("PUT", "/bkt/big", "0123456789", nil, 413)
	if !strings.Contains(b, "<Code>EntityTooLarge</Code>") {
		t.Fatalf("body %q", b)
	}
	e.expect("PUT", "/bkt/ok", "0123", nil, 200)
}
