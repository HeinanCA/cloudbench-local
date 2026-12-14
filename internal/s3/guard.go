package s3

import (
	"net"
	"net/http"
	"net/url"
	"strings"
)

var errNotImplemented = &s3Error{http.StatusNotImplemented, "NotImplemented", "A header or query parameter you provided implies functionality that is not implemented."}

// SDKs append x-id=<Operation> to every call; it carries no behaviour.
const sdkOpQuery = "x-id"

var listV2Params = map[string]bool{
	"list-type": true, "prefix": true, "delimiter": true, "max-keys": true,
	"continuation-token": true, "start-after": true, "encoding-type": true,
	"fetch-owner": true, sdkOpQuery: true,
}

// rejectUnsupported returns errNotImplemented for requests that would
// otherwise be served as a different, plain operation (copy, tagging, ACLs,
// multipart, versioning, ListObjects V1, ...). Callers must run it before
// touching state.
func rejectUnsupported(r *http.Request, isBucketList bool) *s3Error {
	if len(r.Header.Values("X-Amz-Copy-Source")) > 0 {
		return errNotImplemented
	}
	q := r.URL.Query()
	if isBucketList {
		return rejectQuery(q, listV2Params, q.Get("list-type") == "2")
	}
	return rejectQuery(q, map[string]bool{sdkOpQuery: true}, true)
}

func rejectQuery(q url.Values, allowed map[string]bool, ok bool) *s3Error {
	if !ok {
		return errNotImplemented
	}
	for k := range q {
		if !allowed[k] {
			return errNotImplemented
		}
	}
	return nil
}

// rejectVirtualHosted returns errNotImplemented when the Host is a DNS name
// with more than one label (bkt.localhost, bkt.s3.amazonaws.com): such a
// request addresses a bucket by host, which this path-style server would
// misread as a key in a bucket named after the first path segment.
func rejectVirtualHosted(r *http.Request) *s3Error {
	host := r.Host
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	if net.ParseIP(host) != nil || !strings.Contains(strings.TrimSuffix(host, "."), ".") {
		return nil
	}
	return errNotImplemented
}
