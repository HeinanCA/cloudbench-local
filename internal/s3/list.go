package s3

import (
	"encoding/base64"
	"encoding/xml"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

type contentsXML struct {
	Key          string
	LastModified string
	ETag         string
	Size         int
	StorageClass string
}

type listResultXML struct {
	XMLName               xml.Name `xml:"http://s3.amazonaws.com/doc/2006-03-01/ ListBucketResult"`
	Name                  string
	Prefix                string
	Delimiter             string `xml:",omitempty"`
	StartAfter            string `xml:",omitempty"`
	EncodingType          string `xml:",omitempty"`
	MaxKeys               int
	KeyCount              int
	IsTruncated           bool
	ContinuationToken     string `xml:",omitempty"`
	NextContinuationToken string `xml:",omitempty"`
	Contents              []contentsXML
	CommonPrefixes        []struct{ Prefix string }
}

// listEncoder returns the key encoder for an encoding-type value: "" keeps
// keys raw, "url" percent-encodes them (spaces as %20, "/" left readable).
func listEncoder(encodingType string) (func(string) string, *s3Error) {
	switch encodingType {
	case "":
		return func(s string) string { return s }, nil
	case "url":
		return func(s string) string {
			s = strings.ReplaceAll(url.QueryEscape(s), "+", "%20")
			return strings.ReplaceAll(s, "%2F", "/")
		}, nil
	}
	return nil, badArgument("Invalid Encoding Method specified in Request")
}

// listParams are the validated ListObjectsV2 query parameters.
type listParams struct {
	maxKeys           int
	startAfter, after string // after is the effective cursor (token wins over start-after)
	token             string
	enc               func(string) string
	encodingType      string
}

func parseListParams(q url.Values) (listParams, *s3Error) {
	p := listParams{maxKeys: MaxKeys, startAfter: q.Get("start-after"), token: q.Get("continuation-token")}
	if v := q.Get("max-keys"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			return p, badArgument("Provided max-keys not an integer or within integer range")
		}
		p.maxKeys = min(n, MaxKeys)
	}
	var e *s3Error
	if p.enc, e = listEncoder(q.Get("encoding-type")); e != nil {
		return p, e
	}
	p.encodingType = q.Get("encoding-type")
	p.after = p.startAfter
	if p.token != "" {
		dec, err := base64.RawURLEncoding.DecodeString(p.token)
		if err != nil {
			return p, badArgument("The continuation token provided is incorrect")
		}
		p.after = string(dec)
	}
	return p, nil
}

// listObjects implements ListObjectsV2: prefix, delimiter, max-keys, continuation-token.
func (s *Server) listObjects(w http.ResponseWriter, r *http.Request, bkt string) *s3Error {
	q := r.URL.Query()
	lp, e := parseListParams(q)
	if e != nil {
		return e
	}
	enc, maxKeys, after := lp.enc, lp.maxKeys, lp.after
	prefix, delim := q.Get("prefix"), q.Get("delimiter")
	keys, objs, e := s.sortedKeys(bkt, prefix)
	if e != nil {
		return e
	}
	res := listResultXML{Name: bkt, Prefix: enc(prefix), Delimiter: enc(delim), StartAfter: enc(lp.startAfter), MaxKeys: maxKeys, ContinuationToken: lp.token, EncodingType: lp.encodingType}
	var lastPrefix, lastScanned string
	for _, k := range keys {
		if k <= after {
			continue
		}
		entry, isPrefix := k, false
		if delim != "" {
			if i := strings.Index(k[len(prefix):], delim); i >= 0 {
				entry, isPrefix = k[:len(prefix)+i+len(delim)], true
			}
		}
		if isPrefix && entry == lastPrefix {
			lastScanned = k
			continue
		}
		if res.KeyCount == maxKeys {
			res.IsTruncated = maxKeys > 0
			break
		}
		res.KeyCount++
		lastScanned = k
		if isPrefix {
			lastPrefix = entry
			res.CommonPrefixes = append(res.CommonPrefixes, struct{ Prefix string }{enc(entry)})
			continue
		}
		o := objs[k]
		res.Contents = append(res.Contents, contentsXML{enc(k), o.modified.Format(timeFormat), o.etag, len(o.data), "STANDARD"})
	}
	if res.IsTruncated {
		res.NextContinuationToken = base64.RawURLEncoding.EncodeToString([]byte(lastScanned))
	}
	writeXML(w, http.StatusOK, res)
	return nil
}
