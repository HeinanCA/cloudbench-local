package s3

import (
	"crypto/md5"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
)

const (
	timeFormat         = "2006-01-02T15:04:05.000Z"
	defaultContentType = "binary/octet-stream" // S3's default when PutObject has none
)

// ServeHTTP routes path-style S3 requests. Signatures are not verified.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if e := rejectVirtualHosted(r); e != nil {
		writeError(w, r, e)
		return
	}
	bkt, key := splitPath(r.URL.Path)
	switch {
	case bkt == "":
		s.serviceOp(w, r)
	case key == "":
		if e := rejectUnsupported(r, r.Method == http.MethodGet); e != nil {
			writeError(w, r, e)
			return
		}
		s.bucketOp(w, r, bkt)
	default:
		if e := rejectUnsupported(r, false); e != nil {
			writeError(w, r, e)
			return
		}
		s.objectOp(w, r, bkt, key)
	}
}

func splitPath(p string) (bucket, key string) {
	p = strings.TrimPrefix(p, "/")
	bucket, key, _ = strings.Cut(p, "/")
	return bucket, key
}

func (s *Server) serviceOp(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, r, errMethod)
		return
	}
	type bucketXML struct {
		Name         string
		CreationDate string
	}
	var res struct {
		XMLName xml.Name `xml:"http://s3.amazonaws.com/doc/2006-03-01/ ListAllMyBucketsResult"`
		Owner   struct{ ID, DisplayName string }
		Buckets struct {
			Bucket []bucketXML
		}
	}
	res.Owner.ID, res.Owner.DisplayName = "cloudbench", "cloudbench"
	for _, b := range s.listBuckets() {
		res.Buckets.Bucket = append(res.Buckets.Bucket, bucketXML{b.Name, b.Created.Format(timeFormat)})
	}
	writeXML(w, http.StatusOK, res)
}

func (s *Server) bucketOp(w http.ResponseWriter, r *http.Request, bkt string) {
	var e *s3Error
	switch r.Method {
	case http.MethodPut:
		if !validBucketName(bkt) {
			e = errBadBucketName
		} else if e = s.createBucket(bkt); e == nil {
			w.Header().Set("Location", "/"+bkt)
			w.WriteHeader(http.StatusOK)
		}
	case http.MethodHead:
		if e = s.hasBucket(bkt); e == nil {
			w.WriteHeader(http.StatusOK)
		}
	case http.MethodDelete:
		if e = s.deleteBucket(bkt); e == nil {
			w.WriteHeader(http.StatusNoContent)
		}
	case http.MethodGet:
		e = s.listObjects(w, r, bkt)
	default:
		e = errMethod
	}
	if e != nil {
		writeError(w, r, e)
	}
}

func (s *Server) objectOp(w http.ResponseWriter, r *http.Request, bkt, key string) {
	var e *s3Error
	switch r.Method {
	case http.MethodPut:
		e = s.handlePut(w, r, bkt, key)
	case http.MethodGet, http.MethodHead:
		e = s.handleGet(w, r, bkt, key)
	case http.MethodDelete:
		if e = s.deleteObject(bkt, key); e == nil {
			w.WriteHeader(http.StatusNoContent)
		}
	default:
		e = errMethod
	}
	if e != nil {
		writeError(w, r, e)
	}
}

func (s *Server) handlePut(w http.ResponseWriter, r *http.Request, bkt, key string) *s3Error {
	if e := s.hasBucket(bkt); e != nil {
		return e
	}
	data, e := s.readBody(w, r)
	if e != nil {
		return e
	}
	sum := md5.Sum(data)
	etag := `"` + hex.EncodeToString(sum[:]) + `"`
	ctype := r.Header.Get("Content-Type")
	if ctype == "" {
		ctype = defaultContentType
	}
	obj := &object{data: data, etag: etag, contentType: ctype, modified: time.Now().UTC()}
	if e := s.putObject(bkt, key, obj); e != nil {
		return e
	}
	w.Header().Set("ETag", etag)
	w.WriteHeader(http.StatusOK)
	return nil
}

// readBody reads the request body, decoding aws-chunked framing, bounded by MaxBodyBytes.
func (s *Server) readBody(w http.ResponseWriter, r *http.Request) ([]byte, *s3Error) {
	var data []byte
	var err error
	chunked := isAWSChunked(r.Header.Get("Content-Encoding"), r.Header.Get("X-Amz-Content-Sha256"))
	if chunked {
		// The limit applies to the decoded size, enforced by the decoder.
		data, err = decodeAWSChunked(r.Body, s.MaxBodyBytes)
	} else {
		data, err = io.ReadAll(http.MaxBytesReader(w, r.Body, s.MaxBodyBytes))
	}
	var tooBig *http.MaxBytesError
	switch {
	case errors.As(err, &tooBig), errors.Is(err, errChunkedLimit):
		return nil, errTooLarge
	case err != nil:
		return nil, errIncomplete
	}
	if want := r.Header.Get("X-Amz-Decoded-Content-Length"); chunked && want != "" {
		if n, convErr := strconv.Atoi(want); convErr != nil || n != len(data) {
			return nil, errIncomplete
		}
	}
	return data, nil
}

func (s *Server) handleGet(w http.ResponseWriter, r *http.Request, bkt, key string) *s3Error {
	obj, e := s.getObject(bkt, key)
	if e != nil {
		return e
	}
	h := w.Header()
	h.Set("ETag", obj.etag)
	h.Set("Last-Modified", obj.modified.Format(http.TimeFormat))
	h.Set("Accept-Ranges", "bytes")
	if obj.contentType != "" {
		h.Set("Content-Type", obj.contentType)
	}
	status, body := http.StatusOK, obj.data
	if spec := r.Header.Get("Range"); spec != "" {
		start, end, ok := parseRange(spec, int64(len(obj.data)))
		if !ok {
			h.Set("Content-Range", "bytes */"+strconv.Itoa(len(obj.data)))
			return errBadRange
		}
		status, body = http.StatusPartialContent, obj.data[start:end+1]
		h.Set("Content-Range", "bytes "+strconv.FormatInt(start, 10)+"-"+strconv.FormatInt(end, 10)+"/"+strconv.Itoa(len(obj.data)))
	}
	h.Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(status)
	if r.Method != http.MethodHead {
		_, _ = w.Write(body)
	}
	return nil
}

// parseRange handles one "bytes=a-b", "bytes=a-" or "bytes=-n" spec.
// ok is false for unsatisfiable or unsupported (multi-range, malformed) specs.
func parseRange(spec string, size int64) (start, end int64, ok bool) {
	v, found := strings.CutPrefix(spec, "bytes=")
	first, last, hasDash := strings.Cut(v, "-")
	if !found || !hasDash || strings.Contains(v, ",") || size == 0 {
		return 0, 0, false
	}
	var err1, err2 error
	switch {
	case first == "": // suffix: last n bytes
		var n int64
		if n, err2 = strconv.ParseInt(last, 10, 64); err2 != nil || n <= 0 {
			return 0, 0, false
		}
		start, end = max(size-n, 0), size-1
	default:
		start, err1 = strconv.ParseInt(first, 10, 64)
		end = size - 1
		if last != "" {
			end, err2 = strconv.ParseInt(last, 10, 64)
		}
		if err1 != nil || err2 != nil || start < 0 || start >= size || end < start {
			return 0, 0, false
		}
		end = min(end, size-1)
	}
	return start, end, true
}

func writeXML(w http.ResponseWriter, status int, v any) {
	b, err := xml.Marshal(v)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(status)
	_, _ = w.Write([]byte(xml.Header))
	_, _ = w.Write(b)
}
