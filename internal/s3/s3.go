// Package s3 is an in-memory emulator of the S3 REST (path-style) protocol.
package s3

import (
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"
)

const (
	// DefaultMaxBodyBytes bounds a single PutObject body (and its decoded size).
	DefaultMaxBodyBytes = 64 << 20
	// MaxKeys is the ListObjectsV2 page cap.
	MaxKeys = 1000
	xmlNS   = "http://s3.amazonaws.com/doc/2006-03-01/"
)

var bucketNameRe = regexp.MustCompile(`^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$`)

func validBucketName(n string) bool {
	return bucketNameRe.MatchString(n) && !strings.Contains(n, "..")
}

type object struct {
	data        []byte
	etag        string
	contentType string
	modified    time.Time
}

type bucket struct {
	created time.Time
	objects map[string]*object
}

// Server is the in-memory S3 emulator. All state is guarded by mu.
type Server struct {
	// MaxBodyBytes is the request body limit for PutObject.
	MaxBodyBytes int64

	mu      sync.RWMutex
	buckets map[string]*bucket
}

// New returns an empty S3 server.
func New() *Server {
	return &Server{MaxBodyBytes: DefaultMaxBodyBytes, buckets: map[string]*bucket{}}
}

type bucketInfo struct {
	Name    string
	Created time.Time
}

func (s *Server) listBuckets() []bucketInfo {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]bucketInfo, 0, len(s.buckets))
	for n, b := range s.buckets {
		out = append(out, bucketInfo{n, b.created})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func (s *Server) createBucket(name string) *s3Error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.buckets[name]; ok {
		return errBucketOwned
	}
	s.buckets[name] = &bucket{created: time.Now().UTC(), objects: map[string]*object{}}
	return nil
}

func (s *Server) hasBucket(name string) *s3Error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if _, ok := s.buckets[name]; !ok {
		return errNoBucket
	}
	return nil
}

func (s *Server) deleteBucket(name string) *s3Error {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, ok := s.buckets[name]
	if !ok {
		return errNoBucket
	}
	if len(b.objects) > 0 {
		return errBucketNotEmpty
	}
	delete(s.buckets, name)
	return nil
}

func (s *Server) putObject(bkt, key string, o *object) *s3Error {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, ok := s.buckets[bkt]
	if !ok {
		return errNoBucket
	}
	b.objects[key] = o
	return nil
}

// getObject returns the stored object. Stored objects are never mutated, so
// callers may read data without holding the lock.
func (s *Server) getObject(bkt, key string) (*object, *s3Error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	b, ok := s.buckets[bkt]
	if !ok {
		return nil, errNoBucket
	}
	o, ok := b.objects[key]
	if !ok {
		return nil, errNoKey
	}
	return o, nil
}

func (s *Server) deleteObject(bkt, key string) *s3Error {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, ok := s.buckets[bkt]
	if !ok {
		return errNoBucket
	}
	delete(b.objects, key)
	return nil
}

// sortedKeys snapshots the bucket's keys with the prefix, in byte order.
func (s *Server) sortedKeys(bkt, prefix string) ([]string, map[string]*object, *s3Error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	b, ok := s.buckets[bkt]
	if !ok {
		return nil, nil, errNoBucket
	}
	keys := make([]string, 0, len(b.objects))
	objs := make(map[string]*object, len(b.objects))
	for k, o := range b.objects {
		if strings.HasPrefix(k, prefix) {
			keys = append(keys, k)
			objs[k] = o
		}
	}
	sort.Strings(keys)
	return keys, objs, nil
}
