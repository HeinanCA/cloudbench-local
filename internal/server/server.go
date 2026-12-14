// Package server routes requests to the SQS and S3 emulators.
package server

import (
	"net/http"
	"strings"

	"cloudbench/internal/s3"
	"cloudbench/internal/sqs"
)

// New returns the combined router: an X-Amz-Target of "AmazonSQS.*" goes to
// SQS, everything else is treated as path-style S3.
func New() http.Handler {
	sqsSrv, s3Srv := sqs.New(), s3.New()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.Header.Get("X-Amz-Target"), sqs.TargetPrefix) {
			sqsSrv.ServeHTTP(w, r)
			return
		}
		s3Srv.ServeHTTP(w, r)
	})
}
