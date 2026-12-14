package s3

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/xml"
	"net/http"
)

type s3Error struct {
	Status  int
	Code    string
	Message string
}

var (
	errNoBucket       = &s3Error{http.StatusNotFound, "NoSuchBucket", "The specified bucket does not exist."}
	errNoKey          = &s3Error{http.StatusNotFound, "NoSuchKey", "The specified key does not exist."}
	errBucketOwned    = &s3Error{http.StatusConflict, "BucketAlreadyOwnedByYou", "Your previous request to create the named bucket succeeded and you already own it."}
	errBucketNotEmpty = &s3Error{http.StatusConflict, "BucketNotEmpty", "The bucket you tried to delete is not empty."}
	errBadBucketName  = &s3Error{http.StatusBadRequest, "InvalidBucketName", "The specified bucket is not valid."}
	errBadRange       = &s3Error{http.StatusRequestedRangeNotSatisfiable, "InvalidRange", "The requested range is not satisfiable."}
	errTooLarge       = &s3Error{http.StatusRequestEntityTooLarge, "EntityTooLarge", "Your proposed upload exceeds the maximum allowed size."}
	errIncomplete     = &s3Error{http.StatusBadRequest, "IncompleteBody", "The request body is malformed or shorter than declared."}
	errMethod         = &s3Error{http.StatusMethodNotAllowed, "MethodNotAllowed", "The specified method is not allowed against this resource."}
)

func badArgument(msg string) *s3Error {
	return &s3Error{http.StatusBadRequest, "InvalidArgument", msg}
}

type errorBody struct {
	XMLName   xml.Name `xml:"Error"`
	Code      string
	Message   string
	Resource  string
	RequestID string `xml:"RequestId"`
}

func writeError(w http.ResponseWriter, r *http.Request, e *s3Error) {
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(e.Status)
	if r.Method == http.MethodHead {
		return
	}
	b, err := xml.Marshal(errorBody{Code: e.Code, Message: e.Message, Resource: r.URL.Path, RequestID: requestID()})
	if err != nil {
		return
	}
	_, _ = w.Write([]byte(xml.Header))
	_, _ = w.Write(b)
}

func requestID() string {
	b := make([]byte, 8)
	if _, err := rand.Read(b); err != nil {
		return "0000000000000000"
	}
	return hex.EncodeToString(b)
}
