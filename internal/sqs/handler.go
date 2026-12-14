package sqs

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
)

const (
	contentType = "application/x-amz-json-1.0"
	// TargetPrefix starts the X-Amz-Target header of every SQS request.
	TargetPrefix = "AmazonSQS."
	pollInterval = 20 * time.Millisecond
)

type apiError struct{ code, msg string }

func newAPIError(code, msg string) error { return &apiError{code: code, msg: msg} }
func (e *apiError) Error() string        { return e.code + ": " + e.msg }

type opFunc func(ctx context.Context, host string, raw []byte) (any, error)

func (s *Server) ops() map[string]opFunc {
	return map[string]opFunc{
		"CreateQueue":             s.opCreateQueue,
		"GetQueueUrl":             s.opGetQueueURL,
		"ListQueues":              s.opListQueues,
		"DeleteQueue":             s.opDeleteQueue,
		"SendMessage":             s.opSendMessage,
		"ReceiveMessage":          s.opReceiveMessage,
		"DeleteMessage":           s.opDeleteMessage,
		"ChangeMessageVisibility": s.opChangeVisibility,
		"GetQueueAttributes":      s.opGetAttributes,
		"PurgeQueue":              s.opPurgeQueue,
	}
}

// ServeHTTP handles one AWS JSON 1.0 request. Signatures are not verified.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	op := strings.TrimPrefix(r.Header.Get("X-Amz-Target"), TargetPrefix)
	fn, ok := s.ops()[op]
	if !ok {
		writeError(w, newAPIError("InvalidAction", "The action "+op+" is not valid for this endpoint."))
		return
	}
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, MaxRequestBytes))
	if err != nil {
		writeError(w, newAPIError("InvalidParameterValue", "Request body unreadable or too large."))
		return
	}
	out, err := fn(r.Context(), r.Host, raw)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, out)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", contentType)
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v) // client gone: nothing useful to do
}

func writeError(w http.ResponseWriter, err error) {
	var ae *apiError
	if !errors.As(err, &ae) {
		ae = &apiError{code: "InternalFailure", msg: err.Error()}
	}
	writeJSON(w, http.StatusBadRequest, map[string]string{
		"__type":  "com.amazonaws.sqs#" + ae.code,
		"message": ae.msg,
	})
}

func decode[T any](raw []byte) (T, error) {
	var v T
	if len(raw) == 0 {
		return v, nil
	}
	if err := json.Unmarshal(raw, &v); err != nil {
		return v, newAPIError("InvalidParameterValue", "Malformed JSON request: "+err.Error())
	}
	return v, nil
}

func queueName(url string) (string, error) {
	name := url[strings.LastIndex(url, "/")+1:]
	if name == "" {
		return "", newAPIError("MissingParameter", "The request must contain the parameter QueueUrl.")
	}
	return name, nil
}

func queueURL(host, name string) string {
	return "http://" + host + "/" + accountID + "/" + name
}

// intInRange validates an optional integer parameter, returning def if absent.
func intInRange(p *int, param string, lo, hi, def int) (int, error) {
	if p == nil {
		return def, nil
	}
	if *p < lo || *p > hi {
		return 0, newAPIError("InvalidParameterValue", "Value "+strconv.Itoa(*p)+" for parameter "+param+
			" is invalid. Reason: must be between "+strconv.Itoa(lo)+" and "+strconv.Itoa(hi)+".")
	}
	return *p, nil
}

type urlRequest struct {
	QueueURL string `json:"QueueUrl"`
}

func (s *Server) opCreateQueue(_ context.Context, host string, raw []byte) (any, error) {
	req, err := decode[struct {
		QueueName  string
		Attributes map[string]string
		Tags       map[string]string `json:"tags"`
	}](raw)
	if err != nil {
		return nil, err
	}
	for k := range req.Attributes {
		if k != "VisibilityTimeout" {
			return nil, unsupported("queue attribute " + k)
		}
	}
	if len(req.Tags) > 0 {
		return nil, unsupported("queue tags")
	}
	vis := DefaultVisibilityTimeout
	if v, ok := req.Attributes["VisibilityTimeout"]; ok {
		n, convErr := strconv.Atoi(v)
		if vis, err = intInRange(&n, "VisibilityTimeout", 0, MaxVisibilityTimeout, 0); convErr != nil || err != nil {
			return nil, newAPIError("InvalidAttributeValue", "Invalid value for the parameter VisibilityTimeout.")
		}
	}
	if err := s.createQueue(req.QueueName, vis); err != nil {
		return nil, err
	}
	return map[string]string{"QueueUrl": queueURL(host, req.QueueName)}, nil
}

func (s *Server) opGetQueueURL(_ context.Context, host string, raw []byte) (any, error) {
	req, err := decode[struct{ QueueName string }](raw)
	if err != nil {
		return nil, err
	}
	if err := s.hasQueue(req.QueueName); err != nil {
		return nil, err
	}
	return map[string]string{"QueueUrl": queueURL(host, req.QueueName)}, nil
}

func (s *Server) opListQueues(_ context.Context, host string, raw []byte) (any, error) {
	req, err := decode[struct{ QueueNamePrefix string }](raw)
	if err != nil {
		return nil, err
	}
	urls := []string{}
	for _, n := range s.listQueues(req.QueueNamePrefix) {
		urls = append(urls, queueURL(host, n))
	}
	return map[string]any{"QueueUrls": urls}, nil
}

// withQueue decodes a request that carries QueueUrl and passes the name on.
func withQueue[T any](raw []byte, urlOf func(T) string, f func(name string, req T) (any, error)) (any, error) {
	req, err := decode[T](raw)
	if err != nil {
		return nil, err
	}
	name, err := queueName(urlOf(req))
	if err != nil {
		return nil, err
	}
	return f(name, req)
}

func (s *Server) opDeleteQueue(_ context.Context, _ string, raw []byte) (any, error) {
	return withQueue(raw, func(r urlRequest) string { return r.QueueURL }, func(n string, _ urlRequest) (any, error) {
		return struct{}{}, s.deleteQueue(n)
	})
}

func (s *Server) opPurgeQueue(_ context.Context, _ string, raw []byte) (any, error) {
	return withQueue(raw, func(r urlRequest) string { return r.QueueURL }, func(n string, _ urlRequest) (any, error) {
		return struct{}{}, s.purge(n)
	})
}

func (s *Server) opGetAttributes(_ context.Context, _ string, raw []byte) (any, error) {
	return withQueue(raw, func(r urlRequest) string { return r.QueueURL }, func(n string, _ urlRequest) (any, error) {
		attrs, err := s.attributes(n)
		if err != nil {
			return nil, err
		}
		return map[string]any{"Attributes": attrs}, nil
	})
}

type sendRequest struct {
	QueueURL                string `json:"QueueUrl"`
	MessageBody             string
	DelaySeconds            *int
	MessageAttributes       map[string]json.RawMessage
	MessageSystemAttributes map[string]json.RawMessage
	MessageGroupID          string `json:"MessageGroupId"`
	MessageDeduplicationID  string `json:"MessageDeduplicationId"`
}

// unsupported is the error for accepted-by-AWS fields this emulator does not model.
func unsupported(what string) error {
	return newAPIError("InvalidParameterValue", what+" is not supported by this emulator.")
}

func (r sendRequest) unsupportedField() string {
	switch {
	case r.DelaySeconds != nil && *r.DelaySeconds != 0:
		return "DelaySeconds"
	case len(r.MessageAttributes) > 0:
		return "MessageAttributes"
	case len(r.MessageSystemAttributes) > 0:
		return "MessageSystemAttributes"
	case r.MessageGroupID != "" || r.MessageDeduplicationID != "":
		return "FIFO message fields"
	}
	return ""
}

func (s *Server) opSendMessage(_ context.Context, _ string, raw []byte) (any, error) {
	return withQueue(raw, func(r sendRequest) string { return r.QueueURL }, func(n string, r sendRequest) (any, error) {
		if f := r.unsupportedField(); f != "" {
			return nil, unsupported(f)
		}
		if r.MessageBody == "" {
			return nil, newAPIError("MissingParameter", "The request must contain the parameter MessageBody.")
		}
		if len(r.MessageBody) > MaxMessageBytes {
			return nil, newAPIError("InvalidParameterValue", "One or more parameters are invalid. Reason: Message must be shorter than 262144 bytes.")
		}
		id, sum, err := s.send(n, r.MessageBody)
		if err != nil {
			return nil, err
		}
		return map[string]string{"MessageId": id, "MD5OfMessageBody": sum}, nil
	})
}

type handleRequest struct {
	QueueURL          string `json:"QueueUrl"`
	ReceiptHandle     string
	VisibilityTimeout *int
}

func (s *Server) opDeleteMessage(_ context.Context, _ string, raw []byte) (any, error) {
	return withQueue(raw, func(r handleRequest) string { return r.QueueURL }, func(n string, r handleRequest) (any, error) {
		if r.ReceiptHandle == "" {
			return nil, newAPIError("MissingParameter", "The request must contain the parameter ReceiptHandle.")
		}
		return struct{}{}, s.deleteMessage(n, r.ReceiptHandle)
	})
}

func (s *Server) opChangeVisibility(_ context.Context, _ string, raw []byte) (any, error) {
	return withQueue(raw, func(r handleRequest) string { return r.QueueURL }, func(n string, r handleRequest) (any, error) {
		if r.VisibilityTimeout == nil {
			return nil, newAPIError("MissingParameter", "The request must contain the parameter VisibilityTimeout.")
		}
		vt, err := intInRange(r.VisibilityTimeout, "VisibilityTimeout", 0, MaxVisibilityTimeout, 0)
		if err != nil {
			return nil, err
		}
		return struct{}{}, s.changeVisibility(n, r.ReceiptHandle, vt)
	})
}

type receiveRequest struct {
	QueueURL            string `json:"QueueUrl"`
	MaxNumberOfMessages *int
	VisibilityTimeout   *int
	WaitTimeSeconds     *int
}

func (s *Server) opReceiveMessage(ctx context.Context, _ string, raw []byte) (any, error) {
	return withQueue(raw, func(r receiveRequest) string { return r.QueueURL }, func(n string, r receiveRequest) (any, error) {
		max, err := intInRange(r.MaxNumberOfMessages, "MaxNumberOfMessages", 1, MaxReceiveMessages, 1)
		if err != nil {
			return nil, err
		}
		vis, err := intInRange(r.VisibilityTimeout, "VisibilityTimeout", 0, MaxVisibilityTimeout, -1)
		if err != nil {
			return nil, err
		}
		wait, err := intInRange(r.WaitTimeSeconds, "WaitTimeSeconds", 0, MaxWaitSeconds, 0)
		if err != nil {
			return nil, err
		}
		msgs, err := s.longPoll(ctx, n, max, vis, time.Duration(wait)*time.Second)
		if err != nil {
			return nil, err
		}
		return receiveResponse(msgs), nil
	})
}

// longPoll retries receive until a message arrives, wait elapses or ctx ends.
// shortcut: polling every 20ms, switch to a per-queue signal if idle CPU matters.
func (s *Server) longPoll(ctx context.Context, name string, max, vis int, wait time.Duration) ([]received, error) {
	deadline := time.Now().Add(wait)
	for {
		msgs, err := s.receive(name, max, vis)
		if err != nil || len(msgs) > 0 || !time.Now().Before(deadline) {
			return msgs, err
		}
		select {
		case <-ctx.Done():
			return nil, nil
		case <-time.After(pollInterval):
		}
	}
}

func receiveResponse(msgs []received) map[string]any {
	if len(msgs) == 0 {
		return map[string]any{}
	}
	out := make([]map[string]string, 0, len(msgs))
	for _, m := range msgs {
		out = append(out, map[string]string{
			"MessageId": m.ID, "ReceiptHandle": m.Receipt, "MD5OfBody": m.MD5, "Body": m.Body,
		})
	}
	return map[string]any{"Messages": out}
}
