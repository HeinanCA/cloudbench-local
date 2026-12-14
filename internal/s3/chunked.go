package s3

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
)

const maxChunkHeaderBytes = 4096

var (
	errBadChunk     = errors.New("malformed aws-chunked framing")
	errChunkedLimit = errors.New("decoded body exceeds limit")
)

// isAWSChunked reports whether the request body uses aws-chunked framing.
func isAWSChunked(contentEncoding, contentSHA string) bool {
	return strings.Contains(strings.ToLower(contentEncoding), "aws-chunked") ||
		strings.HasPrefix(contentSHA, "STREAMING-")
}

// decodeAWSChunked decodes "<hex-size>[;ext]\r\n<data>\r\n" frames up to the
// zero-size chunk. Anything after it (trailing checksum, trailer signature)
// is consumed and ignored; chunk signatures and checksums are not verified.
func decodeAWSChunked(r io.Reader, limit int64) ([]byte, error) {
	br := bufio.NewReader(r)
	var out bytes.Buffer
	for {
		size, err := readChunkSize(br)
		if err != nil {
			return nil, err
		}
		if size == 0 {
			_, _ = io.Copy(io.Discard, io.LimitReader(br, maxChunkHeaderBytes))
			return out.Bytes(), nil
		}
		if size > limit-int64(out.Len()) {
			return nil, errChunkedLimit
		}
		// CopyN grows the buffer only as data actually arrives.
		if _, err := io.CopyN(&out, br, size); err != nil {
			return nil, fmt.Errorf("%w: %w", errBadChunk, err)
		}
		if err := expectCRLF(br); err != nil {
			return nil, err
		}
	}
}

func readChunkSize(br *bufio.Reader) (int64, error) {
	line, err := br.ReadSlice('\n')
	if err != nil || len(line) > maxChunkHeaderBytes {
		return 0, errBadChunk
	}
	hexSize := strings.TrimSuffix(strings.TrimSuffix(string(line), "\n"), "\r")
	if i := strings.IndexByte(hexSize, ';'); i >= 0 {
		hexSize = hexSize[:i]
	}
	size, err := strconv.ParseUint(hexSize, 16, 63)
	if err != nil {
		return 0, errBadChunk
	}
	return int64(size), nil
}

func expectCRLF(br *bufio.Reader) error {
	crlf := make([]byte, 2)
	if _, err := io.ReadFull(br, crlf); err != nil || crlf[0] != '\r' || crlf[1] != '\n' {
		return errBadChunk
	}
	return nil
}
