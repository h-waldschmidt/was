package local

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"strings"
)

const maxBody = 512 << 10

// RejectedBeforeDispatch is the worker/proxy contract for synchronous calls.
// Neither a status code alone nor a marker on another status permits replay.
func RejectedBeforeDispatch(resp *http.Response) bool {
	return (resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusServiceUnavailable) &&
		resp.Header.Get("Was-Admission") == "rejected"
}

// Traceparent drops ambiguous headers before a proxy or IPC frame can
// reduce them to one apparently valid parent. The worker parses the fields.
func Traceparent(header http.Header) string {
	values := header.Values("Traceparent")
	if len(values) != 1 || !validTraceparentToken([]byte(values[0])) {
		return ""
	}
	return values[0]
}

// The caller owns buf until the response is copied out. Read directly into
// that frame, including for bodies of unknown length. The extra byte detects
// oversize input without trusting Content-Length.
func requestFrame(r *http.Request, buf *frameBuffer) ([]byte, error) {
	method := r.Method
	if method == "" {
		method = "GET"
	}
	if strings.ContainsAny(method, " \r\n") {
		return nil, errors.New("invalid request method")
	}
	uri := r.URL.RequestURI()
	if strings.ContainsAny(uri, " \r\n") {
		return nil, errors.New("invalid request URI")
	}
	tp := Traceparent(r.Header)
	headerLen := len(method) + 1 + len(uri) + 1
	if tp != "" {
		headerLen += 1 + len(tp)
	}
	if headerLen > frameCapacity {
		return nil, errors.New("oversized request")
	}
	frame := append(buf[:0], method...)
	frame = append(frame, ' ')
	frame = append(frame, uri...)
	if tp != "" {
		frame = append(frame, ' ')
		frame = append(frame, tp...)
	}
	frame = append(frame, '\n')
	if r.Body == nil || r.Body == http.NoBody {
		return frame, nil
	}
	limit := min(frameCapacity-headerLen, maxBody)
	body := bytes.NewBuffer(frame)
	if _, err := body.ReadFrom(io.LimitReader(r.Body, int64(limit+1))); err != nil || body.Len()-headerLen > limit {
		return nil, errors.New("invalid or oversized request body")
	}
	return body.Bytes(), nil
}

// An IPC request/reply body owns its bytes independently of any pooled frame.
// A forwarding handler can consume that slice once without copying it again.
type frameBody struct{ *bytes.Buffer }

func (frameBody) Close() error { return nil }

// ReadBody consumes up to n bytes. Callers pass their limit plus one when
// checking for overflow. Content-Length is only an allocation hint.
func ReadBody(r io.Reader, length, n int64) ([]byte, error) {
	if n <= 0 {
		return nil, nil
	}
	if b, ok := r.(frameBody); ok {
		return b.Next(int(min(n, int64(b.Len())))), nil
	}
	reader := io.LimitReader(r, n)
	if length <= bytes.MinRead || length > n || length > 4<<20 {
		return io.ReadAll(reader)
	}
	// Leave room for ReadFrom's final EOF probe, even on an exact fit.
	buf := bytes.NewBuffer(make([]byte, 0, length+bytes.MinRead))
	_, err := buf.ReadFrom(reader)
	return buf.Bytes(), err
}
