package local

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"testing/iotest"
)

func TestRequestFrameBoundaries(t *testing.T) {
	buf := new(frameBuffer)
	data := bytes.Repeat([]byte{0, '\n', 255, ' '}, maxBody/4)
	req, err := http.NewRequest("POST", "shm://worker/raw/f?x=y", bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Traceparent", "ab-cd")
	req.ContentLength = -1
	frame, err := requestFrame(req, buf)
	want := append([]byte("POST /raw/f?x=y ab-cd\n"), data...)
	if err != nil || !bytes.Equal(frame, want) || &frame[0] != &buf[0] {
		t.Fatal("request did not fit in the borrowed frame", err)
	}
	req.Body = http.NoBody
	req.Header.Add("Traceparent", "ab-cd")
	if next, err := requestFrame(req, buf); err != nil || string(next) != "POST /raw/f?x=y\n" {
		t.Fatal("duplicate parent reached the worker", err)
	}
	req.Header.Del("Traceparent")
	if next, err := requestFrame(req, buf); err != nil || string(next) != "POST /raw/f?x=y\n" {
		t.Fatal("frame retained data from the previous call", err)
	}
	for _, reader := range []io.Reader{
		bytes.NewReader(append(data, 0)),
		io.MultiReader(bytes.NewReader(data), iotest.ErrReader(io.ErrUnexpectedEOF)),
	} {
		req.Body = io.NopCloser(reader)
		req.ContentLength = 1
		if _, err := requestFrame(req, buf); err == nil {
			t.Fatal("accepted oversized or truncated request")
		}
	}
	req.URL.Path = "/" + strings.Repeat("x", frameCapacity)
	req.Body = http.NoBody
	if _, err := requestFrame(req, buf); err == nil {
		t.Fatal("accepted oversized header")
	}
}

func TestReadBodyBounds(t *testing.T) {
	input := strings.Repeat("x", 4096)
	for _, length := range []int64{-1, 0, 1024, 4096, 1 << 50} {
		for _, reader := range []io.Reader{
			frameBody{bytes.NewBufferString(input)},
			iotest.HalfReader(strings.NewReader(input)),
		} {
			part, err := ReadBody(reader, length, 2049)
			if err != nil || string(part) != input[:2049] {
				t.Fatal("read beyond the limit or trusted a length hint", len(part), err)
			}
			rest, err := ReadBody(reader, length, 4097)
			if err != nil || string(rest) != input[2049:] {
				t.Fatal("lost or duplicated bytes", len(rest), err)
			}
		}
	}
	r := io.MultiReader(strings.NewReader(input), iotest.ErrReader(io.ErrUnexpectedEOF))
	if _, err := ReadBody(r, 4096, 4097); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatal("lost a read error after the advertised length", err)
	}
}
