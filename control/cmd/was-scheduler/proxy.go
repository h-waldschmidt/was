package main

import (
	"bytes"
	"context"
	"errors"
	"net"
	"net/http"
	"strings"
	"time"

	"was/control/internal/artifact"
	"was/control/internal/local"
)

// Leave at least half the descriptor budget for IPC, backend connections
// and the audit journal. Match the upper bound on the worker listener.
func connectionLimit(soft uint64) int {
	return int(max(1, min(soft/2, 512)))
}

func (s *scheduler) invoke(w http.ResponseWriter, r *http.Request) {
	s.dispatch(w, r, "/invoke/", "application/json", 512<<10)
}

func (s *scheduler) raw(w http.ResponseWriter, r *http.Request) {
	s.dispatch(w, r, "/raw/", "application/octet-stream", 64<<10)
}

func (s *scheduler) dispatch(w http.ResponseWriter, r *http.Request, route, contentType string, limit int64) {
	name := r.PathValue("name")
	if !validName.MatchString(name) || name == "." || name == ".." {
		http.Error(w, "invalid name", 400)
		return
	}
	// Bound concurrent body reads before allocating a frame. A slow upload
	// must not occupy a worker reservation. Local IPC already has 32 ports.
	if s.invocations != nil {
		select {
		case s.invocations <- struct{}{}:
			defer func() { <-s.invocations }()
		default:
			if r.ContentLength != 0 {
				w.Header().Set("Connection", "close")
			}
			w.Header().Set("Was-Admission", "rejected")
			http.Error(w, "too many concurrent invocations", http.StatusServiceUnavailable)
			return
		}
	}
	s.forward(w, r, "", route+name, contentType, limit, limit).write(w)
}

type proxyReply struct {
	status               int
	data                 []byte
	message, contentType string
	rejected             bool
}

func (reply proxyReply) write(w http.ResponseWriter) {
	if reply.rejected {
		w.Header().Set("Was-Admission", "rejected")
	}
	if reply.message != "" {
		http.Error(w, reply.message, reply.status)
		return
	}
	if reply.contentType != "" {
		w.Header().Set("Content-Type", reply.contentType)
	}
	w.WriteHeader(reply.status)
	w.Write(reply.data)
}

func (s *scheduler) forward(w http.ResponseWriter, r *http.Request, target, path, contentType string, requestLimit, responseLimit int64) proxyReply {
	route := selection{target: target}
	if target == "" {
		route.function = r.PathValue("name")
		if token := r.PathValue("build"); token != "" {
			pin, ok := artifact.Parse(token)
			if !ok {
				return proxyReply{message: "invalid build selector", status: 400}
			}
			route.pin = pin
			// A matching advertisement may be stale. Forward the same
			// constraint to every backend, including on safe retries.
			path = path + "/build/" + token
		}
	}
	body, err := local.ReadBody(r.Body, r.ContentLength, requestLimit+1)
	if int64(len(body)) > requestLimit {
		w.Header().Set("Connection", "close")
		return proxyReply{message: "request too large", status: 413}
	}
	if err != nil {
		return proxyReply{message: "invalid request", status: 400}
	}
	route.tried = make(map[*node]int)
	// Both handlers construct a validated path and only the job handler
	// adds a query. Avoid allocating and reparsing the digests as a URL.
	path, query, _ := strings.Cut(path, "?")
	// Once dispatched, finish observing the result even if the caller disconnects.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), 4*time.Second)
	defer cancel()
	for r.Context().Err() == nil && ctx.Err() == nil {
		p, _ := ctx.Value(peerKey{}).(*peer)
		n, _, status := s.choose(route, p)
		switch status {
		case http.StatusForbidden:
			return proxyReply{message: "operation forbidden", status: status}
		case http.StatusNotFound:
			return proxyReply{message: "unknown function", status: status, rejected: true}
		case http.StatusServiceUnavailable:
			return proxyReply{message: "no capacity available", status: status, rejected: true}
		}
		req, err := http.NewRequestWithContext(ctx, r.Method, local.Base(n.Address), bytes.NewReader(body))
		if err != nil {
			s.release(n, true)
			return proxyReply{message: "invalid backend", status: 500}
		}
		req.URL.Path, req.URL.RawQuery = path, query
		req.Header.Set("Content-Type", contentType)
		if tp := local.Traceparent(r.Header); tp != "" {
			req.Header.Set("Traceparent", tp)
		}
		if s.authToken != "" && !local.Valid(n.Address) {
			req.Header.Set("Authorization", "Bearer "+s.authToken)
		}
		resp, err := s.client.Do(req)
		if err != nil {
			s.release(n, true)
			var op *net.OpError
			if target == "" && errors.As(err, &op) && op.Op == "dial" {
				route.tried[n] = http.StatusServiceUnavailable
				continue
			}
			return proxyReply{message: "execution outcome unknown", status: 502}
		}
		data, err := local.ReadBody(resp.Body, resp.ContentLength, responseLimit+1)
		resp.Body.Close()
		s.release(n, err != nil || int64(len(data)) > responseLimit)
		if err != nil || int64(len(data)) > responseLimit {
			return proxyReply{status: 502, message: "execution outcome unknown"}
		}
		// Only marked refusals prove the worker never enqueued this invocation.
		rejected := local.RejectedBeforeDispatch(resp)
		if rejected && target == "" {
			route.tried[n] = resp.StatusCode
			continue
		}
		return proxyReply{status: resp.StatusCode, data: data, contentType: resp.Header.Get("Content-Type"), rejected: rejected}
	}
	return proxyReply{status: 504, message: "dispatch timed out"}
}
