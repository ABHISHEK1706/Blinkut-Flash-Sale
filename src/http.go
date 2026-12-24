package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"time"
)

// The dial timeout covers name resolution too. Without it a stopped backend can stall each
// gateway request for the resolver's 5 s timeout instead of failing fast with 503.
var client = &http.Client{Timeout: 1200 * time.Millisecond, Transport: &http.Transport{
	DialContext:  (&net.Dialer{Timeout: 500 * time.Millisecond, KeepAlive: 30 * time.Second}).DialContext,
	MaxIdleConns: 512, MaxIdleConnsPerHost: 256, IdleConnTimeout: 60 * time.Second,
}}

func reply(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func fail(w http.ResponseWriter, status int, code string) {
	reply(w, status, map[string]string{"error": code})
}

func decode(w http.ResponseWriter, r *http.Request, dst any) bool {
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10))
	if err := d.Decode(dst); err != nil {
		fail(w, 400, "invalid_json")
		return false
	}
	if err := d.Decode(new(json.RawMessage)); err != io.EOF {
		fail(w, 400, "invalid_json")
		return false
	}
	return true
}

func shed(w http.ResponseWriter, service, reason string) {
	outcomes.WithLabelValues(service, reason).Inc()
	w.Header().Set("Retry-After", "1")
	fail(w, 429, reason)
}

func requestJSON(ctx context.Context, address string, data any) (*http.Request, error) {
	body, err := json.Marshal(data)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, address, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Correlation-ID", trace(ctx))
	return req, nil
}
