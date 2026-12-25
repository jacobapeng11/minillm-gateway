package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"sort"
	"strings"
	"sync/atomic"
	"time"
)

type service struct {
	live                                                               atomic.Pointer[runtimeConfig]
	bytes, active, total, failed, rejected, canceled, broken, complete atomic.Int64
}
type event struct {
	ID        string `json:"request_id"`
	App       string `json:"client,omitempty"`
	Model     string `json:"model,omitempty"`
	Provider  string `json:"provider,omitempty"`
	Status    int    `json:"status"`
	Upstream  int    `json:"upstream_status,omitempty"`
	Phase     string `json:"phase"`
	Body      int    `json:"body_bytes"`
	ReadMS    int64  `json:"read_ms"`
	HeadersMS int64  `json:"headers_ms,omitempty"`
	FirstMS   *int64 `json:"first_text_ms,omitempty"`
	Duration  int64  `json:"total_ms"`
	Stream    bool   `json:"stream"`
	Done      bool   `json:"done"`
}
type sink struct {
	http.ResponseWriter
	*event
	start time.Time
}

func (w *sink) begin(status int, typ string) {
	w.Status = status
	w.Header().Set("Content-Type", typ)
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
}
func (w *sink) fail(status int, code string) {
	w.Phase = code
	if w.Status != 0 {
		return
	}
	w.begin(status, "application/json")
	json.NewEncoder(w).Encode(map[string]any{"error": map[string]any{"type": "gateway_error", "code": code, "message": strings.ReplaceAll(code, "_", " ")}, "request_id": w.ID})
}
func (w *sink) write(data []byte, visible bool) error {
	if w.Status == 0 {
		if w.Stream {
			w.Header().Set("X-Accel-Buffering", "no")
			w.begin(200, "text/event-stream")
		} else {
			w.begin(200, "application/json")
		}
	}
	if _, err := w.Write(data); err != nil {
		return err
	}
	if w.Stream {
		if err := http.NewResponseController(w.ResponseWriter).Flush(); err != nil {
			return err
		}
	}
	if visible && w.FirstMS == nil {
		t := time.Since(w.start).Milliseconds()
		w.FirstMS = &t
	}
	return nil
}
func (s *service) metrics(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	fmt.Fprintf(w, "gateway_requests_total %d\ngateway_active %d\ngateway_buffer_reserved_bytes %d\ngateway_completed_total %d\ngateway_failures_total %d\ngateway_rejections_total %d\ngateway_cancellations_total %d\ngateway_incomplete_streams_total %d\n", s.total.Load(), s.active.Load(), s.bytes.Load(), s.complete.Load(), s.failed.Load(), s.rejected.Load(), s.canceled.Load(), s.broken.Load())
}
func (s *service) ServeHTTP(out http.ResponseWriter, req *http.Request) {
	cfg := s.live.Load()
	switch req.URL.Path {
	case "/healthz":
		out.Write([]byte("ok\n"))
		return
	case "/metrics":
		s.metrics(out)
		return
	}
	id := req.Header.Get("X-Request-ID")
	if !safeName.MatchString(id) {
		var b [16]byte
		rand.Read(b[:])
		id = hex.EncodeToString(b[:])
	}
	out.Header().Set("X-Request-ID", id)
	w := &sink{out, &event{ID: id}, time.Now()}
	native := strings.HasPrefix(req.URL.Path, "/v1beta/models/")
	h, ok := strings.CutPrefix(req.Header.Get("Authorization"), "Bearer ")
	ok = ok && len(req.Header.Values("Authorization")) == 1
	if native && len(req.Header.Values("X-Goog-Api-Key")) > 0 {
		h = req.Header.Get("X-Goog-Api-Key")
		ok = len(req.Header.Values("X-Goog-Api-Key")) == 1 && len(req.Header.Values("Authorization")) == 0
	}
	user, found := cfg.keys[sha256.Sum256([]byte(h))]
	if !ok || !found {
		w.fail(401, "invalid_api_key")
		return
	}
	w.App = user.id
	if req.Method == "GET" && req.URL.Path == "/v1/models" {
		data := []map[string]any{}
		for m, r := range cfg.routes {
			if r.enabled && user.allow[m] {
				data = append(data, map[string]any{"id": m, "object": "model", "owned_by": "gateway", "created": 0, "stream": r.stream})
			}
		}
		sort.Slice(data, func(i, j int) bool { return data[i]["id"].(string) < data[j]["id"].(string) })
		w.begin(200, "application/json")
		json.NewEncoder(w).Encode(map[string]any{"object": "list", "data": data})
		return
	}
	if req.Method != "POST" || (!native && req.URL.Path != "/v1/chat/completions") {
		w.fail(404, "unknown_operation")
		return
	}
	s.total.Add(1)
	s.active.Add(1)
	defer func() {
		s.active.Add(-1)
		switch {
		case w.Done:
			s.complete.Add(1)
		case req.Context().Err() != nil:
			w.Phase = "client_cancel"
			s.canceled.Add(1)
		case w.Status == 429:
			s.rejected.Add(1)
		case w.Status >= 500 || w.Status == 200:
			s.failed.Add(1)
			if w.Status == 200 && w.Stream {
				s.broken.Add(1)
			}
		}
		w.Duration = time.Since(w.start).Milliseconds()
		slog.Info("request", "event", w.event)
	}()
	limit := cfg.cfg.BodyMiB << 20
	if req.ContentLength > limit {
		w.fail(413, "body_too_large")
		return
	}
	reserved := req.ContentLength
	if reserved < 0 {
		reserved = limit
	}
	defer s.bytes.Add(-reserved)
	if s.bytes.Add(reserved) > cfg.cfg.BufferMiB<<20 {
		w.Header().Set("Retry-After", "2")
		w.fail(429, "gateway_buffer_limit")
		return
	}
	data, err := io.ReadAll(http.MaxBytesReader(out, req.Body, limit))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			w.fail(413, "body_too_large")
		} else {
			w.fail(400, "body_incomplete")
		}
		return
	}
	w.ReadMS = time.Since(w.start).Milliseconds()
	w.Body = len(data)
	in := request{Raw: data, Native: native}
	if native {
		model, op, _ := strings.Cut(strings.TrimPrefix(req.URL.Path, "/v1beta/models/"), ":")
		in.Stream = op == "streamGenerateContent"
		if !safeName.MatchString(model) || (!in.Stream && op != "generateContent") ||
			(req.URL.RawQuery != "" && !(in.Stream && req.URL.RawQuery == "alt=sse")) ||
			!json.Valid(data) || bytes.TrimSpace(data)[0] != '{' {
			w.fail(400, "invalid_native_request")
			return
		}
		in.Model = model
	} else if err = json.Unmarshal(data, &in); err != nil || in.Model == "" {
		w.fail(400, "invalid_request")
		return
	}
	r, ok := cfg.routes[in.Model]
	if !ok || (native && r.conf.Adapter != "gemini") {
		w.fail(404, "model_not_found")
		return
	}
	w.Model = in.Model
	w.Stream = in.Stream
	w.Provider = r.name
	if !user.allow[in.Model] {
		w.fail(403, "model_forbidden")
		return
	}
	if !r.enabled {
		w.fail(404, "model_not_enabled")
		return
	}
	if in.Stream && !r.stream {
		w.fail(400, "stream_not_supported")
		return
	}
	if r.slots != nil {
		select {
		case r.slots <- struct{}{}:
			defer func() { <-r.slots }()
		default:
			w.Header().Set("Retry-After", "5")
			w.fail(429, "provider_concurrency_limit")
			return
		}
	}
	path, body, err := r.adapter.build(in, r)
	if err != nil {
		w.fail(400, err.Error())
		return
	}
	ctx, cancel := context.WithCancel(req.Context())
	defer cancel()
	up, err := http.NewRequestWithContext(ctx, "POST", r.conf.Base+path, bytes.NewReader(body))
	if err != nil {
		w.fail(502, "upstream_configuration")
		return
	}
	up.Header.Set("Content-Type", "application/json")
	up.Header.Set("X-Request-ID", id)
	// Only send a client-scoped hint to a local OpenAI scheduler.
	if sid := req.Header.Get("X-Session-ID"); r.conf.Adapter == "openai" &&
		net.ParseIP(up.URL.Hostname()).IsLoopback() && len(req.Header.Values("X-Session-ID")) == 1 &&
		len(sid) <= 256 && strings.TrimSpace(sid) != "" {
		digest := sha256.Sum256([]byte(user.id + "\x00" + sid))
		up.Header.Set("X-Session-ID", hex.EncodeToString(digest[:]))
	}
	if in.Stream {
		up.Header.Set("Accept", "text/event-stream")
	}
	if r.secret != "" {
		v := r.secret
		if r.conf.Header == "Authorization" {
			v = "Bearer " + v
		}
		up.Header.Set(r.conf.Header, v)
	}
	res, err := r.http.Do(up)
	if err != nil {
		var e net.Error
		if errors.As(err, &e) && e.Timeout() {
			w.fail(504, "upstream_timeout")
		} else {
			w.fail(502, "upstream_connection")
		}
		return
	}
	defer res.Body.Close()
	w.HeadersMS = time.Since(w.start).Milliseconds()
	w.Upstream = res.StatusCode
	if res.StatusCode != 200 {
		status := res.StatusCode
		code := "upstream_error"
		switch status {
		case 429:
			code = "upstream_limit"
			if r.conf.Adapter == "gemini" {
				var v struct{ Error struct{ Code string } }
				if json.NewDecoder(io.LimitReader(res.Body, 8192)).Decode(&v) == nil && v.Error.Code == "insufficient_quota" {
					code = "insufficient_quota"
				}
			}
			if v := res.Header.Get("Retry-After"); v != "" {
				w.Header().Set("Retry-After", v)
			}
		case 400, 413, 422:
			code = "invalid_upstream_request"
			if r.conf.Adapter == "openai" {
				b, e := io.ReadAll(io.LimitReader(res.Body, 65537))
				if e == nil && len(b) <= 65536 && json.Valid(b) {
					w.Phase = code
					w.begin(status, "application/json")
					w.Write(b)
					return
				}
			}
		case 401, 403:
			status = 502
			code = "upstream_auth"
		case 503, 504:
		default:
			status = 502
		}
		w.fail(status, code)
		return
	}
	if in.Stream && !strings.HasPrefix(strings.ToLower(res.Header.Get("Content-Type")), "text/event-stream") {
		w.fail(502, "invalid_stream")
		return
	}
	idle := 875 * time.Second
	if r.conf.Adapter == "gemini" {
		idle = 180 * time.Second
	}
	watchdog := time.AfterFunc(idle, cancel)
	defer watchdog.Stop()
	res.Body = &watchReader{res.Body, watchdog, idle}
	if err = r.adapter.relay(res, w, in); err != nil {
		if w.Status != 0 {
			w.Phase = "upstream_interrupted"
			panic(http.ErrAbortHandler)
		}
		if ctx.Err() != nil {
			w.fail(504, "upstream_timeout")
		} else {
			w.fail(502, "invalid_upstream_response")
		}
		return
	}
	w.Done = true
	w.Phase = "complete"
}

type watchReader struct {
	io.ReadCloser
	t    *time.Timer
	idle time.Duration
}

func (r *watchReader) Read(p []byte) (int, error) {
	n, e := r.ReadCloser.Read(p)
	if n > 0 {
		r.t.Reset(r.idle)
	}
	return n, e
}
