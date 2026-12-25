package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
)

const testKey = "unit-test-client-only"

func fixture(t *testing.T, up http.Handler) (*service, *atomic.Int32) {
	t.Helper()
	calls := new(atomic.Int32)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Header.Get("Cookie") != "" || r.Header.Get("X-User") != "" || r.Header.Get("Authorization") == "Bearer "+testKey {
			t.Error("client metadata leaked")
		}
		if r.Header.Get("X-Request-ID") == "" {
			t.Error("missing request id")
		}
		up.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	local := &upstream{name: "local", conf: provider{Base: srv.URL + "/v1", Adapter: "openai"}, adapter: openAI{}, http: srv.Client()}
	cloud := &upstream{name: "cloud", conf: provider{Base: srv.URL + "/v1beta", Adapter: "gemini", Header: "Authorization"}, adapter: gemini{}, http: srv.Client(), secret: "unit-test-upstream-only", slots: make(chan struct{}, 1)}
	rt := &runtimeConfig{cfg: config{BodyMiB: 1, BufferMiB: 8}, keys: map[[32]byte]account{sha256.Sum256([]byte(testKey)): {"tester", map[string]bool{"local": true, "remote": true, "pending": true, "sync": true}}}, routes: map[string]route{
		"local": {local, true, true}, "remote": {cloud, true, true}, "pending": {cloud, false, false}, "private": {cloud, true, true}, "sync": {cloud, true, false},
	}}
	s := new(service)
	s.live.Store(rt)
	return s, calls
}
func call(s *service, method, path, body, key string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+key)
	req.Header.Set("Cookie", "ignored=1")
	req.Header.Set("X-User", "untrusted")
	out := httptest.NewRecorder()
	s.ServeHTTP(out, req)
	return out
}
func chat(s *service, b string) *httptest.ResponseRecorder {
	return call(s, "POST", "/v1/chat/completions", b, testKey)
}
func TestLocalSessionHint(t *testing.T) {
	got := make(chan string, 1)
	s, _ := fixture(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got <- r.Header.Get("X-Session-ID")
		w.WriteHeader(429)
	}))
	send := func(model, sid string) string {
		body := `{"model":"` + model + `","messages":[{"role":"user","content":"hi"}]}`
		req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+testKey)
		req.Header.Set("X-Session-ID", sid)
		s.ServeHTTP(httptest.NewRecorder(), req)
		select {
		case value := <-got:
			return value
		default:
			t.Fatal("no upstream request")
		}
		return ""
	}
	first := send("local", "thread")
	if len(first) != 64 || first != send("local", "thread") || first == send("local", "other") ||
		send("remote", "thread") != "" || send("local", strings.Repeat("x", 257)) != "" {
		t.Fatal("incorrect routing hint")
	}
}

func TestAuthorization(t *testing.T) {
	s, calls := fixture(t, http.NotFoundHandler())
	out := call(s, "GET", "/v1/models", "", "bad")
	if out.Code != 401 {
		t.Fatal(out.Code)
	}
	out = call(s, "GET", "/v1/models", "", testKey)
	if out.Code != 200 || strings.Contains(out.Body.String(), "private") || strings.Contains(out.Body.String(), "pending") {
		t.Fatal(out.Body)
	}
	for body, want := range map[string]int{
		`{}`: 400, `{"model":"private"}`: 403, `{"model":"unknown"}`: 404, `{"model":"pending"}`: 404,
		`{"model":"sync","stream":true}`: 400, `{"model":"remote","tools":[]}`: 400,
		`{"model":"remote","messages":[{"role":"tool","content":"x"}]}`:                                          400,
		`{"model":"remote","messages":[{"role":"user","content":"x"}],"max_tokens":1,"max_completion_tokens":2}`: 400,
		strings.Repeat("a", (1<<20)+1): 413,
	} {
		if got := chat(s, body).Code; got != want {
			t.Fatalf("got %d want %d", got, want)
		}
	}
	if calls.Load() != 0 || s.bytes.Load() != 0 {
		t.Fatal("unexpected forwarding or leak")
	}
}
func TestTransparentLocal(t *testing.T) {
	raw := `{"model":"local", "tools":[{"type":"function"}],"stream":true}`
	s, _ := fixture(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		if string(b) != raw || r.URL.Path != "/v1/chat/completions" || r.Header.Get("Authorization") != "" {
			t.Error("request changed")
		}
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, ": ping\r\n\r\ndata: {\"choices\":[{\"delta\":{\"content\":\"hello\"}}]}\r\n\r\ndata: [DONE]\r\n\r\n")
	}))
	out := chat(s, raw)
	if !strings.Contains(out.Body.String(), "hello") || !strings.Contains(out.Body.String(), "[DONE]") || !out.Flushed || s.complete.Load() != 1 {
		t.Fatal(out.Body)
	}
}
func TestUpstreamLimit(t *testing.T) {
	s, calls := fixture(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Retry-After", "15")
		http.Error(w, "private error", 429)
	}))
	out := chat(s, `{"model":"local"}`)
	if out.Code != 429 || out.Header().Get("Retry-After") != "15" || calls.Load() != 1 || strings.Contains(out.Body.String(), "private error") {
		t.Fatal(out)
	}
}
func TestInterruptedStream(t *testing.T) {
	s, _ := fixture(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"partial\"}}]}\n\n")
	}))
	defer func() {
		if recover() != http.ErrAbortHandler || s.broken.Load() != 1 || s.complete.Load() != 0 {
			t.Error("interrupted stream counted as success")
		}
	}()
	chat(s, `{"model":"local","stream":true}`)
}
func TestGemini(t *testing.T) {
	s, calls := fixture(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RequestURI() != "/v1beta/models/remote:streamGenerateContent?alt=sse" || r.Header.Get("Authorization") != "Bearer unit-test-upstream-only" {
			t.Error("route or auth")
		}
		b, _ := io.ReadAll(r.Body)
		for _, key := range []string{"systemInstruction", "maxOutputTokens", "topP", `"role":"model"`} {
			if !bytes.Contains(b, []byte(key)) {
				t.Error("missing", key)
			}
		}
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		io.WriteString(w, "data: {\"candidates\":[{\"content\":{\"parts\":[{\"thought\":true,\"text\":\"hidden\"},{\"text\":\"visible\"}]}}]}\n\n")
		io.WriteString(w, "data: {\"candidates\":[{\"finishReason\":\"STOP\"}],\ndata: \"usageMetadata\":{\"totalTokenCount\":4}}\n\n")
	}))
	out := chat(s, `{"model":"remote","messages":[{"role":"system","content":"sys"},{"role":"user","content":"q"},{"role":"assistant","content":"a"},{"role":"user","content":[{"type":"text","text":"q2"}]}],"top_p":0.5,"max_tokens":7,"stream":true,"stream_options":{"include_usage":true}}`)
	body := out.Body.String()
	if out.Code != 200 || strings.Contains(body, "hidden") || !strings.Contains(body, "visible") || strings.Count(body, "[DONE]") != 1 || !strings.Contains(body, `"total_tokens":4`) || calls.Load() != 1 {
		t.Fatal(body)
	}
}
func TestGeminiSync(t *testing.T) {
	s, _ := fixture(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1beta/models/remote:generateContent" {
			t.Error("bad path")
		}
		io.WriteString(w, `{"candidates":[{"content":{"parts":[{"text":"x"}]},"finishReason":"MAX_TOKENS"}]}`)
	}))
	out := chat(s, `{"model":"remote","messages":[{"role":"user","content":"test"}]}`)
	if out.Code != 200 || !json.Valid(out.Body.Bytes()) || !strings.Contains(out.Body.String(), `"finish_reason":"length"`) {
		t.Fatal(out.Body)
	}
}
func TestMaxInflight(t *testing.T) {
	s, calls := fixture(t, http.NotFoundHandler())
	ch := s.live.Load().routes["remote"].slots
	ch <- struct{}{}
	if chat(s, `{"model":"remote","messages":[{"role":"user","content":"a"}]}`).Code != 429 || calls.Load() != 0 {
		t.Error("limit not applied")
	}
}
func TestReadConfig(t *testing.T) {
	d := t.TempDir()
	fn := filepath.Join(d, "config.yaml")
	key := filepath.Join(d, "client")
	if err := os.WriteFile(key, []byte(testKey), 0600); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile("gateway.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	body := strings.ReplaceAll(string(b), "./client.key", filepath.ToSlash(key))
	for i, v := range []string{body, strings.ReplaceAll(body, "127.0.0.1:8020", "0.0.0.0:8020"), body + "\nextra: true", strings.ReplaceAll(body, "https://", "http://")} {
		if err = os.WriteFile(fn, []byte(v), 0600); err != nil {
			t.Fatal(err)
		}
		_, err = readConfig(fn)
		if (i == 0) != (err == nil) {
			t.Fatalf("case %d: %v", i, err)
		}
	}
}
