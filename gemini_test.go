package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestNativeBoundary(t *testing.T) {
	body := `{"contents":[{"parts":[{"text":"ask"}]}],"tools":[{"googleSearch":{}}],"generationConfig":{"thinkingConfig":{"thinkingLevel":"low"}}}`
	s, count := fixture(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		if string(b) != body || r.URL.RequestURI() != "/v1beta/models/remote:streamGenerateContent?alt=sse" {
			t.Errorf("changed native request")
		}
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, "data: "+`{"candidates":[{"finishReason":"STOP","groundingMetadata":{"x":1}}]}`+"\n\n")
	}))
	prefix := "/v1beta/models/"
	for path, code := range map[string]int{"private:generateContent": 403, "local:generateContent": 404, "remote:bad": 400, "remote:generateContent?key=x": 400, "remote:streamGenerateContent?alt=sse": 200, "sync:streamGenerateContent": 400} {
		out := call(s, "POST", prefix+path, body, testKey)
		if out.Code != code || code == 200 && (!strings.Contains(out.Body.String(), "groundingMetadata") || strings.Contains(out.Body.String(), "[DONE]")) {
			t.Fatal(path, out)
		}
	}
	if count.Load() != 1 {
		t.Fatal(count.Load())
	}
}

func TestMediaAndTools(t *testing.T) {
	s, count := fixture(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		if !strings.Contains(string(b), "functionResponse") {
			for _, val := range []string{"image/png", "audio/wav", "application/pdf", "parametersJsonSchema", "allowedFunctionNames", "responseJsonSchema"} {
				if !strings.Contains(string(b), val) {
					t.Error("missing", val)
				}
			}
			result := `{"candidates":[{"content":{"parts":[{"functionCall":{"name":"lookup","args":{"v":5}},"thoughtSignature":"sig"}]},"finishReason":"STOP"}]}`
			if r.URL.Query().Get("alt") == "sse" {
				w.Header().Set("Content-Type", "text/event-stream")
				io.WriteString(w, "data: "+result+"\n\n")
			} else {
				io.WriteString(w, result)
			}
			return
		}
		for _, v := range []string{`"thoughtSignature":"sig"`, `"result":7`, `"name":"lookup"`} {
			if !strings.Contains(string(b), v) {
				t.Fatal("missing", v)
			}
		}
		io.WriteString(w, `{"candidates":[{"content":{"parts":[{"text":"seven"}]},"finishReason":"STOP"}]}`)
	}))
	body := `{"model":"remote","messages":[{"role":"user","content":[{"type":"image_url","image_url":{"url":"data:image/png;base64,YQ=="}},{"type":"file","file":{"file_data":"data:application/pdf;base64,Yg=="}},{"type":"input_audio","input_audio":{"format":"wav","data":"Yw=="}}]}],"tools":[{"type":"function","function":{"name":"lookup","parameters":{"type":"object"}}}],"tool_choice":{"type":"function","function":{"name":"lookup"}},"response_format":{"type":"json_schema","json_schema":{"name":"x","schema":{"type":"object"}}}}`
	if out := chat(s, strings.Replace(body, "YQ==", "bad!", 1)); out.Code != 400 {
		t.Fatal("invalid media was forwarded")
	}
	for _, stream := range []bool{true, false} {
		b := body
		if stream {
			b = strings.Replace(body, `"model"`, `"stream":true,"model"`, 1)
		}
		out := chat(s, b)
		result := out.Body.String()
		if out.Code != 200 || !strings.Contains(result, `"finish_reason":"tool_calls"`) || !strings.Contains(result, `"thought_signature":"sig"`) || strings.Contains(result, "[DONE]") != stream {
			t.Fatal(result)
		}
		if !stream {
			var data struct {
				Choices []struct{ Message gemMessage }
			}
			if json.Unmarshal(out.Body.Bytes(), &data) != nil {
				t.Fatal(result)
			}
			follow := `{"model":"remote","messages":[{"role":"user","content":"test"},{"role":"assistant","tool_calls":[{"id":"ID","type":"function","function":{"name":"lookup","arguments":"{}"},"extra_content":{"google":{"thought_signature":"sig"}}}]},{"role":"tool","tool_call_id":"ID","content":"7"}]}`
			if z := chat(s, strings.ReplaceAll(follow, "ID", data.Choices[0].Message.Calls[0].ID)); !strings.Contains(z.Body.String(), "seven") {
				t.Fatal(z)
			}
		}
	}
	if count.Load() != 3 {
		t.Fatal(count.Load())
	}
}

func TestNativeAuthAndQuota(t *testing.T) {
	s, count := fixture(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Goog-Api-Key") != "" {
			t.Error("unexpected credential forwarded")
		}
		w.WriteHeader(429)
		io.WriteString(w, `{"error":{"code":"insufficient_quota","message":"private billing details"}}`)
	}))
	for _, extra := range []bool{true, false} {
		req := httptest.NewRequest("POST", "/v1beta/models/remote:generateContent", strings.NewReader("{}"))
		req.Header.Set("X-Goog-Api-Key", testKey)
		if extra {
			req.Header.Set("Authorization", "Bearer "+testKey)
		}
		out := httptest.NewRecorder()
		s.ServeHTTP(out, req)
		if extra && out.Code != 401 || !extra && (out.Code != 429 || !strings.Contains(out.Body.String(), "insufficient_quota") || strings.Contains(out.Body.String(), "private")) {
			t.Fatal(out)
		}
	}
	if count.Load() != 1 {
		t.Fatal(count.Load())
	}
}

func TestNativeIncomplete(t *testing.T) {
	for _, raw := range []string{"data: {}\n\n", "data: " + `{"candidates":[{"finishReason":"STOP"}]}` + "\n\ndata: {"} {
		s, _ := fixture(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			io.WriteString(w, raw)
		}))
		func() {
			defer func() {
				if recover() != http.ErrAbortHandler || s.broken.Load() != 1 || s.complete.Load() != 0 {
					t.Error("counted incomplete native SSE as success")
				}
			}()
			call(s, "POST", "/v1beta/models/remote:streamGenerateContent", "{}", testKey)
		}()
	}
}
