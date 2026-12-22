package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

const maxResponse = 16 << 20

var errReply = errors.New("invalid reply")

func readJSON(reader io.Reader) ([]byte, error) {
	b, err := io.ReadAll(io.LimitReader(reader, maxResponse+1))
	if err != nil || len(b) > maxResponse || !json.Valid(b) {
		return nil, errReply
	}
	return b, nil
}

// SSE records are delimited by empty lines, not by TCP reads.
func events(r io.Reader, fn func([]byte) (bool, error)) error {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 4096), maxResponse)
	var record []byte
	for sc.Scan() {
		line := sc.Bytes()
		if len(line) == 0 {
			if len(record) == 0 {
				continue
			}
			done, err := fn(bytes.TrimSpace(record))
			if err != nil || done {
				return err
			}
			record = record[:0]
		} else if bytes.HasPrefix(line, []byte("data:")) {
			if len(record)+len(line) > maxResponse {
				return errReply
			}
			record = append(record, bytes.TrimPrefix(line[5:], []byte(" "))...)
			record = append(record, '\n')
		}
	}
	if sc.Err() != nil {
		return sc.Err()
	}
	return io.ErrUnexpectedEOF
}

type openAI struct{}

func (openAI) build(in request, _ route) (string, []byte, error) {
	return "/chat/completions", in.Raw, nil
}
func (openAI) relay(res *http.Response, w *sink, in request) error {
	if !in.Stream {
		b, e := readJSON(res.Body)
		if e != nil {
			return e
		}
		var v struct {
			Choices []json.RawMessage
			Error   any
		}
		if json.Unmarshal(b, &v) != nil || v.Error != nil || len(v.Choices) == 0 {
			return errReply
		}
		return w.write(b, true)
	}
	seen := false
	return events(res.Body, func(b []byte) (bool, error) {
		if string(b) == "[DONE]" {
			if !seen {
				return false, errReply
			}
			return true, w.write([]byte("data: [DONE]\n\n"), false)
		}
		var v struct {
			Error   any
			Choices []struct{ Delta struct{ Content string } }
		}
		if json.Unmarshal(b, &v) != nil || v.Error != nil {
			return false, errReply
		}
		visible := false
		for _, ch := range v.Choices {
			seen = true
			if ch.Delta.Content != "" {
				visible = true
			}
		}
		out := append([]byte("data: "), b...)
		return false, w.write(append(out, '\n', '\n'), visible)
	})
}

type gemini struct{}
type obj = map[string]any
type textPart struct {
	Type string `json:"type"`
	Text string `json:"text"`
}
type gemInput struct {
	Model    string `json:"model"`
	Messages []struct {
		Role    string          `json:"role"`
		Content json.RawMessage `json:"content"`
	} `json:"messages"`
	Max           int      `json:"max_tokens"`
	MaxCompletion int      `json:"max_completion_tokens"`
	Temperature   *float64 `json:"temperature"`
	TopP          *float64 `json:"top_p"`
	N             *int     `json:"n"`
	Stream        bool     `json:"stream"`
	StreamOptions struct {
		Usage bool `json:"include_usage"`
	} `json:"stream_options"`
}

func parseGem(in request) (gemInput, error) {
	var g gemInput
	dec := json.NewDecoder(bytes.NewReader(in.Raw))
	dec.DisallowUnknownFields()
	if e := dec.Decode(&g); e != nil {
		for _, key := range []string{"tools", "tool_choice", "response_format", "reasoning_effort", "stop", "seed", "chat_template_kwargs"} {
			if strings.Contains(e.Error(), fmt.Sprintf("%q", key)) {
				return g, errors.New("unsupported_" + key)
			}
		}
		return g, errors.New("unsupported_or_invalid_field")
	}
	if g.Model != in.Model || g.Stream != in.Stream || len(g.Messages) == 0 || g.N != nil && *g.N != 1 {
		return g, errors.New("invalid_messages_or_n")
	}
	if g.Max < 0 || g.MaxCompletion < 0 || g.Max != 0 && g.MaxCompletion != 0 && g.Max != g.MaxCompletion {
		return g, errors.New("invalid_token_limits")
	}
	if g.Max == 0 {
		g.Max = g.MaxCompletion
	}
	return g, nil
}
func (gemini) build(in request, r route) (string, []byte, error) {
	g, e := parseGem(in)
	if e != nil {
		return "", nil, e
	}
	body, params := obj{}, obj{}
	var contents []obj
	var system []obj
	for _, m := range g.Messages {
		role := m.Role
		if role == "assistant" {
			role = "model"
		} else if role != "system" && role != "user" {
			return "", nil, errors.New("unsupported_role")
		}
		var text string
		var parts []obj
		if json.Unmarshal(m.Content, &text) == nil {
			if text == "" {
				return "", nil, errors.New("empty_message")
			}
			parts = []obj{{"text": text}}
		} else {
			var items []textPart
			dec := json.NewDecoder(bytes.NewReader(m.Content))
			dec.DisallowUnknownFields()
			if dec.Decode(&items) != nil || len(items) == 0 {
				return "", nil, errors.New("invalid_content")
			}
			for _, p := range items {
				if p.Type != "text" || p.Text == "" {
					return "", nil, errors.New("text_only")
				}
				parts = append(parts, obj{"text": p.Text})
			}
		}
		if role == "system" {
			if len(contents) != 0 {
				return "", nil, errors.New("system_must_be_first")
			}
			system = append(system, parts...)
		} else {
			contents = append(contents, obj{"role": role, "parts": parts})
		}
	}
	if len(contents) == 0 {
		return "", nil, errors.New("empty_conversation")
	}
	if len(system) > 0 {
		body["systemInstruction"] = obj{"parts": system}
	}
	body["contents"] = contents
	if g.Temperature != nil {
		params["temperature"] = *g.Temperature
	}
	if g.TopP != nil {
		params["topP"] = *g.TopP
	}
	if g.Max != 0 {
		params["maxOutputTokens"] = g.Max
	}
	if len(params) > 0 {
		body["generationConfig"] = params
	}
	method := "generateContent"
	if in.Stream {
		method = "streamGenerateContent?alt=sse"
	}
	b, e := json.Marshal(body)
	return "/models/" + in.Model + ":" + method, b, e
}

type gemReply struct {
	Error      any
	Candidates []struct {
		Content struct {
			Parts []struct {
				Text         string
				Thought      bool
				FunctionCall any
			}
		}
		FinishReason string
	}
	PromptFeedback struct{ BlockReason string }
	UsageMetadata  *struct{ PromptTokenCount, CandidatesTokenCount, ThoughtsTokenCount, TotalTokenCount int }
}

func decodeGem(b []byte) (text, reason string, usage obj, err error) {
	var r gemReply
	if json.Unmarshal(b, &r) != nil || r.Error != nil || len(r.Candidates) > 1 {
		return "", "", nil, errReply
	}
	if u := r.UsageMetadata; u != nil {
		usage = obj{"prompt_tokens": u.PromptTokenCount, "completion_tokens": u.CandidatesTokenCount + u.ThoughtsTokenCount, "total_tokens": u.TotalTokenCount}
		if u.ThoughtsTokenCount != 0 {
			usage["completion_tokens_details"] = obj{"reasoning_tokens": u.ThoughtsTokenCount}
		}
	}
	if r.PromptFeedback.BlockReason != "" {
		return "", "content_filter", usage, nil
	}
	if len(r.Candidates) == 0 {
		if usage == nil {
			err = errReply
		}
		return
	}
	c := r.Candidates[0]
	for _, part := range c.Content.Parts {
		if part.FunctionCall != nil {
			return "", "", nil, errReply
		}
		if !part.Thought {
			text += part.Text
		}
	}
	switch c.FinishReason {
	case "":
	case "STOP":
		reason = "stop"
	case "MAX_TOKENS":
		reason = "length"
	case "SAFETY", "RECITATION", "PROHIBITED_CONTENT", "BLOCKLIST", "SPII":
		reason = "content_filter"
	default:
		err = errReply
	}
	return
}
func (gemini) relay(res *http.Response, w *sink, in request) error {
	g, err := parseGem(in)
	if err != nil {
		return err
	}
	created := time.Now().Unix()
	frame := func(choice obj, usage obj, visible bool) error {
		kind := "chat.completion"
		if in.Stream {
			kind += ".chunk"
		}
		choices := []obj{}
		if choice != nil {
			choices = append(choices, choice)
		}
		o := obj{"model": in.Model, "id": "chatcmpl-" + w.ID, "object": kind, "created": created, "choices": choices}
		if usage != nil {
			o["usage"] = usage
		}
		b, e := json.Marshal(o)
		if e != nil {
			return e
		}
		if in.Stream {
			b = append(append([]byte("data: "), b...), '\n', '\n')
		}
		return w.write(b, visible)
	}
	if !in.Stream {
		b, e := readJSON(res.Body)
		if e != nil {
			return e
		}
		text, reason, usage, e := decodeGem(b)
		if e != nil || reason == "" || text == "" && reason == "stop" {
			return errReply
		}
		return frame(obj{"index": 0, "message": obj{"role": "assistant", "content": text}, "finish_reason": reason}, usage, text != "")
	}
	first := true
	var tokens obj
	return events(res.Body, func(b []byte) (bool, error) {
		text, reason, usage, e := decodeGem(b)
		if e != nil {
			return false, e
		}
		if usage != nil {
			tokens = usage
		}
		if text != "" {
			d := obj{"content": text}
			if first {
				d["role"] = "assistant"
				first = false
			}
			if e = frame(obj{"index": 0, "delta": d, "finish_reason": nil}, nil, true); e != nil {
				return false, e
			}
		}
		if reason == "" {
			return false, nil
		}
		if first && reason == "stop" {
			return false, errReply
		}
		if e = frame(obj{"index": 0, "delta": obj{}, "finish_reason": reason}, nil, false); e != nil {
			return false, e
		}
		if g.StreamOptions.Usage && tokens != nil {
			if e = frame(nil, tokens, false); e != nil {
				return false, e
			}
		}
		return true, w.write([]byte("data: [DONE]\n\n"), false)
	})
}
