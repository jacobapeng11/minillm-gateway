package main

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/url"
	"strings"
)

type gemCall struct {
	ID, Type string
	Function struct{ Name, Arguments string }
	Extra    struct {
		Google struct {
			Signature string `json:"thought_signature"`
		}
	} `json:"extra_content"`
}
type gemMessage struct {
	Role    string
	Content json.RawMessage
	Calls   []gemCall `json:"tool_calls"`
	ID      string    `json:"tool_call_id"`
	Name    string
}
type gemTool struct {
	Type     string
	Function struct {
		Name        string
		Description string
		Parameters  json.RawMessage
		Strict      *bool
	}
}
type userPart struct {
	Type, Text string
	Image      *struct{ URL, Detail string }  `json:"image_url"`
	Audio      *struct{ Data, Format string } `json:"input_audio"`
	File       *struct {
		Data     string `json:"file_data"`
		Filename string
	} `json:"file"`
}

func mediaPart(uri, kind string) (obj, error) {
	problem := errors.New("invalid_media_data")
	if strings.HasPrefix(uri, "https://") && kind == "image/" {
		u, e := url.Parse(uri)
		if e != nil || u.User != nil || u.Hostname() == "" {
			return nil, problem
		}
		// Only the provider resolves file URIs. The gateway never fetches client URLs.
		return obj{"fileData": obj{"fileUri": uri}}, nil
	}
	head, data, ok := strings.Cut(uri, ",")
	mime, has := strings.CutPrefix(head, "data:")
	mime, enc := strings.CutSuffix(mime, ";base64")
	if !ok || !has || !enc || data == "" || !strings.HasPrefix(mime, kind) || strings.ContainsAny(mime, " ;\r\n") {
		return nil, problem
	}
	if !strings.HasPrefix(mime, "image/") && !strings.HasPrefix(mime, "audio/") && !strings.HasPrefix(mime, "video/") && mime != "application/pdf" && mime != "text/plain" {
		return nil, problem
	}
	if _, e := base64.StdEncoding.Strict().DecodeString(data); e != nil {
		return nil, problem
	}
	return obj{"inlineData": obj{"mimeType": mime, "data": data}}, nil
}

func contentParts(m gemMessage) ([]obj, error) {
	var text string
	bad := errors.New("invalid_content")
	if len(m.Content) == 0 || json.Unmarshal(m.Content, &text) == nil {
		if text == "" {
			if len(m.Calls) > 0 {
				return nil, nil
			}
			return nil, bad
		}
		return []obj{{"text": text}}, nil
	}
	var items []userPart
	dec := json.NewDecoder(bytes.NewReader(m.Content))
	dec.DisallowUnknownFields()
	if dec.Decode(&items) != nil || len(items) == 0 {
		return nil, bad
	}
	var parts []obj
	for _, p := range items {
		var part obj
		var err error
		switch {
		case p.Type == "text" && p.Text != "":
			part = obj{"text": p.Text}
		case m.Role == "user" && p.Type == "image_url" && p.Image != nil:
			part, err = mediaPart(p.Image.URL, "image/")
			if err == nil && p.Image.Detail != "" && p.Image.Detail != "auto" {
				level := map[string]string{"low": "MEDIA_RESOLUTION_LOW", "high": "MEDIA_RESOLUTION_HIGH"}[p.Image.Detail]
				if level == "" {
					return nil, bad
				}
				part["mediaResolution"] = obj{"level": level}
			}
		case m.Role == "user" && p.Type == "input_audio" && p.Audio != nil:
			f := p.Audio.Format
			if f == "mp3" {
				f = "mpeg"
			}
			part, err = mediaPart("data:audio/"+f+";base64,"+p.Audio.Data, "audio/")
		case m.Role == "user" && p.Type == "file" && p.File != nil:
			part, err = mediaPart(p.File.Data, "")
		default:
			return nil, bad
		}
		if err != nil {
			return nil, err
		}
		parts = append(parts, part)
	}
	return parts, nil
}

func conversation(g gemInput, body obj) error {
	var contents, system []obj
	pending := map[string]string{}
	var replies []obj
	invalid := errors.New("invalid_tool_history")
	for _, m := range g.Messages {
		role := m.Role
		if role == "tool" {
			name, found := pending[m.ID]
			var text string
			if !found || len(m.Calls) != 0 || (m.Name != "" && m.Name != name) {
				return invalid
			}
			if json.Unmarshal(m.Content, &text) != nil {
				parts, err := contentParts(m)
				if err != nil {
					return invalid
				}
				var lines []string
				for _, part := range parts {
					lines = append(lines, part["text"].(string))
				}
				text = strings.Join(lines, "\n")
			}
			delete(pending, m.ID)
			var value any = text
			if json.Valid([]byte(text)) {
				value = json.RawMessage(text)
			}
			replies = append(replies, obj{"functionResponse": obj{"name": name, "response": obj{"result": value}}})
			if len(pending) == 0 {
				contents = append(contents, obj{"role": "user", "parts": replies})
				replies = nil
			}
			continue
		}
		if len(pending) > 0 || (len(m.Calls) > 0 && role != "assistant") {
			return invalid
		}
		parts, err := contentParts(m)
		if err != nil {
			return err
		}
		switch role {
		case "assistant":
			role = "model"
			for _, call := range m.Calls {
				var args map[string]json.RawMessage
				if call.ID == "" || pending[call.ID] != "" || call.Type != "function" || call.Function.Name == "" || json.Unmarshal([]byte(call.Function.Arguments), &args) != nil || args == nil {
					return invalid
				}
				pending[call.ID] = call.Function.Name
				p := obj{"functionCall": obj{"name": call.Function.Name, "args": args}}
				if sig := call.Extra.Google.Signature; sig != "" {
					p["thoughtSignature"] = sig
				}
				parts = append(parts, p)
			}
		case "system", "developer":
			if len(contents) > 0 {
				return errors.New("system_must_be_first")
			}
			system = append(system, parts...)
			continue
		case "user":
		default:
			return errors.New("unsupported_role")
		}
		contents = append(contents, obj{"role": role, "parts": parts})
	}
	if len(pending) > 0 || len(contents) == 0 {
		return invalid
	}
	if len(system) > 0 {
		body["systemInstruction"] = obj{"parts": system}
	}
	body["contents"] = contents
	return nil
}

func options(g gemInput, body, params obj) error {
	var defs []obj
	names := map[string]bool{}
	for _, t := range g.Tools {
		f := t.Function
		if t.Type != "function" || f.Name == "" || names[f.Name] {
			return errors.New("invalid_function")
		}
		names[f.Name] = true
		d := obj{"name": f.Name}
		if f.Description != "" {
			d["description"] = f.Description
		}
		if len(f.Parameters) > 0 {
			d["parametersJsonSchema"] = f.Parameters
		}
		defs = append(defs, d)
	}
	if len(defs) > 0 {
		body["tools"] = []obj{{"functionDeclarations": defs}}
	}
	if len(g.Choice) > 0 && string(g.Choice) != "null" {
		var name string
		var named struct {
			Type     string
			Function struct{ Name string }
		}
		conf := obj{}
		if json.Unmarshal(g.Choice, &name) == nil {
			mode := map[string]string{"auto": "AUTO", "required": "ANY", "none": "NONE"}[name]
			if mode == "" {
				return errors.New("invalid_tool_choice")
			}
			conf["mode"] = mode
		} else if json.Unmarshal(g.Choice, &named) == nil && named.Type == "function" && names[named.Function.Name] {
			conf = obj{"mode": "ANY", "allowedFunctionNames": []string{named.Function.Name}}
		} else {
			return errors.New("invalid_tool_choice")
		}
		if len(defs) > 0 {
			body["toolConfig"] = obj{"functionCallingConfig": conf}
		} else if name != "none" {
			return errors.New("missing_tools")
		}
	}
	if len(g.Stop) > 0 && string(g.Stop) != "null" {
		var stops []string
		var s string
		if json.Unmarshal(g.Stop, &s) == nil {
			stops = []string{s}
		} else if json.Unmarshal(g.Stop, &stops) != nil {
			return errors.New("invalid_stop")
		}
		params["stopSequences"] = stops
	}
	if g.Seed != nil {
		params["seed"] = *g.Seed
	}
	if g.TopK != nil {
		params["topK"] = *g.TopK
	}
	if g.Effort != "" {
		levels := map[string]string{"none": "MINIMAL", "minimal": "MINIMAL", "low": "LOW", "medium": "MEDIUM", "high": "HIGH"}
		if levels[g.Effort] == "" {
			return errors.New("invalid_reasoning_effort")
		}
		params["thinkingConfig"] = obj{"thinkingLevel": levels[g.Effort]}
	}
	switch g.Format.Type {
	case "", "text":
	case "json_object":
		params["responseMimeType"] = "application/json"
	case "json_schema":
		if len(g.Format.Schema.Schema) == 0 {
			return errors.New("missing_schema")
		}
		params["responseMimeType"] = "application/json"
		params["responseJsonSchema"] = g.Format.Schema.Schema
	default:
		return errors.New("invalid_response_format")
	}
	return nil
}
