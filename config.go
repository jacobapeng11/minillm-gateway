package main

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"
)

type config struct {
	Listen    string
	BodyMiB   int64 `yaml:"body_limit_mib"`
	BufferMiB int64 `yaml:"buffer_limit_mib"`
	Providers map[string]provider
	Clients   map[string]client
}
type provider struct {
	Adapter    string
	Base       string `yaml:"base_url"`
	Header     string `yaml:"auth_header"`
	SecretFile string `yaml:"secret_file"`
	Max        int    `yaml:"max_inflight"`
	Models     []string
	Enabled    []string
	Streaming  []string `yaml:"stream_enabled"`
	Proxy      string   `yaml:"https_proxy"`
}
type client struct {
	File  string `yaml:"key_file"`
	Allow []string
}
type account struct {
	id    string
	allow map[string]bool
}
type upstream struct {
	name    string
	conf    provider
	secret  string
	http    *http.Client
	slots   chan struct{}
	adapter adapter
}
type route struct {
	*upstream
	enabled, stream bool
}
type runtimeConfig struct {
	cfg    config
	keys   map[[32]byte]account
	routes map[string]route
}
type request struct {
	Native bool   `json:"-"`
	Model  string `json:"model"`
	Stream bool   `json:"stream"`
	Raw    []byte `json:"-"`
}
type adapter interface {
	build(request, route) (string, []byte, error)
	relay(*http.Response, *sink, request) error
}

var adapters = map[string]adapter{"openai": openAI{}, "gemini": gemini{}}
var safeName = regexp.MustCompile("^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,110}$")

func readKey(path string) (string, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return "", errors.New("cannot read key file")
	}
	v := strings.TrimSpace(string(b))
	if len(v) < 16 || len(v) > 512 || strings.ContainsAny(v, " \t\n\r") {
		return "", errors.New("invalid key file")
	}
	return v, nil
}
func readConfig(path string) (*runtimeConfig, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var c config
	dec := yaml.NewDecoder(bytes.NewReader(b))
	dec.KnownFields(true)
	if dec.Decode(&c) != nil || dec.Decode(new(any)) != io.EOF {
		return nil, errors.New("invalid YAML, unknown field or extra document")
	}
	host, _, err := net.SplitHostPort(c.Listen)
	if err != nil || !net.ParseIP(host).IsLoopback() {
		return nil, errors.New("listen must be loopback")
	}
	if c.BodyMiB == 0 {
		c.BodyMiB = 16
	}
	if c.BufferMiB == 0 {
		c.BufferMiB = 96
	}
	if c.BodyMiB < 1 || c.BodyMiB > 64 || c.BufferMiB < c.BodyMiB || c.BufferMiB > 1024 {
		return nil, errors.New("invalid byte limits")
	}
	rt := &runtimeConfig{c, make(map[[32]byte]account), make(map[string]route)}
	for name, p := range c.Providers {
		ad := adapters[p.Adapter]
		u, err := url.Parse(p.Base)
		if !safeName.MatchString(name) || ad == nil || err != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || strings.HasSuffix(p.Base, "/") || len(p.Models) == 0 {
			return nil, errors.New("invalid provider")
		}
		if u.Scheme != "https" && !(u.Scheme == "http" && net.ParseIP(u.Hostname()).IsLoopback() && p.Adapter == "openai") {
			return nil, errors.New("HTTPS required except local OpenAI")
		}
		if p.Header == "" {
			p.Header = "Authorization"
		}
		if p.Header != "Authorization" && p.Header != "x-goog-api-key" && p.Header != "api-key" {
			return nil, errors.New("unsupported auth_header")
		}
		up := &upstream{name: name, conf: p, adapter: ad}
		if p.Max < 0 || p.Max > 4096 || p.Adapter == "gemini" && p.Max == 0 {
			return nil, errors.New("invalid max_inflight")
		}
		if p.Max > 0 {
			up.slots = make(chan struct{}, p.Max)
		}
		if p.SecretFile != "" && len(p.Enabled) > 0 {
			up.secret, err = readKey(p.SecretFile)
			if err != nil {
				return nil, fmt.Errorf("provider %s: %w", name, err)
			}
		}
		if p.Adapter == "gemini" && up.secret == "" && len(p.Enabled) > 0 {
			return nil, errors.New("missing Gemini credential")
		}
		timeLimit := 875 * time.Second
		if p.Adapter == "gemini" {
			timeLimit = 180 * time.Second
		}
		tr := &http.Transport{DialContext: (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext, MaxIdleConnsPerHost: 64, IdleConnTimeout: 60 * time.Second, TLSHandshakeTimeout: 10 * time.Second, ResponseHeaderTimeout: timeLimit, DisableCompression: true}
		if p.Proxy != "" {
			pu, e := url.Parse(p.Proxy)
			if e != nil || pu.Host == "" || pu.User != nil || u.Scheme != "https" || (pu.Scheme != "http" && pu.Scheme != "https") {
				return nil, errors.New("invalid proxy")
			}
			tr.Proxy = http.ProxyURL(pu)
		}
		up.http = &http.Client{Transport: tr, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
		flags := map[string]route{}
		for _, m := range p.Models {
			if !safeName.MatchString(m) || rt.routes[m].upstream != nil || flags[m].upstream != nil {
				return nil, errors.New("invalid or duplicate model")
			}
			flags[m] = route{up, false, false}
		}
		for _, m := range p.Enabled {
			r, ok := flags[m]
			if !ok {
				return nil, errors.New("unknown enabled model")
			}
			r.enabled = true
			flags[m] = r
		}
		for _, m := range p.Streaming {
			r := flags[m]
			if !r.enabled {
				return nil, errors.New("streaming model not enabled")
			}
			r.stream = true
			flags[m] = r
		}
		for m, r := range flags {
			rt.routes[m] = r
		}
	}
	for name, c := range c.Clients {
		if !safeName.MatchString(name) || len(c.Allow) == 0 {
			return nil, errors.New("invalid client")
		}
		key, err := readKey(c.File)
		if err != nil {
			return nil, fmt.Errorf("client %s: %w", name, err)
		}
		hash := sha256.Sum256([]byte(key))
		if _, exists := rt.keys[hash]; exists {
			return nil, errors.New("duplicate client credential")
		}
		a := account{name, map[string]bool{}}
		for _, m := range c.Allow {
			if _, ok := rt.routes[m]; !ok {
				return nil, errors.New("unknown client model")
			}
			a.allow[m] = true
		}
		rt.keys[hash] = a
	}
	if len(rt.keys) == 0 || len(rt.routes) == 0 {
		return nil, errors.New("empty clients or providers")
	}
	return rt, nil
}
