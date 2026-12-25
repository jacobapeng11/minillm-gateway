package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"github.com/higress-group/proxy-wasm-go-sdk/proxywasm"
	"github.com/higress-group/proxy-wasm-go-sdk/proxywasm/types"
	"github.com/higress-group/wasm-go/pkg/wrapper"
	"github.com/tidwall/gjson"
	"strconv"
	"strings"
	"time"
)

type Lease struct {
	Id, Cost       int
	Key            string
	OK, Done, Tool bool
	Tail           []byte
}

func main() {}
func init() {
	wrapper.SetCtx("hetero", wrapper.ParseConfig(parse), wrapper.ProcessRequestHeaders(header), wrapper.ProcessRequestBody(route), wrapper.ProcessResponseHeaders(response), wrapper.ProcessStreamingResponseBody(stream), wrapper.ProcessStreamDone(finish))
}
func parse(v gjson.Result, c *Config) error {
	if err := json.Unmarshal([]byte(v.Raw), c); err != nil {
		return err
	}
	n := len(c.Nodes)
	if n == 0 || c.Capacity < 1 || c.TTLSeconds < 1 || c.HandoffMS < 0 {
		return fmt.Errorf("bad config")
	}
	seen := map[string]bool{}
	for _, d := range c.Nodes {
		if d.Weight <= 0 || d.Slots < 1 || d.Budget < 1 || d.Context < 1 || d.Address == "" || seen[d.Address] {
			return fmt.Errorf("bad endpoint")
		}
		seen[d.Address] = true
	}
	c.Busy = make([]int, n)
	c.Used = make([]int, n)
	c.Bound = make(map[string]Binding)
	return nil
}
func get(k string) string { x, _ := proxywasm.GetHttpRequestHeader(k); return x }
func read(k string, n int) []int {
	s := strings.Split(get(k), ",")
	if len(s) != n {
		return nil
	}
	a := make([]int, n)
	for i, x := range s {
		v, e := strconv.Atoi(x)
		if e != nil || v < 0 || v > 1<<26 {
			return nil
		}
		a[i] = v
	}
	return a
}
func reject(status uint32) types.Action {
	_ = proxywasm.SendHttpResponse(status, [][2]string{{"content-type", "application/json"}}, []byte("{\"error\":\"no eligible endpoint\"}"), -1)
	return types.ActionPause
}
func header(ctx wrapper.HttpContext, c Config) types.Action {
	ctx.SetRequestBodyBufferLimit(8 << 20)
	return types.HeaderStopIteration
}
func route(ctx wrapper.HttpContext, c Config, body []byte) types.Action {
	n := len(c.Nodes)
	r := Input{Budgets: read("x-token-budgets", n), Active: read("x-running", n), Reserved: read("x-reserved-tokens", n), Healthy: make([]bool, n)}
	if r.Budgets == nil || r.Active == nil || r.Reserved == nil || !gjson.ValidBytes(body) {
		return reject(400)
	}
	id := get("x-session-id")
	if len(id) > 0 && len(id) <= 256 {
		r.Key = fmt.Sprintf("%x", sha256.Sum256([]byte(id)))
	}
	r.Tool = gjson.GetBytes(body, "tools.#").Int() > 0
	r.Thinking = gjson.GetBytes(body, "chat_template_kwargs.enable_thinking").Bool()
	m := gjson.GetBytes(body, "messages.#").Int()
	r.Follow = m > 0 && gjson.GetBytes(body, fmt.Sprintf("messages.%d.role", m-1)).String() == "tool"
	hosts, err := proxywasm.GetUpstreamHosts()
	if err != nil {
		return reject(503)
	}
	for _, h := range hosts {
		if gjson.Get(h[1], "health_status").String() == "Healthy" {
			for j, d := range c.Nodes {
				if d.Address == h[0] {
					r.Healthy[j] = true
				}
			}
		}
	}
	i, how := c.choose(r, time.Now())
	if i < 0 {
		return reject(429)
	}
	_ = proxywasm.ReplaceHttpRequestHeader("x-policy-route", how+"."+strconv.Itoa(i))
	if proxywasm.SetUpstreamOverrideHost([]byte(c.Nodes[i].Address)) != nil {
		return reject(503)
	}
	c.Busy[i]++
	c.Used[i] += r.Budgets[i]
	ctx.SetContext("lease", &Lease{Id: i, Cost: r.Budgets[i], Key: r.Key})
	return types.ActionContinue
}
func lease(ctx wrapper.HttpContext) *Lease { l, _ := ctx.GetContext("lease").(*Lease); return l }
func response(ctx wrapper.HttpContext, c Config) types.Action {
	if l := lease(ctx); l != nil {
		st, _ := proxywasm.GetHttpResponseHeader(":status")
		l.OK = st == "200"
	}
	return types.ActionContinue
}
func stream(ctx wrapper.HttpContext, c Config, b []byte, end bool) []byte {
	if l := lease(ctx); l != nil {
		buf := append(l.Tail, b...)
		l.Done = l.Done || bytes.Contains(buf, []byte("data: [DONE]"))
		l.Tool = l.Tool || bytes.Contains(buf, []byte("\"finish_reason\":\"tool_calls\"")) || bytes.Contains(buf, []byte("\"finish_reason\": \"tool_calls\""))
		l.Tail = append([]byte(nil), buf[max(0, len(buf)-48):]...)
	}
	return b
}
func finish(ctx wrapper.HttpContext, c Config) {
	if l := lease(ctx); l != nil {
		c.Busy[l.Id]--
		c.Used[l.Id] -= l.Cost
		if l.OK && l.Done {
			c.remember(l.Key, Binding{Device: l.Id, At: time.Now(), Tool: l.Tool})
		}
	}
}
