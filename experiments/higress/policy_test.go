package main

import (
	"testing"
	"time"
)

func demo() (Config, Input, time.Time) {
	c := Config{Nodes: []Device{{Address: "a", Slots: 2, Context: 131072, Budget: 205000, Weight: .34, Tools: true, Thinking: true}, {Address: "b", Slots: 2, Context: 131072, Budget: 262144, Weight: 1, Tools: true}}, Busy: make([]int, 2), Used: make([]int, 2), TTLSeconds: 900, Capacity: 2, HandoffMS: 1500, Bound: map[string]Binding{}}
	return c, Input{Key: "s", Budgets: []int{41000, 41000}, Active: make([]int, 2), Reserved: make([]int, 2), Healthy: []bool{true, true}, Tool: true}, time.Unix(10, 0)
}
func TestHardLimits(t *testing.T) {
	c, r, now := demo()
	if i, _ := c.choose(r, now); i != 1 {
		t.Fatal("throughput weight")
	}
	r.Thinking = true
	if i, _ := c.choose(r, now); i != 0 {
		t.Fatal("thinking")
	}
	r.Reserved[0] = 170000
	if i, _ := c.choose(r, now); i != -1 {
		t.Fatal("budget")
	}
	r.Thinking = false
	r.Active[1] = 2
	if i, _ := c.choose(r, now); i != -1 {
		t.Fatal("saturated")
	}
	r.Active[1] = 0
	r.Budgets[1] = 132000
	if i, _ := c.choose(r, now); i != -1 {
		t.Fatal("context")
	}
}
func TestSticky(t *testing.T) {
	c, r, now := demo()
	c.remember(r.Key, Binding{At: now, Device: 0, Tool: true})
	r.Follow = true
	if i, h := c.choose(r, now.Add(500*time.Millisecond)); i != 0 || h != "handoff" {
		t.Fatal(i, h)
	}
	if i, h := c.choose(r, now.Add(2*time.Second)); i != 0 || h != "session" {
		t.Fatal(i, h)
	}
	r.Healthy[0] = false
	if i, h := c.choose(r, now); i != 1 || h != "fallback" {
		t.Fatal(i, h)
	}
	r.Healthy[0] = true
	c.Busy[0] = 2
	if i, h := c.choose(r, now); i != 1 || h != "fallback" {
		t.Fatal(i, h)
	}
	c.Busy[0] = 0
	if i, h := c.choose(r, now.Add(time.Hour)); i != 1 || h != "weighted" {
		t.Fatal(i, h)
	}
}
func TestHoldAndEviction(t *testing.T) {
	c, r, now := demo()
	c.remember("other", Binding{At: now, Device: 1, Tool: true})
	r.Active[1] = 1
	if i, _ := c.choose(r, now); i != 0 {
		t.Fatal(i)
	}
	c.remember("one", Binding{At: now.Add(time.Second)})
	c.remember("two", Binding{At: now.Add(2 * time.Second)})
	if len(c.Bound) != 2 {
		t.Fatal("capacity")
	}
	if _, ok := c.Bound["other"]; ok {
		t.Fatal("eviction")
	}
}
