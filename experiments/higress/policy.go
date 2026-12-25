// Selection state is per WASM worker. Run one worker or enforce capacity externally.
package main

import (
	"math"
	"time"
)

type Device struct {
	Address                     string
	Weight                      float64
	Slots, Context, Budget, Min int
	Tools, Thinking             bool
}
type Binding struct {
	At     time.Time
	Device int
	Tool   bool
}
type Config struct {
	Nodes      []Device
	TTLSeconds int
	Capacity   int
	HandoffMS  int
	Busy, Used []int
	Bound      map[string]Binding
}
type Input struct {
	Key                       string
	Budgets, Active, Reserved []int
	Healthy                   []bool
	Tool, Thinking, Follow    bool
}

func (c *Config) remember(k string, b Binding) {
	if k == "" {
		return
	}
	if _, known := c.Bound[k]; !known && len(c.Bound) >= c.Capacity {
		var key string
		var oldest time.Time
		for s, z := range c.Bound {
			if key == "" || z.At.Before(oldest) {
				key = s
				oldest = z.At
			}
		}
		delete(c.Bound, key)
	}
	c.Bound[k] = b
}
func (c Config) choose(r Input, now time.Time) (int, string) {
	best, score := -1, math.Inf(1)
	reason := "weighted"
	last, known := c.Bound[r.Key]
	if known && now.Sub(last.At) >= time.Duration(c.TTLSeconds)*time.Second {
		known = false
		delete(c.Bound, r.Key)
	}
	for i, n := range c.Nodes {
		cost := r.Budgets[i]
		if !r.Healthy[i] || cost <= 0 || cost < n.Min || cost > n.Context || r.Tool && !n.Tools || r.Thinking && !n.Thinking {
			continue
		}
		busy := max(c.Busy[i], r.Active[i])
		reserved := max(c.Used[i], r.Reserved[i])
		if busy >= n.Slots || reserved+cost > n.Budget {
			continue
		}
		if known && i == last.Device {
			if r.Follow && last.Tool && now.Sub(last.At) < time.Duration(c.HandoffMS)*time.Millisecond {
				return i, "handoff"
			}
			return i, "session"
		}
		pending := 0
		for key, h := range c.Bound {
			if key != r.Key && h.Tool && h.Device == i && now.Sub(h.At) < time.Duration(c.HandoffMS)*time.Millisecond {
				pending++
			}
		}
		value := float64(1+busy+pending)/n.Weight + float64(reserved+cost)/float64(n.Budget)
		if pending+busy >= n.Slots {
			value += 1000
		}
		if value < score {
			best = i
			score = value
		}
	}
	if known {
		reason = "fallback"
	}
	return best, reason
}
