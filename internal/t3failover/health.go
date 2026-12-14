//go:build unix

package t3failover

import (
	"context"
	"net/http"
	"sync"
	"time"

	"github.com/MoeForge/moego/json"
	"github.com/sirupsen/logrus"
)

type accountHealth struct {
	EmailVerified bool   `json:"emailVerified"`
	Reason        string `json:"reason,omitempty"`
}

type hostHealth struct {
	State       string          `json:"state"`
	Reason      string          `json:"reason"`
	LastFrameAt time.Time       `json:"lastFrameAt"`
	Verified    int             `json:"verifiedAccounts"`
	Unverified  int             `json:"unverifiedEmailAccounts"`
	Switches    int             `json:"switches"`
	Exhausted   int             `json:"exhaustedEpisodes"`
	Accounts    []accountHealth `json:"accounts"`
}

type decision struct {
	At     time.Time `json:"at"`
	Host   string    `json:"host"`
	Reason string    `json:"reason"`
}

type poolHealth struct {
	Healthy       bool      `json:"healthy"`
	LastSuccessAt time.Time `json:"lastSuccessAt"`
}

type health struct {
	mu        sync.Mutex
	hosts     map[string]hostHealth
	pool      poolHealth
	decisions []decision
}

func (c *Controller) change(host string, fn func(*hostHealth)) {
	c.health.mu.Lock()
	defer c.health.mu.Unlock()
	h := c.health.hosts[host]
	fn(&h)
	c.health.hosts[host] = h
}

func (c *Controller) record(host, reason string) {
	c.health.mu.Lock()
	defer c.health.mu.Unlock()
	h := c.health.hosts[host]
	switch reason {
	case "switched":
		h.Switches++
	case "exhausted":
		h.Exhausted++
	}
	c.health.hosts[host] = h
	c.health.decisions = append(c.health.decisions, decision{c.now(), host, reason})
	if len(c.health.decisions) > 100 {
		c.health.decisions = c.health.decisions[1:]
	}
}

func (c *Controller) readiness(ctx context.Context) map[string]bool {
	ready := c.pool.ready(ctx)
	if ctx.Err() != nil {
		return nil
	}
	c.health.mu.Lock()
	c.health.pool.Healthy = ready != nil
	if ready != nil {
		c.health.pool.LastSuccessAt = c.now()
	}
	c.health.mu.Unlock()
	return ready
}

func (c *Controller) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet || r.URL.Path != "/health" {
		http.NotFound(w, r)
		return
	}
	result := struct {
		Hosts     map[string]hostHealth `json:"hosts"`
		Pool      poolHealth            `json:"pool"`
		Journal   bool                  `json:"journalHealthy"`
		Decisions []decision            `json:"decisions"`
	}{Hosts: map[string]hostHealth{}, Journal: c.journal.healthy()}
	c.health.mu.Lock()
	result.Pool = c.health.pool
	result.Decisions = append([]decision{}, c.health.decisions...)
	now := c.now()
	if now.Sub(result.Pool.LastSuccessAt) > 2*poolInterval {
		result.Pool.Healthy = false
	}
	ok := result.Pool.Healthy && result.Journal
	for host, h := range c.health.hosts {
		if h.State == "watching" && now.Sub(h.LastFrameAt) > 2*20*time.Second {
			h.State = "disconnected"
			h.Reason = "stale_frames"
		}
		result.Hosts[host] = h
		ok = ok && h.State == "watching"
	}
	c.health.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	if !ok {
		w.WriteHeader(http.StatusServiceUnavailable)
	}
	if err := json.NewEncoder(w).Encode(result); err != nil {
		logrus.Warn("health response failed")
	}
}
