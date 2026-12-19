//go:build unix

package t3failover

import (
	"context"
	"errors"
	"io"
	"math"
	"net/http"
	"strings"
	"time"

	"github.com/MoeForge/moego/json"
	"github.com/sirupsen/logrus"
)

type quotaState int

const (
	QuotaUnknown quotaState = iota
	QuotaAvailable
	QuotaExhausted
	QuotaExhaustedElapsed
)

type bucket struct {
	BucketID          *string
	RemainingFraction *float64
	Disabled          *bool
	ResetTime         *string
}

type usage struct{ Groups []struct{ Buckets []bucket } }

type quota struct {
	state         quotaState
	weeklyReset   time.Time
	fiveHourReset time.Time
	remaining     float64
}

func familyOf(model string, overrides map[string]string) string {
	if family, ok := overrides[model]; ok {
		return family
	}
	slug := strings.ToLower(model)
	if strings.HasPrefix(slug, "gemini-") {
		return "gemini"
	}
	if strings.HasPrefix(slug, "claude-") || strings.HasPrefix(slug, "gpt-") {
		return "3p"
	}
	return "unknown"
}

func classify(u usage, family string, now time.Time) quota {
	if family != "gemini" && family != "3p" {
		return quota{}
	}
	q := quota{state: QuotaAvailable, remaining: 1}
	type reading struct {
		remaining float64
		reset     time.Time
	}
	seen := map[string]reading{}
	for _, group := range u.Groups {
		for _, b := range group.Buckets {
			if b.Disabled != nil && *b.Disabled {
				continue
			}
			if b.BucketID == nil {
				return quota{}
			}
			id := *b.BucketID
			if id != family+"-5h" && id != family+"-weekly" {
				continue
			}
			if b.RemainingFraction == nil {
				return quota{}
			}
			f := *b.RemainingFraction
			if math.IsNaN(f) || f < 0 || f > 1 {
				return quota{}
			}
			var reset time.Time
			if b.ResetTime != nil {
				parsed, err := time.Parse(time.RFC3339Nano, *b.ResetTime)
				if err != nil {
					return quota{}
				}
				reset = parsed.UTC()
			}
			item := reading{remaining: f, reset: reset}
			if prev, ok := seen[id]; ok && prev != item {
				return quota{}
			}
			seen[id] = item
			q.remaining = min(q.remaining, f)
			if reset.After(now) {
				if id == family+"-weekly" {
					q.weeklyReset = reset
				} else {
					q.fiveHourReset = reset
				}
			}
			if f == 0 && q.state != QuotaExhausted {
				q.state = QuotaExhaustedElapsed
				if b.ResetTime == nil || reset.After(now) {
					q.state = QuotaExhausted
				}
			}
		}
	}
	if len(seen) == 0 {
		return quota{}
	}
	return q
}

func (q quota) betterThan(other quota) bool {
	if q.state != QuotaAvailable {
		return false
	}
	if other.state != QuotaAvailable {
		return true
	}
	if !q.weeklyReset.Equal(other.weeklyReset) {
		return !q.weeklyReset.IsZero() && (other.weeklyReset.IsZero() || q.weeklyReset.Before(other.weeklyReset))
	}
	if !q.fiveHourReset.Equal(other.fiveHourReset) {
		return !q.fiveHourReset.IsZero() && (other.fiveHourReset.IsZero() || q.fiveHourReset.Before(other.fiveHourReset))
	}
	return q.remaining < other.remaining
}

func noRedirect(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }

func readResponse(resp *http.Response, out any) error {
	defer func() {
		if errClose := resp.Body.Close(); errClose != nil {
			logrus.Warn("HTTP response close failed")
		}
	}()
	if resp.StatusCode != http.StatusOK {
		return errors.New("unexpected HTTP status")
	}
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, out)
}

type pool struct {
	url string
}

func (p *pool) get(ctx context.Context, path, email string, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.url+path, nil)
	if err != nil {
		return err
	}
	if email != "" {
		req.Header.Set("X-Agy-Account", email)
	}
	client := http.Client{CheckRedirect: noRedirect}
	resp, errDo := client.Do(req)
	if errDo != nil {
		return errDo
	}
	return readResponse(resp, out)
}

func (p *pool) ready(ctx context.Context) map[string]bool {
	var body struct {
		Accounts []struct {
			Email string
			Ready bool
		}
	}
	if p.get(ctx, "/health", "", &body) != nil {
		return nil
	}
	accounts := map[string]bool{}
	for _, a := range body.Accounts {
		email := normalize(a.Email)
		if _, ok := accounts[email]; ok || email == "" {
			return nil
		}
		accounts[email] = a.Ready
	}
	for _, ready := range accounts {
		if ready {
			return accounts
		}
	}
	return nil
}

func (p *pool) usage(ctx context.Context, email string) (usage, bool) {
	var u usage
	if p.get(ctx, "/usage?includeDisabled=1", email, &u) != nil {
		return usage{}, false
	}
	return u, true
}

func (p *pool) check(ctx context.Context, email, family string, now func() time.Time) quota {
	u, ok := p.usage(ctx, email)
	if !ok {
		return quota{}
	}
	return classify(u, family, now())
}
