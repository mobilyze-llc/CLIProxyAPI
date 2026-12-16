//go:build unix

package t3failover

import (
	"testing"
	"time"

	"github.com/MoeForge/moego/json"
	"github.com/MoeForge/moego/ojson"
)

func TestFamilies(t *testing.T) {
	for slug, want := range map[string]string{"GeMiNi-x": "gemini", "CLAUDE-haiku": "3p", "gpt-5": "3p", "opaque": "gemini", "gemini-special": "3p", "gemini": "unknown", "other": "unknown"} {
		if got := familyOf(slug, map[string]string{"opaque": "gemini", "gemini-special": "3p"}); got != want {
			t.Errorf("%s family %s", slug, got)
		}
	}
}

func TestBuckets(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	const weekly = `{"bucketId":"gemini-weekly","remainingFraction":0}`
	const short = `{"bucketId":"gemini-5h","remainingFraction":0.3}`
	const past = `{"bucketId":"gemini-5h","remainingFraction":0,"resetTime":"2025-01-01T00:00:00Z"}`
	for _, tc := range []struct {
		name, buckets string
		want          quotaState
	}{
		{"weekly", `[` + weekly + `]`, QuotaExhausted},
		{"weekly and short", `[` + weekly + "," + short + `]`, QuotaExhausted},
		{"5h", `[{"bucketId":"gemini-5h","remainingFraction":0}]`, QuotaExhausted},
		{"5h exhausted with weekly remaining", `[{"bucketId":"gemini-5h","remainingFraction":0},{"bucketId":"gemini-weekly","remainingFraction":0.8}]`, QuotaExhausted},
		{"elapsed", `[` + past + `]`, QuotaExhaustedElapsed},
		{"one elapsed", `[` + past + "," + weekly + `]`, QuotaExhausted},
		{"future", `[{"bucketId":"gemini-weekly","remainingFraction":0,"resetTime":"2027-01-01T00:00:00Z"}]`, QuotaExhausted},
		{"disabled", `[` + short + `,{"bucketId":"gemini-weekly","disabled":true}]`, QuotaAvailable},
		{"missing", `[{"bucketId":"gemini-5h"}]`, QuotaUnknown},
		{"null", `[{"bucketId":"gemini-5h","remainingFraction":null}]`, QuotaUnknown},
		{"negative", `[{"bucketId":"gemini-5h","remainingFraction":-1}]`, QuotaUnknown},
		{"malformed", `[{"bucketId":"gemini-5h","remainingFraction":1.2}]`, QuotaUnknown},
		{"bad reset", `[{"bucketId":"gemini-5h","remainingFraction":0,"resetTime":"bad"}]`, QuotaUnknown},
		{"duplicate", `[` + short + `,{"bucketId":"gemini-5h","remainingFraction":0}]`, QuotaUnknown},
		{"disabled only", `[{"bucketId":"gemini-5h","disabled":true}]`, QuotaUnknown},
		{"unrelated", `[{"bucketId":"3p-5h","remainingFraction":0}]`, QuotaUnknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var u usage
			doc := ojson.NewDocString(`{"groups":[{"buckets":[]}]}`)
			if err := doc.SetRaw("groups.0.buckets", tc.buckets); err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal(doc.Bytes(), &u); err != nil {
				t.Fatal(err)
			}
			if got := classify(u, "gemini", now).state; got != tc.want {
				t.Fatalf("got %v want %v", got, tc.want)
			}
		})
	}
}

func TestRanking(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	available := func(weekly, short string, remaining float64) quota {
		var u usage
		weeklyID, shortID := "gemini-weekly", "gemini-5h"
		u.Groups = append(u.Groups, struct{ Buckets []bucket }{[]bucket{
			{BucketID: &weeklyID, RemainingFraction: &remaining, ResetTime: &weekly},
			{BucketID: &shortID, RemainingFraction: &remaining, ResetTime: &short},
		}})
		return classify(u, "gemini", now)
	}
	const early = "2026-01-04T00:00:00Z"
	const late = "2026-01-07T00:00:00Z"
	const first = "2026-01-01T01:00:00Z"
	const later = "2026-01-01T05:00:00Z"
	const elapsed = "2025-12-31T00:00:00Z"
	ranked := []quota{
		available(early, first, .1),
		available(early, first, .9),
		available(early, later, .1),
		available(early, elapsed, .1),
		available(late, first, .1),
		available(elapsed, first, .1),
		available(elapsed, elapsed, 1),
		{},
	}
	for i, q := range ranked {
		for j, other := range ranked {
			if q.betterThan(other) != (i < j) {
				t.Errorf("rank %d vs %d", i, j)
			}
		}
	}
}
