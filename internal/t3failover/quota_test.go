//go:build unix

package t3failover

import (
	"testing"
	"time"

	"github.com/MoeForge/moego/json"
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
		{"weekly", weekly, QuotaExhausted},
		{"weekly and short", weekly + "," + short, QuotaExhausted},
		{"5h", `{"bucketId":"gemini-5h","remainingFraction":0}`, QuotaExhausted},
		{"elapsed", past, QuotaExhaustedElapsed},
		{"one elapsed", past + "," + weekly, QuotaExhausted},
		{"future", `{"bucketId":"gemini-weekly","remainingFraction":0,"resetTime":"2027-01-01T00:00:00Z"}`, QuotaExhausted},
		{"disabled", short + `,{"bucketId":"gemini-weekly","disabled":true}`, QuotaAvailable},
		{"missing", `{"bucketId":"gemini-5h"}`, QuotaUnknown},
		{"null", `{"bucketId":"gemini-5h","remainingFraction":null}`, QuotaUnknown},
		{"negative", `{"bucketId":"gemini-5h","remainingFraction":-1}`, QuotaUnknown},
		{"malformed", `{"bucketId":"gemini-5h","remainingFraction":1.2}`, QuotaUnknown},
		{"bad reset", `{"bucketId":"gemini-5h","remainingFraction":0,"resetTime":"bad"}`, QuotaUnknown},
		{"duplicate", short + `,{"bucketId":"gemini-5h","remainingFraction":0}`, QuotaUnknown},
		{"disabled only", `{"bucketId":"gemini-5h","disabled":true}`, QuotaUnknown},
		{"unrelated", `{"bucketId":"3p-5h","remainingFraction":0}`, QuotaUnknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var u usage
			if err := json.Unmarshal([]byte(`{"groups":[{"buckets":[`+tc.buckets+`]}]}`), &u); err != nil {
				t.Fatal(err)
			}
			if got := classify(u, "gemini", now).state; got != tc.want {
				t.Fatalf("got %v want %v", got, tc.want)
			}
		})
	}
}

func TestRanking(t *testing.T) {
	first := time.Unix(1, 0)
	later := time.Unix(2, 0)
	ranked := []quota{{QuotaAvailable, first, .1}, {QuotaAvailable, first, .9}, {QuotaAvailable, later, .1}, {QuotaAvailable, time.Time{}, 1}, {}}
	for i, q := range ranked {
		for j, other := range ranked {
			if q.betterThan(other) != (i < j) {
				t.Errorf("rank %d vs %d", i, j)
			}
		}
	}
}
