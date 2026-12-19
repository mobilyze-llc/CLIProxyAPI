//go:build unix

package t3failover

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/MoeForge/moego/json"
	"github.com/MoeForge/moego/ojson"
)

func TestConfig(t *testing.T) {
	const good = `{"healthAddr":"127.0.0.1:8322","stateDir":"state","poolUrl":"http://localhost:8321","hosts":[{"name":"bee","baseUrl":"https://bee","tokenFile":"token","accounts":[{"instanceId":"a","email":"A@example.org"},{"instanceId":"b","email":"b@example.org"}]}]}`
	for _, tc := range []struct {
		name, path, raw string
		config, token   os.FileMode
	}{
		{"valid", "", "", 0600, 0600},
		{"config mode", "", "", 0644, 0600}, {"token mode", "", "", 0600, 0640},
		{"loopback", "healthAddr", `"0.0.0.0:8322"`, 0600, 0600},
		{"blank host", "hosts.0.name", `" "`, 0600, 0600},
		{"duplicate host", "hosts.1", `{"name":"bee","baseUrl":"http://b","tokenFile":"token","accounts":[{"instanceId":"x","email":"e"}]}`, 0600, 0600},
		{"duplicate instance", "hosts.0.accounts.1.instanceId", `"a"`, 0600, 0600},
		{"duplicate email", "hosts.0.accounts.1.email", `" a@example.org "`, 0600, 0600},
		{"bad host", "hosts.0.baseUrl", `"https://"`, 0600, 0600},
		{"bad pool", "poolUrl", `"file://localhost:8321"`, 0600, 0600},
		{"empty accounts", "hosts.0.accounts", `[]`, 0600, 0600},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "config")
			token := filepath.Join(dir, "token")
			doc := ojson.NewDocString(good)
			if tc.path != "" && doc.SetRaw(tc.path, tc.raw) != nil {
				t.Fatal("fixture")
			}
			for file, content := range map[string]string{path: doc.String(), token: "abc"} {
				if err := os.WriteFile(file, []byte(content), 0600); err != nil {
					t.Fatal(err)
				}
			}
			if os.Chmod(path, tc.config) != nil || os.Chmod(token, tc.token) != nil {
				t.Fatal("chmod")
			}
			cfg, err := LoadConfig(path)
			if tc.name != "valid" {
				if err == nil {
					t.Fatal("accepted invalid config")
				}
				return
			}
			if err != nil || cfg.StateDir != filepath.Join(dir, "state") || cfg.Hosts[0].TokenFile != token || cfg.Hosts[0].Accounts[0].Email != "a@example.org" {
				t.Fatal("config resolution", err)
			}
		})
	}
}

func TestAccounts(t *testing.T) {
	a := Account{"a", "a@example.org"}
	p := provider{InstanceID: "a", Driver: "antigravity", Enabled: true, Installed: true, Status: "ready"}
	p.Auth.Status = "authenticated"
	for _, tc := range []struct {
		email    string
		verified bool
		reason   string
	}{{"A@example.org", true, ""}, {"", false, ""}, {"b@example.org", false, "email_mismatch"}} {
		p.Auth.Email = tc.email
		verified, reason := p.identity(a)
		if verified != tc.verified || reason != tc.reason {
			t.Error("incorrect identity result")
		}
	}
	r := run{ModelSelection: selection{Model: "antigravity-default"}}
	if p.supports("gemini-x") || concreteModel(r, projection{}, p) != "" {
		t.Fatal("empty catalog")
	}
	p.Models = []model{{"gemini-x", true}}
	if !p.supports("gemini-x") || p.supports("gemini-y") || concreteModel(r, projection{}, p) != "gemini-x" {
		t.Fatal("model resolution")
	}
	p.Availability = "unavailable"
	if p.supports("gemini-x") {
		t.Fatal("unavailable target")
	}
}

func TestConcreteSelectionModel(t *testing.T) {
	withDefault := provider{Models: []model{{Slug: "gemini-other"}, {Slug: "gemini-def", IsDefault: true}}}
	noDefault := provider{Models: []model{{Slug: "gemini-other"}}}
	aliasDefault := provider{Models: []model{{Slug: "default", IsDefault: true}, {Slug: "antigravity-default", IsDefault: true}, {Slug: "", IsDefault: true}}}

	for _, tc := range []struct {
		name      string
		rawModel  string
		source    provider
		wantSlug  string
		wantAlias bool
		wantOK    bool
	}{
		{"concrete slug", "gemini-x", noDefault, "gemini-x", false, true},
		{"default alias resolved", "default", withDefault, "gemini-def", true, true},
		{"antigravity-default resolved", "antigravity-default", withDefault, "gemini-def", true, true},
		{"default unresolved empty catalog", "default", provider{}, "", true, false},
		{"default unresolved no isDefault", "default", noDefault, "", true, false},
		{"antigravity-default unresolved alias-only default", "antigravity-default", aliasDefault, "", true, false},
		{"empty model", "", withDefault, "", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			slug, isAlias, ok := concreteSelectionModel(tc.rawModel, tc.source)
			if slug != tc.wantSlug || isAlias != tc.wantAlias || ok != tc.wantOK {
				t.Fatalf("got (%q, %v, %v), want (%q, %v, %v)", slug, isAlias, ok, tc.wantSlug, tc.wantAlias, tc.wantOK)
			}
		})
	}
}

func failure() (thread, projection) {
	t := thread{ID: "thread", LatestRunID: "r", ProviderInstanceID: "a", Status: "failed", LastErrorClass: "usage_limit"}
	r := run{ID: "r", ProviderInstanceID: "a", Status: "failed", RootNodeID: "root", ModelSelection: selection{"a", "gemini-x", json.RawMessage(`{"z":false,"a":1}`)}}
	item := turnItem{ID: "e", Type: "error", Status: "failed", RunID: "r", NodeID: "root"}
	item.Failure.Class = "usage_limit"
	return t, projection{Thread: t, Runs: []run{r}, RuntimeRequests: []struct{ Status string }{}, TurnItems: []turnItem{item}}
}

func TestEligibility(t *testing.T) {
	now := time.Unix(100, 0)
	later := now.Add(time.Hour)
	raw := json.RawMessage(`{}`)
	for _, tc := range []struct {
		name   string
		allow  bool
		mutate func(*thread, *projection)
	}{
		{"fork", true, func(s *thread, p *projection) { s.Lineage.RelationshipToParent = "fork" }},
		{"subagent", false, func(s *thread, p *projection) { s.Lineage.RelationshipToParent = "subagent" }},
		{"delegation", false, func(s *thread, p *projection) { s.DelegatedFrom = &raw }},
		{"guest", false, func(s *thread, p *projection) { s.PendingGuestMessageCount = 1 }},
		{"tasks", false, func(s *thread, p *projection) { s.PendingBackgroundTasks = []json.RawMessage{raw} }},
		{"running child", false, func(s *thread, p *projection) { s.RunningSubagentCount = 1 }},
		{"snoozed", false, func(s *thread, p *projection) { s.SnoozedUntil = &later }},
		{"auto-snoozed", true, func(s *thread, p *projection) {
			s.SnoozedUntil = &later
			s.LimitRecovery = &limitRecovery{RunID: "r", ResetAt: &later, Snooze: true}
		}},
		{"auto-snooze run mismatch", false, func(s *thread, p *projection) {
			s.SnoozedUntil = &later
			s.LimitRecovery = &limitRecovery{RunID: "other", ResetAt: &later, Snooze: true}
		}},
		{"auto-snooze reset mismatch", false, func(s *thread, p *projection) {
			otherReset := later.Add(time.Minute)
			s.SnoozedUntil = &later
			s.LimitRecovery = &limitRecovery{RunID: "r", ResetAt: &otherReset, Snooze: true}
		}},
		{"auto-snooze disabled", false, func(s *thread, p *projection) {
			s.SnoozedUntil = &later
			s.LimitRecovery = &limitRecovery{RunID: "r", ResetAt: &later, Snooze: false}
		}},
		{"auto-snooze nil reset", false, func(s *thread, p *projection) {
			s.SnoozedUntil = &later
			s.LimitRecovery = &limitRecovery{RunID: "r", Snooze: true}
		}},
		{"settled", false, func(s *thread, p *projection) { s.SettledOverride = "settled" }},
		{"held queue", false, func(s *thread, p *projection) { p.Runs = append(p.Runs, run{ID: "q", Status: "queued"}) }},
		{"pending runtime", false, func(s *thread, p *projection) {
			p.RuntimeRequests = append(p.RuntimeRequests, struct{ Status string }{"pending"})
		}},
		{"steer", false, func(s *thread, p *projection) {
			p.TurnItems = append(p.TurnItems, turnItem{Type: "user_message", Status: "pending", InputIntent: "steer"})
		}},
		{"promoted", false, func(s *thread, p *projection) {
			p.TurnItems = append(p.TurnItems, turnItem{Type: "user_message", Status: "pending", InputIntent: "promoted_queued_to_steer"})
		}},
		{"historical queue", true, func(s *thread, p *projection) {
			p.TurnItems = append(p.TurnItems, turnItem{Type: "user_message", Status: "completed", InputIntent: "queued_turn"})
		}},
		{"different error", false, func(s *thread, p *projection) {
			item := p.TurnItems[0]
			item.ID = "f"
			item.Failure.Class = "transport"
			p.TurnItems = append(p.TurnItems, item)
		}},
		{"provider switch", false, func(s *thread, p *projection) { p.Thread.ProviderInstanceID = "b" }},
		{"completion order", true, func(s *thread, p *projection) {
			p.Runs[0].CompletedAt = &later
			p.Runs = append(p.Runs, run{ID: "old", Ordinal: 9, CompletedAt: &now}, run{ID: "never", Status: "cancelled"})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			shell, p := failure()
			tc.mutate(&shell, &p)
			_, ok := eligibleRun(shell, []thread{{ID: "other"}, shell}, p, now)
			if ok != tc.allow {
				t.Fatal("eligible", ok)
			}
		})
	}
}

func TestPullRequestWatchBackgroundTasks(t *testing.T) {
	now := time.Unix(100, 0)
	configured := map[string]bool{"a": true, "b": true}
	prWatch := json.RawMessage(`{"taskId":"pull-request-watch:42","kind":"monitor"}`)
	prWatchAwaited := json.RawMessage(`{"taskId":"pull-request-watch:owner/repo#99","kind":"monitor","awaited":true}`)
	cmdTask := json.RawMessage(`{"taskId":"cmd-1","kind":"command"}`)
	subagentTask := json.RawMessage(`{"taskId":"sub-1","kind":"subagent"}`)
	bgTask := json.RawMessage(`{"taskId":"bg-1","kind":"background_task"}`)
	otherMonitor := json.RawMessage(`{"taskId":"ci-watch:42","kind":"monitor"}`)

	for _, tc := range []struct {
		name  string
		tasks []json.RawMessage
		allow bool
	}{
		{"pr watch only", []json.RawMessage{prWatch}, true},
		{"pr watch awaited", []json.RawMessage{prWatchAwaited}, true},
		{"multiple pr watches", []json.RawMessage{prWatch, prWatchAwaited}, true},
		{"pr watch plus command", []json.RawMessage{prWatch, cmdTask}, false},
		{"pr watch plus subagent", []json.RawMessage{prWatch, subagentTask}, false},
		{"pr watch plus background_task", []json.RawMessage{prWatch, bgTask}, false},
		{"pr watch plus non-pr monitor", []json.RawMessage{prWatch, otherMonitor}, false},
		{"null entry", []json.RawMessage{json.RawMessage(`null`)}, false},
		{"array entry", []json.RawMessage{json.RawMessage(`[]`)}, false},
		{"empty object", []json.RawMessage{json.RawMessage(`{}`)}, false},
		{"missing taskId", []json.RawMessage{json.RawMessage(`{"kind":"monitor"}`)}, false},
		{"empty pr watch suffix", []json.RawMessage{json.RawMessage(`{"taskId":"pull-request-watch:","kind":"monitor"}`)}, false},
		{"wrong kind", []json.RawMessage{json.RawMessage(`{"taskId":"pull-request-watch:42","kind":"command"}`)}, false},
		{"non-string taskId", []json.RawMessage{json.RawMessage(`{"taskId":123,"kind":"monitor"}`)}, false},
		{"non-string kind", []json.RawMessage{json.RawMessage(`{"taskId":"pull-request-watch:42","kind":true}`)}, false},
		{"invalid json bytes", []json.RawMessage{json.RawMessage(`{"taskId":"pull-request-watch:42","kind":"monitor"`)}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			shell, p := failure()
			shell.PendingBackgroundTasks = tc.tasks
			_, okEligible := eligibleRun(shell, []thread{{ID: "other"}, shell}, p, now)
			if okEligible != tc.allow {
				t.Fatalf("eligibleRun got %v, want %v", okEligible, tc.allow)
			}
			idle := thread{ID: "idle", ProviderInstanceID: "a", Status: "completed", PendingBackgroundTasks: tc.tasks}
			if got := idle.steerable(configured, "b"); got != tc.allow {
				t.Fatalf("steerable got %v, want %v", got, tc.allow)
			}
		})
	}

	t.Run("stale family row blocks eligibleRun", func(t *testing.T) {
		shell, p := failure()
		shell.PendingBackgroundTasks = []json.RawMessage{prWatch}
		staleFamily := shell
		staleFamily.PendingBackgroundTasks = []json.RawMessage{prWatch, cmdTask}
		if _, ok := eligibleRun(shell, []thread{{ID: "other"}, staleFamily}, p, now); ok {
			t.Fatal("allowed eligibleRun when family row still carried a provider background task")
		}
	})
}

func TestIntent(t *testing.T) {
	_, p := failure()
	r := p.Runs[0]
	b := newIntent("host", "thread", r, "gemini-x", Account{"b", "eb"})
	c := newIntent("host", "thread", r, "gemini-x", Account{"c", "ec"})
	if b.CommandID != c.CommandID || b.MessageID != c.MessageID || b.MessageID == b.CommandID || string(b.ModelSelectionRaw) != `{"instanceId":"b","model":"gemini-x","options":{"z":false,"a":1}}` {
		t.Fatal("unstable IDs or changed model options")
	}
	r.ModelSelection.Model = "antigravity-default"
	if got := string(newIntent("host", "thread", r, "gemini-x", Account{"b", "eb"}).ModelSelectionRaw); got != `{"instanceId":"b","model":"gemini-x","options":{"z":false,"a":1}}` {
		t.Fatal("dispatched model alias", got)
	}
	r.ModelSelection.Options = nil
	if strings.Contains(string(newIntent("host", "thread", r, "gemini-x", Account{"b", "eb"}).ModelSelectionRaw), "options") {
		t.Error("added options")
	}
}
