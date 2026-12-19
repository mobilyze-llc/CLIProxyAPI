//go:build unix

package t3failover

import (
	"slices"
	"strings"
	"time"

	"github.com/MoeForge/moego/json"
	"github.com/MoeForge/moego/ojson"
)

const pullRequestWatchTaskIDPrefix = "pull-request-watch:"

type model struct {
	Slug      string
	IsDefault bool
}

type provider struct {
	InstanceID, Driver, Status, Availability string
	Enabled, Installed                       bool
	Auth                                     struct{ Status, Email string }
	Models                                   []model
}

func (p provider) identity(a Account) (bool, string) {
	if p.InstanceID != a.InstanceID || p.Driver != "antigravity" || !p.Enabled || !p.Installed || p.Auth.Status != "authenticated" {
		return false, "not_authenticated"
	}
	email := normalize(p.Auth.Email)
	if email != "" && email != a.Email {
		return false, "email_mismatch"
	}
	return email != "", ""
}

func (p provider) ready() bool {
	return (p.Status == "ready" || p.Status == "warning") && p.Availability != "unavailable"
}

func (p provider) supports(slug string) bool {
	return p.ready() && slices.ContainsFunc(p.Models, func(m model) bool { return m.Slug == slug })
}

type selection struct {
	InstanceID string          `json:"instanceId"`
	Model      string          `json:"model"`
	Options    json.RawMessage `json:"options,omitempty"`
}

type limitRecovery struct {
	RunID   string
	ResetAt *time.Time
	Snooze  bool
}

type thread struct {
	ID, LatestRunID, ProviderInstanceID, Status, LastErrorClass, SettledOverride string
	ActiveRunID, ArchivedAt                                                      *string
	SnoozedUntil                                                                 *time.Time
	LimitRecovery                                                                *limitRecovery
	HandoffBlocked                                                               bool
	PendingRuntimeRequest, DelegatedFrom                                         *json.RawMessage
	PendingGuestMessageCount, RunningSubagentCount                               int
	PendingBackgroundTasks                                                       []json.RawMessage
	Lineage                                                                      struct{ RelationshipToParent string }
}

func (t thread) retired() bool {
	return t.ArchivedAt != nil || t.SettledOverride == "settled" || t.Lineage.RelationshipToParent == "subagent" || t.DelegatedFrom != nil
}

func (t thread) autoSnoozed() bool {
	return t.LatestRunID != "" && t.SnoozedUntil != nil && t.LimitRecovery != nil && t.LimitRecovery.Snooze &&
		t.LimitRecovery.RunID == t.LatestRunID && t.LimitRecovery.ResetAt != nil &&
		t.SnoozedUntil.Equal(*t.LimitRecovery.ResetAt)
}

func isPullRequestWatchTask(raw json.RawMessage) bool {
	if !ojson.ValidBytes(raw) {
		return false
	}
	r := ojson.ParseBytes(raw)
	if !r.IsObject() {
		return false
	}
	taskID := r.Get("taskId")
	if taskID.Type != ojson.String || !strings.HasPrefix(taskID.Str, pullRequestWatchTaskIDPrefix) || len(taskID.Str) <= len(pullRequestWatchTaskIDPrefix) {
		return false
	}
	kind := r.Get("kind")
	return kind.Type == ojson.String && kind.Str == "monitor"
}

func (t thread) hasBlockingBackgroundTasks() bool {
	for _, raw := range t.PendingBackgroundTasks {
		if !isPullRequestWatchTask(raw) {
			return true
		}
	}
	return false
}

func (t thread) eligible(now time.Time) bool {
	return t.ID != "" && t.Status == "failed" && t.LastErrorClass == "usage_limit" && t.LatestRunID != "" &&
		t.ActiveRunID == nil && !t.retired() && (t.SnoozedUntil == nil || !t.SnoozedUntil.After(now) || t.autoSnoozed()) &&
		t.PendingRuntimeRequest == nil && t.PendingGuestMessageCount == 0 && !t.hasBlockingBackgroundTasks() && t.RunningSubagentCount == 0
}

func (t thread) steerable(configured map[string]bool, primary string) bool {
	if !configured[t.ProviderInstanceID] || t.ProviderInstanceID == primary || t.retired() {
		return false
	}
	if t.ActiveRunID != nil || t.HandoffBlocked {
		return false
	}
	switch t.Status {
	case "running", "queued", "preparing", "starting", "waiting":
		return false
	}
	if t.PendingRuntimeRequest != nil || t.PendingGuestMessageCount != 0 || t.hasBlockingBackgroundTasks() || t.RunningSubagentCount != 0 {
		return false
	}
	return !(t.Status == "failed" && t.LastErrorClass == "usage_limit") && t.LimitRecovery == nil
}

type run struct {
	ID, Status, ProviderInstanceID, RootNodeID, ProviderThreadID, UserMessageID, ManualContinuationOfRunID string
	Ordinal                                                                                                int
	StartedAt, CompletedAt                                                                                 *time.Time
	ModelSelection                                                                                         selection
}

type turnItem struct {
	ID, RunID, NodeID, Status, Type, InputIntent string
	UpdatedAt                                    time.Time
	Ordinal                                      int
	Failure                                      struct{ Class string }
}

type projection struct {
	Thread          thread
	Runs            []run
	RuntimeRequests []struct{ Status string }
	ProviderThreads []struct {
		ID, ProviderInstanceID string
		NativeMetadata         struct{ ModelSelection selection }
	}
	TurnItems []turnItem
}

func concreteSelectionModel(rawModel string, source provider) (string, bool, bool) {
	if rawModel == "" {
		return "", false, false
	}
	if rawModel != "default" && rawModel != "antigravity-default" {
		return rawModel, false, true
	}
	for _, m := range source.Models {
		if m.IsDefault && m.Slug != "" && m.Slug != "default" && m.Slug != "antigravity-default" {
			return m.Slug, true, true
		}
	}
	return "", true, false
}

func concreteModel(r run, p projection, source provider) string {
	if r.ModelSelection.Model != "antigravity-default" && r.ModelSelection.Model != "default" {
		return r.ModelSelection.Model
	}
	for _, pt := range p.ProviderThreads {
		if pt.ID != "" && pt.ID == r.ProviderThreadID && pt.ProviderInstanceID == r.ProviderInstanceID {
			slug := pt.NativeMetadata.ModelSelection.Model
			if slug != "" && slug != "default" && slug != "antigravity-default" {
				return slug
			}
		}
	}
	slug, _, _ := concreteSelectionModel(r.ModelSelection.Model, source)
	return slug
}

func latestExecutedRun(runs []run) run {
	var last run
	for _, r := range runs {
		if r.Status == "queued" || (r.Status == "cancelled" && r.StartedAt == nil) {
			continue
		}
		later := r.Ordinal > last.Ordinal
		if r.CompletedAt == nil || last.CompletedAt == nil {
			if r.CompletedAt != last.CompletedAt {
				later = r.CompletedAt == nil
			}
		} else if !r.CompletedAt.Equal(*last.CompletedAt) {
			later = r.CompletedAt.After(*last.CompletedAt)
		}
		if last.ID == "" || later {
			last = r
		}
	}
	return last
}

func (i turnItem) after(other turnItem) bool {
	if !i.UpdatedAt.Equal(other.UpdatedAt) {
		return i.UpdatedAt.After(other.UpdatedAt)
	}
	if i.Ordinal != other.Ordinal {
		return i.Ordinal > other.Ordinal
	}
	return i.ID > other.ID
}

func eligibleRun(shell thread, family []thread, p projection, now time.Time) (run, bool) {
	r := latestExecutedRun(p.Runs)
	if !shell.eligible(now) || r.ID != shell.LatestRunID || r.Status != "failed" || r.RootNodeID == "" ||
		r.ProviderInstanceID != shell.ProviderInstanceID || r.ModelSelection.InstanceID != r.ProviderInstanceID ||
		p.Thread.ID != shell.ID || p.Thread.ProviderInstanceID != r.ProviderInstanceID || p.Thread.DelegatedFrom != nil || p.Thread.Lineage.RelationshipToParent == "subagent" ||
		p.RuntimeRequests == nil || p.TurnItems == nil {
		return run{}, false
	}
	idx := slices.IndexFunc(family, func(t thread) bool { return t.ID == shell.ID })
	if idx < 0 || !family[idx].eligible(now) || family[idx].LatestRunID != r.ID || family[idx].ProviderInstanceID != r.ProviderInstanceID {
		return run{}, false
	}
	for _, other := range p.Runs {
		switch other.Status {
		case "queued", "preparing", "starting", "running", "waiting":
			return run{}, false
		}
		if other.ManualContinuationOfRunID == r.ID {
			return run{}, false
		}
	}
	for _, req := range p.RuntimeRequests {
		if req.Status == "pending" {
			return run{}, false
		}
	}
	var root *turnItem
	for _, item := range p.TurnItems {
		if item.Type == "user_message" && item.Status == "pending" {
			switch item.InputIntent {
			case "steer", "promoted_queued_to_steer", "queued_turn":
				return run{}, false
			}
		}
		if item.Type == "error" && item.Status == "failed" && item.RunID == r.ID && item.NodeID == r.RootNodeID && (root == nil || item.after(*root)) {
			root = &item
		}
	}
	return r, root != nil && root.Failure.Class == "usage_limit"
}
