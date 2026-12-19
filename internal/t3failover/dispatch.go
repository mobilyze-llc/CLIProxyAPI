//go:build unix

package t3failover

import (
	"bytes"
	"context"
	"slices"

	"github.com/MoeForge/moego/json"
)

type candidate struct {
	Account
	provider
}

func (s *session) providers(ctx context.Context) map[string]candidate {
	var result struct{ Providers []provider }
	if s.call(ctx, "server.getConfig", struct{}{}, &result) != nil {
		return nil
	}
	valid := map[string]candidate{}
	verified := 0
	observations := make([]accountHealth, len(s.Accounts))
	for n, a := range s.Accounts {
		index := slices.IndexFunc(result.Providers, func(p provider) bool { return p.InstanceID == a.InstanceID })
		if index < 0 {
			observations[n].Reason = "missing_provider"
			continue
		}
		p := result.Providers[index]
		emailVerified, reason := p.identity(a)
		observations[n] = accountHealth{emailVerified, reason}
		if reason != "" {
			if reason == "email_mismatch" {
				s.record(s.Name, reason)
			}
			continue
		}
		if emailVerified {
			verified++
		}
		valid[a.InstanceID] = candidate{a, p}
	}
	s.change(s.Name, func(h *hostHealth) {
		h.Accounts = observations
		h.Verified = verified
		h.Unverified = len(valid) - verified
	})
	return valid
}

func (s *session) projection(ctx context.Context, id string, fields ...string) (projection, error) {
	var p projection
	err := s.call(ctx, "orchestration.getThreadProjection", struct {
		ID     string   `json:"threadId"`
		Fields []string `json:"fields"`
	}{id, fields}, &p)
	return p, err
}

func (s *session) checkThread(ctx context.Context, t thread) (run, projection, bool) {
	p, err := s.projection(ctx, t.ID, "runs", "runtimeRequests", "providerThreads", "turnItems")
	if err != nil {
		return run{}, projection{}, false
	}
	var family struct{ Threads []thread }
	if s.call(ctx, "orchestration.getThreadFamily", struct {
		ID string `json:"threadId"`
	}{t.ID}, &family) != nil {
		return run{}, projection{}, false
	}
	r, ok := eligibleRun(t, family.Threads, p, s.now())
	return r, p, ok
}

func (s *session) reconcile(ctx context.Context, t thread, e episode) (episode, bool) {
	p, err := s.projection(ctx, e.ThreadID, "runs")
	if err != nil || p.Runs == nil {
		return e, false
	}
	latest := latestExecutedRun(p.Runs)
	linked := false
	changed := false
	switched := false
	for source, i := range e.Intents {
		match := slices.IndexFunc(p.Runs, func(r run) bool { return r.ManualContinuationOfRunID == source || r.UserMessageID == i.MessageID })
		if match >= 0 {
			r := p.Runs[match]
			if r.ProviderInstanceID == i.TargetInstanceID && ((r.ID == t.LatestRunID && t.ProviderInstanceID == r.ProviderInstanceID) || (r.ID == latest.ID && t.LatestRunID == source)) {
				linked = true
			}
			switched = switched || i.State == "pending"
			if i.State != "confirmed" {
				i.State = "confirmed"
				changed = true
			}
		} else if latest.ID == source && t.LatestRunID == source && latest.ProviderInstanceID == t.ProviderInstanceID {
			linked = true
			if t.retired() && i.State != "superseded" {
				i.State = "superseded"
				changed = true
			}
		} else if i.State != "confirmed" {
			i.State = "superseded"
			changed = true
		}
		e.Intents[source] = i
	}
	if !linked || t.ID == "" || latest.Status == "completed" || (t.Status == "failed" && t.LastErrorClass != "usage_limit") {
		e.State = "resolved"
		changed = true
	}
	if changed && !s.journal.save(ctx, e) {
		return e, false
	}
	if switched {
		s.record(s.Name, "switched")
		s.requestSteering()
	}
	if e.State == "resolved" {
		return episode{}, latest.ID == t.LatestRunID && latest.ManualContinuationOfRunID == "" && latest.ID != e.RootRunID
	}
	return e, e.State == "active" && latest.ID == t.LatestRunID && e.Intents[latest.ID].State != "superseded"
}

func (s *session) evaluate(ctx context.Context, id string, t thread) {
	if !s.journal.healthy() {
		return
	}
	e := s.journal.lookup(s.Name, id)
	if e.State != "" {
		reconciled, ok := s.reconcile(ctx, t, e)
		if !ok {
			return
		}
		e = reconciled
	}
	if !t.eligible(s.now()) {
		return
	}
	for reread := false; ; reread = true {
		accounts := s.providers(ctx)
		source, ok := accounts[t.ProviderInstanceID]
		if !ok {
			return
		}
		r, p, eligible := s.checkThread(ctx, t)
		if !eligible {
			if ctx.Err() == nil {
				s.record(s.Name, "thread_ineligible")
			}
			return
		}
		slug := concreteModel(r, p, source.provider)
		family := familyOf(slug, s.config.ModelFamilies)
		if slug == "" || family == "unknown" || (e.State != "" && family != e.Family) {
			return
		}
		status := s.pool.check(ctx, source.Email, family, s.now).state
		if ctx.Err() != nil {
			return
		}
		if status != QuotaExhausted {
			if !reread && (status == QuotaAvailable || status == QuotaExhaustedElapsed) {
				if !s.wait(ctx, poolInterval) {
					return
				}
				continue
			}
			if reread {
				s.record(s.Name, "transient_rate_limit_skipped")
			} else {
				s.record(s.Name, "quota_unknown")
			}
			return
		}
		if e.State == "" {
			e = episode{s.Name, id, r.ID, family, map[string]bool{}, map[string]intent{}, "active"}
		}
		e.Tried[source.Email] = true
		s.dispatch(ctx, t, r, slug, accounts, e)
		return
	}
}

func (s *session) dispatch(ctx context.Context, t thread, r run, slug string, accounts map[string]candidate, e episode) {
	prior, replay := e.Intents[r.ID]
	if replay && prior.State != "pending" && prior.State != "dispatched" {
		return
	}
	ready := s.readiness(ctx)
	if ready == nil {
		return
	}
	var target Account
	var best quota
	exhausted := true
	for _, a := range s.Accounts {
		if replay {
			if a.InstanceID != prior.TargetInstanceID || a.Email != prior.TargetEmail {
				continue
			}
		} else if e.Tried[a.Email] {
			continue
		}
		if !accounts[a.InstanceID].supports(slug) || !ready[a.Email] {
			exhausted = false
			continue
		}
		q := s.pool.check(ctx, a.Email, e.Family, s.now)
		if q.state == QuotaExhausted {
			continue
		}
		exhausted = false
		if q.betterThan(best) {
			target, best = a, q
		}
	}
	if target.InstanceID == "" {
		if exhausted && !replay {
			e.State = "exhausted"
			if s.journal.save(ctx, e) {
				s.record(s.Name, "exhausted")
			}
		} else {
			s.record(s.Name, "no_eligible_target")
		}
		return
	}
	final, p, ok := s.checkThread(ctx, t)
	if !ok || concreteModel(final, p, accounts[t.ProviderInstanceID].provider) != slug || !bytes.Equal(final.ModelSelection.Options, r.ModelSelection.Options) || final.ModelSelection.Model != r.ModelSelection.Model {
		return
	}
	i := newIntent(s.Name, t.ID, r, slug, target)
	if replay {
		if !bytes.Equal(prior.ModelSelectionRaw, i.ModelSelectionRaw) {
			return
		}
		i = prior
	}
	e.Tried[target.Email] = true
	e.Intents[r.ID] = i
	if !s.journal.save(ctx, e) {
		return
	}
	cmd := struct {
		Type           string          `json:"type"`
		CommandID      string          `json:"commandId"`
		MessageID      string          `json:"messageId"`
		ThreadID       string          `json:"threadId"`
		CreatedBy      string          `json:"createdBy"`
		CreationSource string          `json:"creationSource"`
		Source         string          `json:"manualContinuationOfRunId"`
		Text           string          `json:"text"`
		Attachments    []string        `json:"attachments"`
		Model          json.RawMessage `json:"modelSelection"`
		Mode           struct {
			Type string `json:"type"`
		} `json:"dispatchMode"`
	}{
		Type:           "message.dispatch",
		CommandID:      i.CommandID,
		MessageID:      i.MessageID,
		ThreadID:       t.ID,
		CreatedBy:      "user",
		CreationSource: "web",
		Source:         r.ID,
		Text:           "Continue where you left off.",
		Attachments:    []string{},
		Model:          i.ModelSelectionRaw,
	}
	cmd.Mode.Type = "start_immediately"
	if errDispatch := s.callSend(ctx, s.ctx, "orchestration.dispatchCommand", cmd, nil, false); errDispatch != nil {
		if ctx.Err() == nil || s.ctx.Err() != nil {
			s.record(s.Name, "dispatch_failed")
		}
		return
	}
	i.State = "dispatched"
	e.Intents[r.ID] = i
	if s.journal.save(s.ctx, e) {
		s.record(s.Name, "switched")
		s.requestSteering()
	}
}
