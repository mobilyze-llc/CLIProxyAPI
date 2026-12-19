//go:build unix

package t3failover

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/MoeForge/moego/json"
	"github.com/MoeForge/moego/ojson"
	"github.com/sirupsen/logrus"
)

type steeringRank struct {
	primary    string
	secondary  string
	configured map[string]bool
	accounts   map[string]candidate
	ready      map[string]bool
	usages     map[string]usage
}

type scheduledTask struct {
	ID           string
	Enabled      bool
	CreatedAt    string
	UpdatedAt    string
	ThreadID     string
	ThreadMode   string
	ScheduleType string
	EveryMs      int64
	InstanceID   string
	raw          json.RawMessage
}

var writableTaskFields = []string{
	"id",
	"title",
	"prompt",
	"enabled",
	"projectId",
	"threadId",
	"threadMode",
	"sendMode",
	"workspaceStrategy",
	"runtimeMode",
	"interactionMode",
	"gateScript",
	"createdBy",
	"creationSource",
}

func (s *session) requestSteering() {
	select {
	case s.steering <- struct{}{}:
	default:
	}
}

func (s *session) steer() {
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-s.steering:
			s.mu.Lock()
			tasksDenied := s.tasksDenied
			rawTasks := slices.Clone(s.tasks)
			resub := s.tasksResub && !tasksDenied
			if resub {
				s.tasksResub = false
			}
			threadDenied := s.threadSteerDenied
			s.mu.Unlock()
			if s.settingsDenied && tasksDenied && threadDenied {
				return
			}
			if resub {
				if err := s.startTaskStream(s.ctx); err != nil {
					if s.ctx.Err() != nil {
						return
					}
					s.mu.Lock()
					if !s.tasksDenied {
						s.tasksResub = true
					}
					s.mu.Unlock()
					logrus.WithFields(logrus.Fields{"host": s.Name, "error": err.Error()}).Warn("scheduled task resubscribe failed")
				}
			}
			canSettings := !s.settingsDenied
			canTasks := !tasksDenied && len(rawTasks) > 0
			canThreads := !threadDenied && s.journal.healthy()
			if !canSettings && !canTasks && !canThreads {
				continue
			}
			rank, ok := s.rankPool()
			if !ok {
				continue
			}
			if canSettings && rank.primary != "" {
				if err := s.updateSettings(rank); err != nil {
					if errors.Is(err, ErrAuthBlocked) {
						logrus.WithFields(logrus.Fields{"host": s.Name, "reason": "settings_write_denied"}).Error("steering disabled")
						s.record(s.Name, "steering_denied")
						s.settingsDenied = true
					} else if s.ctx.Err() == nil {
						logrus.WithFields(logrus.Fields{"host": s.Name, "error": err.Error()}).Warn("steering failed")
					}
				}
			}
			s.mu.Lock()
			tasksDenied = s.tasksDenied
			s.mu.Unlock()
			if !tasksDenied && len(rawTasks) > 0 && rank.primary != "" {
				s.steerTasks(rank, rawTasks)
			}
			s.mu.Lock()
			threadDenied = s.threadSteerDenied
			s.mu.Unlock()
			if !threadDenied && s.journal.healthy() {
				s.steerThreads(rank, len(rawTasks) > 0)
			}
		}
	}
}

func (s *session) rankPool() (steeringRank, bool) {
	accounts := s.providers(s.ctx)
	ready := s.readiness(s.ctx)
	if accounts == nil || ready == nil {
		return steeringRank{}, false
	}
	var primary, secondary string
	var best, next quota
	configured := map[string]bool{}
	usages := map[string]usage{}
	for _, a := range s.Accounts {
		configured[a.InstanceID] = true
		if !ready[a.Email] || !accounts[a.InstanceID].ready() {
			continue
		}
		u, _ := s.pool.usage(s.ctx, a.Email)
		usages[a.InstanceID] = u
		q := classify(u, "gemini", s.now())
		if q.betterThan(best) {
			secondary, next = primary, best
			primary, best = a.InstanceID, q
		} else if q.betterThan(next) {
			secondary, next = a.InstanceID, q
		}
	}
	if primary != "" && secondary == "" {
		secondary = primary
	}
	return steeringRank{
		primary:    primary,
		secondary:  secondary,
		configured: configured,
		accounts:   accounts,
		ready:      ready,
		usages:     usages,
	}, true
}

func (r steeringRank) usageFor(s *session, instanceID string) (usage, bool) {
	if u, ok := r.usages[instanceID]; ok {
		return u, true
	}
	cand, ok := r.accounts[instanceID]
	if !ok {
		return usage{}, false
	}
	u, _ := s.pool.usage(s.ctx, cand.Email)
	r.usages[instanceID] = u
	return u, true
}

func (r steeringRank) bestTarget(s *session, excludeID, family, slug string, now time.Time) string {
	var target string
	var best quota
	for _, a := range s.Accounts {
		if a.InstanceID == excludeID || !r.ready[a.Email] || !r.accounts[a.InstanceID].supports(slug) {
			continue
		}
		q := classify(r.usages[a.InstanceID], family, now)
		if q.betterThan(best) {
			target, best = a.InstanceID, q
		}
	}
	return target
}

func (s *session) updateSettings(rank steeringRank) error {
	var settings map[string]json.RawMessage
	if err := s.call(s.ctx, "server.getSettings", struct{}{}, &settings); err != nil {
		return err
	}
	req := ojson.NewDocString("{}")
	for field, target := range map[string]string{"defaultModelSelection": rank.primary, "fallbackModelSelection": rank.secondary} {
		raw := settings[field]
		id := ojson.GetBytes(raw, "instanceId").Str
		if rank.configured[id] && id != target {
			path := "patch." + field
			if req.SetRawBytes(path, raw) != nil || req.Set(path+".instanceId", target) != nil {
				return errRPC
			}
		}
	}
	if err := patchFavorites(req, settings["favorites"], rank.configured, rank.primary); err != nil {
		return err
	}
	if !req.Get("patch").Exists() {
		return nil
	}
	return s.callSoftAuth(s.ctx, "server.updateSettings", json.RawMessage(req.Bytes()), nil)
}

func parseTask(raw json.RawMessage) (scheduledTask, bool) {
	r := ojson.ParseBytes(raw)
	if !r.IsObject() {
		return scheduledTask{}, false
	}
	id := r.Get("id").Str
	if id == "" {
		return scheduledTask{}, false
	}
	return scheduledTask{
		ID:           id,
		Enabled:      r.Get("enabled").Bool(),
		CreatedAt:    r.Get("createdAt").Raw,
		UpdatedAt:    r.Get("updatedAt").Raw,
		ThreadID:     r.Get("threadId").Str,
		ThreadMode:   r.Get("threadMode").Str,
		ScheduleType: r.Get("schedule.type").Str,
		EveryMs:      r.Get("schedule.everyMs").Int(),
		InstanceID:   r.Get("modelSelection.instanceId").Str,
		raw:          raw,
	}, true
}

func (s *session) latestTaskLocked(id string) (scheduledTask, bool) {
	for _, raw := range s.tasks {
		t, ok := parseTask(raw)
		if ok && t.ID == id {
			return t, true
		}
	}
	return scheduledTask{}, false
}

func buildTaskUpsert(raw json.RawMessage, primary string) ([]byte, error) {
	src := ojson.ParseBytes(raw)
	if !src.IsObject() {
		return nil, errRPC
	}
	doc := ojson.NewDocString("{}")
	if err := doc.Set("requireExisting", true); err != nil {
		return nil, errRPC
	}
	for _, field := range writableTaskFields {
		v := src.Get(field)
		if !v.Exists() || v.Type == ojson.Null {
			continue
		}
		if err := doc.SetRaw(field, v.Raw); err != nil {
			return nil, errRPC
		}
	}
	sched := src.Get("schedule")
	if sched.Exists() && sched.Type != ojson.Null {
		if err := doc.SetRaw("schedule", sched.Raw); err != nil {
			return nil, errRPC
		}
		if sig := sched.Get("signature"); sig.IsObject() {
			if err := doc.Delete("schedule.signature"); err != nil {
				return nil, errRPC
			}
			for _, key := range []string{"header", "encoding", "prefix"} {
				if v := sig.Get(key); v.Exists() && v.Type != ojson.Null {
					if err := doc.SetRaw("schedule.signature."+key, v.Raw); err != nil {
						return nil, errRPC
					}
				}
			}
		} else if sig.Exists() && sig.Type == ojson.Null {
			if err := doc.Delete("schedule.signature"); err != nil {
				return nil, errRPC
			}
		}
	}
	ms := src.Get("modelSelection")
	if !ms.IsObject() {
		return nil, errRPC
	}
	if err := doc.SetRaw("modelSelection", ms.Raw); err != nil {
		return nil, errRPC
	}
	if err := doc.Set("modelSelection.instanceId", primary); err != nil {
		return nil, errRPC
	}
	return doc.Bytes(), nil
}

func (s *session) canSteerBoundThreadLocked(threadID string, configured map[string]bool) bool {
	if s.tasksDenied || !s.tasksSeen {
		return false
	}
	hasFresh := false
	for _, raw := range s.tasks {
		other, ok := parseTask(raw)
		if !ok || other.ThreadID != threadID {
			continue
		}
		mode := other.ThreadMode
		if mode == "" {
			mode = "continue"
		}
		if !other.Enabled || !configured[other.InstanceID] || mode != "fresh_session" {
			return false
		}
		hasFresh = true
	}
	return hasFresh
}

func (s *session) steerTasks(rank steeringRank, rawTasks []json.RawMessage) {
	for _, raw := range rawTasks {
		task, ok := parseTask(raw)
		if !ok || !task.Enabled || !rank.configured[task.InstanceID] {
			continue
		}
		if task.ScheduleType == "interval" && task.EveryMs < 60000 {
			if task.InstanceID != rank.primary {
				logrus.WithFields(logrus.Fields{"host": s.Name, "taskId": task.ID}).Warn("skipping legacy sub-minute interval task")
			}
			continue
		}
		if task.InstanceID == rank.primary {
			continue
		}
		s.mu.Lock()
		latest, exists := s.latestTaskLocked(task.ID)
		denied := s.tasksDenied
		s.mu.Unlock()
		if denied {
			return
		}
		if !exists || latest.CreatedAt != task.CreatedAt || latest.UpdatedAt != task.UpdatedAt ||
			!latest.Enabled || !rank.configured[latest.InstanceID] || latest.InstanceID == rank.primary {
			continue
		}
		payload, errBuild := buildTaskUpsert(latest.raw, rank.primary)
		if errBuild != nil {
			logrus.WithFields(logrus.Fields{"host": s.Name, "taskId": task.ID, "error": errBuild.Error()}).Warn("scheduled task steering failed")
			continue
		}
		if errUpsert := s.callSoftAuth(s.ctx, "scheduledTasks.upsert", json.RawMessage(payload), nil); errUpsert != nil {
			if errors.Is(errUpsert, ErrAuthBlocked) {
				s.mu.Lock()
				s.tasksDenied = true
				s.mu.Unlock()
				logrus.WithFields(logrus.Fields{"host": s.Name, "reason": "scheduled_tasks_write_denied"}).Warn("scheduled task steering disabled")
				return
			}
			if s.ctx.Err() != nil {
				return
			}
			logrus.WithFields(logrus.Fields{"host": s.Name, "taskId": task.ID, "error": errUpsert.Error()}).Warn("scheduled task steering failed")
		}
	}
}

func (s *session) steerThreads(rank steeringRank, allowFreshBound bool) {
	s.mu.Lock()
	var ids []string
	for id, r := range s.rows {
		if r.steerable(rank.configured, "") && s.jobs[id] == nil && !s.pending[id] && s.journal.lookup(s.Name, id).State != "active" {
			ids = append(ids, id)
		}
	}
	s.mu.Unlock()
	slices.Sort(ids)
	for _, id := range ids {
		s.mu.Lock()
		if s.threadSteerDenied || !s.journal.healthy() {
			s.mu.Unlock()
			return
		}
		r, ok := s.rows[id]
		busy := s.jobs[id] != nil || s.pending[id] || s.journal.lookup(s.Name, id).State == "active"
		freshBound := allowFreshBound && s.canSteerBoundThreadLocked(id, rank.configured)
		s.mu.Unlock()
		if !ok || busy || !r.steerable(rank.configured, "") {
			continue
		}
		ms := ojson.GetBytes(r.raw, "modelSelection")
		if !ms.IsObject() || ms.Get("instanceId").Str != r.ProviderInstanceID || !rank.configured[r.ProviderInstanceID] {
			continue
		}
		source, okSource := rank.accounts[r.ProviderInstanceID]
		if !okSource {
			continue
		}
		slug, isAlias, okModel := concreteSelectionModel(ms.Get("model").Str, source.provider)
		if !okModel {
			continue
		}
		family := familyOf(slug, s.config.ModelFamilies)
		if family == "unknown" {
			continue
		}
		if !freshBound {
			u, okUsage := rank.usageFor(s, r.ProviderInstanceID)
			if !okUsage {
				continue
			}
			if classify(u, family, s.now()).state != QuotaExhausted {
				continue
			}
		}
		excludeID := r.ProviderInstanceID
		if freshBound {
			excludeID = ""
		}
		target := rank.bestTarget(s, excludeID, family, slug, s.now())
		if target == "" || target == r.ProviderInstanceID {
			continue
		}
		cmdDoc := ojson.NewDocString("{}")
		cmdID := fmt.Sprintf("t3-agy-failover-steer:%s:%s:%d:%d", s.Name, id, s.now().UnixNano(), s.steerSeq.Add(1))
		if cmdDoc.Set("type", "thread.model-selection.set") != nil ||
			cmdDoc.Set("commandId", cmdID) != nil ||
			cmdDoc.Set("threadId", id) != nil ||
			cmdDoc.SetRaw("modelSelection", ms.Raw) != nil ||
			cmdDoc.Set("modelSelection.instanceId", target) != nil {
			continue
		}
		if isAlias && cmdDoc.Set("modelSelection.model", slug) != nil {
			continue
		}
		s.mu.Lock()
		if s.threadSteerDenied || !s.journal.healthy() {
			s.mu.Unlock()
			return
		}
		latest, exists := s.rows[id]
		valid := exists && s.jobs[id] == nil && !s.pending[id] &&
			s.journal.lookup(s.Name, id).State != "active" &&
			latest.LatestRunID == r.LatestRunID &&
			latest.ProviderInstanceID == r.ProviderInstanceID &&
			latest.steerable(rank.configured, target) &&
			ojson.GetBytes(latest.raw, "modelSelection").Raw == ms.Raw &&
			(!freshBound || s.canSteerBoundThreadLocked(id, rank.configured))
		if !valid {
			s.mu.Unlock()
			continue
		}
		sendCtx, cancel := context.WithCancel(s.ctx)
		s.steerThreadID, s.steerCancel = id, cancel
		s.mu.Unlock()
		errDispatch := s.callSend(sendCtx, s.ctx, "orchestration.dispatchCommand", json.RawMessage(cmdDoc.Bytes()), nil, true)
		s.mu.Lock()
		s.steerThreadID, s.steerCancel = "", nil
		cancel()
		if errDispatch == nil {
			delete(s.threadSteerWarned, id)
			s.mu.Unlock()
			continue
		}
		if errors.Is(errDispatch, ErrAuthBlocked) {
			s.threadSteerDenied = true
			s.mu.Unlock()
			logrus.WithFields(logrus.Fields{"host": s.Name, "reason": "thread_steer_denied"}).Warn("thread steering disabled")
			return
		}
		if s.ctx.Err() != nil {
			s.mu.Unlock()
			return
		}
		if errors.Is(errDispatch, context.Canceled) {
			s.mu.Unlock()
			continue
		}
		warn := !s.threadSteerWarned[id]
		if warn {
			s.threadSteerWarned[id] = true
		}
		s.mu.Unlock()
		if warn {
			logrus.WithFields(logrus.Fields{"host": s.Name, "threadId": id, "error": errDispatch.Error()}).Warn("thread steering failed")
		}
	}
}

func patchFavorites(req *ojson.Doc, raw json.RawMessage, configured map[string]bool, primary string) error {
	favorites := ojson.ParseBytes(raw)
	if !favorites.IsArray() {
		return nil
	}
	seen := map[string]bool{}
	index := 0
	for favorite := range favorites.Values() {
		id := favorite.Get("provider").Str
		if !configured[id] {
			index++
			continue
		}
		model := favorite.Get("model").Str
		if seen[model] || id != primary {
			if !req.Get("patch.favorites").Exists() {
				if err := req.SetRawBytes("patch.favorites", raw); err != nil {
					return err
				}
			}
			path := "patch.favorites." + strconv.Itoa(index)
			if seen[model] {
				if err := req.Delete(path); err != nil {
					return err
				}
				continue
			}
			if err := req.Set(path+".provider", primary); err != nil {
				return err
			}
		}
		seen[model] = true
		index++
	}
	return nil
}
