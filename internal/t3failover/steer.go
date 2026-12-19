//go:build unix

package t3failover

import (
	"errors"
	"fmt"
	"slices"
	"strconv"

	"github.com/MoeForge/moego/json"
	"github.com/MoeForge/moego/ojson"
	"github.com/sirupsen/logrus"
)

type steeringRank struct {
	primary    string
	secondary  string
	configured map[string]bool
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
			hasTasks := len(s.tasks) > 0
			resub := s.tasksResub && !tasksDenied
			if resub {
				s.tasksResub = false
			}
			s.mu.Unlock()
			if s.settingsDenied && tasksDenied {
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
			if s.settingsDenied && (tasksDenied || !hasTasks) {
				continue
			}
			rank, ok := s.rankPool()
			if !ok {
				continue
			}
			if !s.settingsDenied {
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
			if !tasksDenied {
				s.steerTasks(rank)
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
	for _, a := range s.Accounts {
		configured[a.InstanceID] = true
		if !ready[a.Email] || !accounts[a.InstanceID].ready() {
			continue
		}
		q := s.pool.check(s.ctx, a.Email, "gemini", s.now)
		if q.betterThan(best) {
			secondary, next = primary, best
			primary, best = a.InstanceID, q
		} else if q.betterThan(next) {
			secondary, next = a.InstanceID, q
		}
	}
	if primary == "" {
		return steeringRank{}, false
	}
	if secondary == "" {
		secondary = primary
	}
	return steeringRank{primary: primary, secondary: secondary, configured: configured}, true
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

func (s *session) canSteerBoundThreadLocked(threadID string, configured map[string]bool) (row, bool) {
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
			return row{}, false
		}
		hasFresh = true
	}
	if !hasFresh {
		return row{}, false
	}
	r, ok := s.rows[threadID]
	if !ok {
		return row{}, false
	}
	return r, true
}

func (s *session) steerTasks(rank steeringRank) {
	s.mu.Lock()
	rawTasks := slices.Clone(s.tasks)
	s.mu.Unlock()
	if len(rawTasks) == 0 {
		return
	}
	steeredThreads := map[string]bool{}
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
		if task.InstanceID != rank.primary {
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
				continue
			}
		}
		if task.ThreadMode != "fresh_session" || task.ThreadID == "" || steeredThreads[task.ThreadID] {
			continue
		}
		s.mu.Lock()
		if s.tasksDenied {
			s.mu.Unlock()
			return
		}
		r, canSteer := s.canSteerBoundThreadLocked(task.ThreadID, rank.configured)
		s.mu.Unlock()
		if !canSteer || !r.steerable(rank.configured, rank.primary) {
			continue
		}
		ms := ojson.GetBytes(r.raw, "modelSelection")
		msID := ms.Get("instanceId").Str
		if !ms.IsObject() || !rank.configured[msID] || msID == rank.primary {
			continue
		}
		cmdDoc := ojson.NewDocString("{}")
		cmdID := fmt.Sprintf("t3-agy-failover-steer:%s:%s:%d:%d", s.Name, task.ThreadID, s.now().UnixNano(), s.steerSeq.Add(1))
		if cmdDoc.Set("type", "thread.model-selection.set") != nil ||
			cmdDoc.Set("commandId", cmdID) != nil ||
			cmdDoc.Set("threadId", task.ThreadID) != nil ||
			cmdDoc.SetRaw("modelSelection", ms.Raw) != nil ||
			cmdDoc.Set("modelSelection.instanceId", rank.primary) != nil {
			continue
		}
		steeredThreads[task.ThreadID] = true
		if errDispatch := s.callSoftAuth(s.ctx, "orchestration.dispatchCommand", json.RawMessage(cmdDoc.Bytes()), nil); errDispatch != nil {
			if errors.Is(errDispatch, ErrAuthBlocked) {
				s.mu.Lock()
				s.tasksDenied = true
				s.mu.Unlock()
				logrus.WithFields(logrus.Fields{"host": s.Name, "reason": "thread_steer_denied"}).Warn("scheduled task steering disabled")
				return
			}
			if s.ctx.Err() != nil {
				return
			}
			logrus.WithFields(logrus.Fields{"host": s.Name, "threadId": task.ThreadID, "error": errDispatch.Error()}).Warn("bound thread steering failed")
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
