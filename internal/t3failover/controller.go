//go:build unix

package t3failover

import (
	"context"
	"errors"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/MoeForge/moego/json"
	"github.com/MoeForge/moego/ojson"
	"github.com/sirupsen/logrus"
)

const poolInterval = 30 * time.Second

type Controller struct {
	config  Config
	journal *journal
	pool    pool
	health  health
	now     func() time.Time
	wait    func(context.Context, time.Duration) bool
	jitter  func(time.Duration) time.Duration
}

func New(c Config) *Controller {
	ctl := &Controller{config: c, journal: openJournal(c.StateDir), pool: pool{url: c.PoolURL}, now: time.Now,
		wait: func(ctx context.Context, d time.Duration) bool {
			timer := time.NewTimer(d)
			defer timer.Stop()
			select {
			case <-ctx.Done():
				return false
			case <-timer.C:
				return true
			}
		},
		jitter: func(d time.Duration) time.Duration { return min(time.Minute, d+rand.N(d/2)) }}
	ctl.health.hosts = map[string]hostHealth{}
	for _, h := range c.Hosts {
		ctl.health.hosts[h.Name] = hostHealth{State: "disconnected", Reason: "starting"}
	}
	return ctl
}

func (c *Controller) Run(ctx context.Context) {
	var wg sync.WaitGroup
	for _, host := range c.config.Hosts {
		wg.Go(func() {
			w := watcher{Controller: c, Host: host, pending: map[string]bool{}, baseline: map[string]string{}}
			w.watch(ctx)
		})
	}
	ticker := time.NewTicker(poolInterval)
	defer ticker.Stop()
	for {
		c.readiness(ctx)
		select {
		case <-ctx.Done():
			wg.Wait()
			return
		case <-ticker.C:
		}
	}
}

type row struct {
	thread
	raw json.RawMessage
}

type watcher struct {
	*Controller
	Host
	generation uint64
	sequence   int64
	valid      bool
	mu         sync.Mutex
	rows       map[string]row
	pending    map[string]bool
	baseline   map[string]string
}

type job struct {
	cancel context.CancelFunc
	dirty  bool
}

type session struct {
	*watcher
	*rpc
	ctx               context.Context
	generation        uint64
	workers           sync.WaitGroup
	jobs              map[string]*job
	recovery          []string
	snapshot          bool
	steering          chan struct{}
	steeringStarted   bool
	shellSynced       bool
	tasks             []json.RawMessage
	tasksSeen         bool
	tasksResub        bool
	settingsDenied    bool
	tasksDenied       bool
	threadSteerDenied bool
	threadSteerWarned map[string]bool
	steerThreadID     string
	steerCancel       context.CancelFunc
	steerSeq          atomic.Uint64
}

func (w *watcher) watch(ctx context.Context) {
	backoff := time.Second
	for ctx.Err() == nil {
		client, err := connect(ctx, w.Host)
		if err == nil {
			w.generation++
			connCtx, cancel := context.WithCancel(ctx)
			client.cancel = cancel
			s := session{watcher: w, rpc: client, ctx: connCtx, generation: w.generation, jobs: map[string]*job{}, steering: make(chan struct{}, 1), threadSteerWarned: map[string]bool{}}
			stop := context.AfterFunc(connCtx, client.close)
			err = s.subscribe()
			cancel()
			if stop() {
				client.close()
			}
			s.workers.Wait()
			if s.snapshot {
				backoff = time.Second
			}
			if errors.Is(err, errSnapshot) {
				w.valid = false
			}
		}
		if errors.Is(err, ErrAuthBlocked) || errors.Is(err, ErrProtocolBlocked) {
			logrus.WithFields(logrus.Fields{"host": w.Name, "reason": err.Error()}).Error("host halted")
			w.change(w.Name, func(h *hostHealth) { h.State = err.Error(); h.Reason = h.State })
			return
		}
		w.change(w.Name, func(h *hostHealth) { h.State = "disconnected"; h.Reason = "connection_lost" })
		if !w.wait(ctx, w.jitter(backoff)) {
			return
		}
		backoff = min(time.Minute, backoff*2)
	}
}

func (s *session) subscribe() error {
	s.mu.Lock()
	s.recovery = s.journal.threads(s.Name)
	for id := range s.pending {
		if !slices.Contains(s.recovery, id) {
			s.recovery = append(s.recovery, id)
		}
	}
	s.mu.Unlock()
	var payload any = struct{}{}
	if s.valid {
		payload = struct {
			After  int64 `json:"afterSequence"`
			Marker bool  `json:"requestCompletionMarker"`
		}{s.sequence, true}
	}
	if err := s.write(s.ctx, request{"Request", "0", "orchestration.subscribeShell", payload, []string{}}); err != nil {
		return err
	}
	if err := s.startTaskStream(s.ctx); err != nil {
		return err
	}
	return s.read(s.ctx, func() { s.change(s.Name, func(h *hostHealth) { h.LastFrameAt = s.now() }) }, s.item, s.taskItem, s.taskExit)
}

func (s *session) taskItem(raw json.RawMessage) {
	var snap struct {
		Tasks []json.RawMessage
	}
	if !ojson.GetBytes(raw, "tasks").IsArray() || json.Unmarshal(raw, &snap) != nil {
		logrus.WithFields(logrus.Fields{"host": s.Name}).Warn("invalid scheduled tasks snapshot")
		return
	}
	s.mu.Lock()
	s.tasks = snap.Tasks
	first := !s.tasksSeen
	s.tasksSeen = true
	synced := s.shellSynced
	denied := s.tasksDenied
	s.mu.Unlock()
	if first && synced && !denied {
		s.requestSteering()
	}
}

func (s *session) taskExit(authDenied bool) {
	s.mu.Lock()
	s.tasks = nil
	s.tasksSeen = false
	if authDenied {
		s.tasksDenied = true
		s.tasksResub = false
		s.mu.Unlock()
		logrus.WithFields(logrus.Fields{"host": s.Name, "reason": "scheduled_tasks_denied"}).Warn("scheduled task steering disabled")
		return
	}
	s.tasksResub = true
	s.mu.Unlock()
	logrus.WithFields(logrus.Fields{"host": s.Name}).Warn("scheduled task stream exited")
}

type shellEvent struct {
	Kind, Location, ThreadID  string
	Sequence, ThroughSequence int64
	Thread                    json.RawMessage
	Patch                     map[string]json.RawMessage
	Snapshot                  struct {
		SnapshotSequence int64
		Threads          []json.RawMessage
	}
}

func (s *session) item(raw json.RawMessage) error {
	var e shellEvent
	if json.Unmarshal(raw, &e) != nil {
		return errSnapshot
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	switch e.Kind {
	case "snapshot-required":
		return errSnapshot
	case "snapshot":
		if isEnrichmentSnapshot(raw) {
			return nil
		}
		rows := map[string]row{}
		for _, data := range e.Snapshot.Threads {
			var t thread
			if json.Unmarshal(data, &t) != nil || t.ID == "" {
				return errSnapshot
			}
			rows[t.ID] = row{t, data}
		}
		old := s.rows
		s.rows = rows
		if s.steerCancel != nil {
			s.steerCancel()
		}
		for id := range s.threadSteerWarned {
			if _, ok := rows[id]; !ok {
				delete(s.threadSteerWarned, id)
			}
		}
		for id, runID := range s.baseline {
			if r, ok := rows[id]; ok && r.LatestRunID != runID {
				delete(s.baseline, id)
			}
		}
		for id := range s.jobs {
			if _, ok := rows[id]; !ok {
				s.schedule(id)
			}
		}
		s.sequence = e.Snapshot.SnapshotSequence
		s.valid = true
		s.snapshot = true
		for id, r := range rows {
			if old == nil && r.Status == "failed" && r.LatestRunID != "" && s.journal.lookup(s.Name, id).State == "" {
				s.baseline[id] = r.LatestRunID
			} else if old != nil && changed(old[id].thread, r.thread, s.now()) {
				s.schedule(id)
			}
		}
		s.synchronized()
	case "synchronized":
		s.sequence = max(s.sequence, e.ThroughSequence)
		s.synchronized()
	case "thread.updated", "thread.patched", "thread.removed":
		id, data := e.ThreadID, e.Thread
		var t thread
		if e.Kind == "thread.updated" {
			if json.Unmarshal(data, &t) != nil {
				return errSnapshot
			}
			id = t.ID
		}
		if id == "" || !s.valid {
			return errSnapshot
		}
		if s.steerCancel != nil && id == s.steerThreadID {
			s.steerCancel()
		}
		previous, exists := s.rows[id]
		if e.Kind == "thread.removed" || e.Location != "active" {
			delete(s.rows, id)
			delete(s.threadSteerWarned, id)
			s.schedule(id)
			break
		}
		if e.Kind == "thread.patched" {
			if !exists {
				return errSnapshot
			}
			doc := ojson.NewDoc(previous.raw)
			for field, value := range e.Patch {
				if doc.SetRawBytes(field, value) != nil {
					return errSnapshot
				}
			}
			data = doc.Bytes()
			if json.Unmarshal(data, &t) != nil || t.ID != id {
				return errSnapshot
			}
		}
		s.rows[id] = row{t, data}
		if s.baseline[id] != t.LatestRunID {
			delete(s.baseline, id)
		}
		if changed(previous.thread, t, s.now()) {
			s.schedule(id)
		}
	}
	s.sequence = max(s.sequence, e.Sequence)
	return nil
}

func isEnrichmentSnapshot(raw json.RawMessage) bool {
	roots := ojson.GetBytes(raw, "resolvedRepositoryIdentityRoots")
	return roots.Exists() && roots.Type != ojson.Null
}

func changed(prev, next thread, now time.Time) bool {
	return prev.LatestRunID != next.LatestRunID || prev.Status != next.Status || prev.LastErrorClass != next.LastErrorClass || prev.ProviderInstanceID != next.ProviderInstanceID ||
		prev.eligible(now) != next.eligible(now)
}

func (s *session) synchronized() {
	s.shellSynced = true
	s.change(s.Name, func(h *hostHealth) { h.State = "watching"; h.Reason = "" })
	for _, id := range s.recovery {
		if s.jobs[id] == nil {
			s.schedule(id)
		}
	}
	s.recovery = nil
	if !s.steeringStarted {
		s.steeringStarted = true
		s.workers.Go(s.steer)
		s.workers.Go(func() {
			for s.wait(s.ctx, poolInterval) {
				s.requestSteering()
			}
		})
	}
	s.requestSteering()
}

func (s *session) schedule(id string) {
	s.pending[id] = true
	if current := s.jobs[id]; current != nil {
		current.dirty = true
		if current.cancel != nil {
			current.cancel()
		}
		return
	}
	j := &job{}
	s.jobs[id] = j
	s.workers.Go(func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		for s.ctx.Err() == nil && s.generation == s.watcher.generation {
			t := s.rows[id].thread
			ctx, cancel := context.WithCancel(s.ctx)
			j.cancel = cancel
			j.dirty = false
			if runID, historical := s.baseline[id]; !historical || runID != t.LatestRunID {
				s.mu.Unlock()
				s.evaluate(ctx, id, t)
				s.mu.Lock()
			}
			cancel()
			if !j.dirty {
				break
			}
		}
		if s.ctx.Err() == nil && !j.dirty {
			delete(s.pending, id)
		}
		delete(s.jobs, id)
	})
}
