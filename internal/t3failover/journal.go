//go:build unix

package t3failover

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"maps"
	"os"
	"path/filepath"
	"sync"

	"github.com/MoeForge/moego/json"
	"github.com/sirupsen/logrus"
)

type intent struct {
	CommandID         string          `json:"commandId"`
	MessageID         string          `json:"messageId"`
	TargetInstanceID  string          `json:"targetInstanceId"`
	TargetEmail       string          `json:"targetEmail"`
	ModelSelectionRaw json.RawMessage `json:"modelSelectionRaw"`
	State             string          `json:"state"`
}

type episode struct {
	Host      string            `json:"host"`
	ThreadID  string            `json:"threadId"`
	RootRunID string            `json:"rootRunId"`
	Family    string            `json:"family"`
	Tried     map[string]bool   `json:"triedAccounts"`
	Intents   map[string]intent `json:"intents"`
	State     string            `json:"state"`
}

func key(host, id, runID string) string {
	raw, _ := json.Marshal([3]string{host, id, runID})
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:12])
}

func newIntent(host, id string, r run, slug string, a Account) intent {
	hash := key(host, id, r.ID)
	s := r.ModelSelection
	s.InstanceID = a.InstanceID
	s.Model = slug
	raw, _ := json.Marshal(s)
	return intent{"t3-agy-failover-cmd:" + hash, "t3-agy-failover-msg:" + hash, a.InstanceID, a.Email, raw, "pending"}
}

type journalData struct {
	Version  int                `json:"version"`
	Episodes map[string]episode `json:"episodes"`
}

type journal struct {
	mu     sync.Mutex
	path   string
	data   journalData
	failed bool
}

func (d journalData) valid() bool {
	if d.Version != 1 || d.Episodes == nil {
		return false
	}
	for k, e := range d.Episodes {
		if k != key(e.Host, e.ThreadID, e.RootRunID) || e.Host == "" || e.ThreadID == "" || e.RootRunID == "" || (e.Family != "gemini" && e.Family != "3p") || e.Tried == nil || e.Intents == nil || (e.State != "active" && e.State != "exhausted") {
			return false
		}
		for source, i := range e.Intents {
			var s selection
			hash := key(e.Host, e.ThreadID, source)
			if source == "" || i.CommandID != "t3-agy-failover-cmd:"+hash || i.MessageID != "t3-agy-failover-msg:"+hash ||
				i.TargetEmail == "" || i.TargetInstanceID == "" || !e.Tried[i.TargetEmail] || json.Unmarshal(i.ModelSelectionRaw, &s) != nil || s.InstanceID != i.TargetInstanceID || s.Model == "" {
				return false
			}
			switch i.State {
			case "pending", "dispatched", "confirmed", "superseded":
			default:
				return false
			}
		}
	}
	return true
}

func openJournal(dir string) *journal {
	j := &journal{path: filepath.Join(dir, "journal.json"), failed: true}
	dirs := []string{dir}
	for {
		if _, errStat := os.Lstat(dirs[0]); !os.IsNotExist(errStat) {
			break
		}
		parent := filepath.Dir(dirs[0])
		if parent == dirs[0] {
			break
		}
		dirs = append([]string{parent}, dirs...)
	}
	if os.MkdirAll(dir, 0700) != nil || !checkPrivateDir(dir) {
		return j
	}
	for _, d := range dirs {
		if syncDir(d) != nil {
			return j
		}
	}
	if _, errStat := os.Lstat(j.path); os.IsNotExist(errStat) {
		j.data = journalData{1, map[string]episode{}}
		j.failed = j.write() != nil
		return j
	}
	data, errRead := privateFile(j.path)
	j.failed = errRead != nil || json.Unmarshal(data, &j.data) != nil || !j.data.valid()
	return j
}

func (j *journal) write() error {
	dir := filepath.Dir(j.path)
	f, err := os.CreateTemp(dir, ".journal-*")
	if err != nil {
		return err
	}
	defer func() {
		if errRemove := os.Remove(f.Name()); errRemove != nil && !os.IsNotExist(errRemove) {
			logrus.Warn("journal cleanup failed")
		}
	}()
	errWrite := json.NewEncoder(f).Encode(j.data)
	if errWrite == nil {
		errWrite = f.Sync()
	}
	errClose := f.Close()
	if errWrite != nil {
		return errWrite
	}
	if errClose != nil {
		return errClose
	}
	if errRename := os.Rename(f.Name(), j.path); errRename != nil {
		return errRename
	}
	return syncDir(dir)
}

func (j *journal) healthy() bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	return !j.failed
}

func (j *journal) threads(host string) []string {
	j.mu.Lock()
	defer j.mu.Unlock()
	var ids []string
	for _, e := range j.data.Episodes {
		if e.Host == host {
			ids = append(ids, e.ThreadID)
		}
	}
	return ids
}

func (j *journal) lookup(host, id string) episode {
	j.mu.Lock()
	defer j.mu.Unlock()
	for _, e := range j.data.Episodes {
		if e.Host == host && e.ThreadID == id {
			e.Intents = maps.Clone(e.Intents)
			e.Tried = maps.Clone(e.Tried)
			return e
		}
	}
	return episode{}
}

func (j *journal) save(ctx context.Context, e episode) bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.failed || ctx.Err() != nil {
		return false
	}
	for k, old := range j.data.Episodes {
		if old.Host == e.Host && old.ThreadID == e.ThreadID {
			delete(j.data.Episodes, k)
		}
	}
	if e.State != "resolved" {
		e.Intents = maps.Clone(e.Intents)
		e.Tried = maps.Clone(e.Tried)
		j.data.Episodes[key(e.Host, e.ThreadID, e.RootRunID)] = e
	}
	j.failed = j.write() != nil
	return !j.failed
}
