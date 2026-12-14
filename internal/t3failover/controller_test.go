//go:build unix

package t3failover

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MoeForge/moego/json"
	"github.com/MoeForge/moego/ojson"
	"github.com/gorilla/websocket"
	"github.com/sirupsen/logrus"
)

const secrets = "sentinel-token"
const historical = `{"id":"historical","latestRunId":"historic","providerInstanceId":"a","status":"failed","lastErrorClass":"usage_limit","title":"sentinel-text"}`
const shellA = `{"id":"thread","latestRunId":"r","providerInstanceId":"a","status":"failed","lastErrorClass":"usage_limit","lastError":"sentinel-text"}`
const catalog = `{"providers":[
{"instanceId":"a","driver":"antigravity","status":"error","enabled":true,"installed":true,"auth":{"status":"authenticated","email":"a@sentinel.test"},"models":[{"slug":"gemini-x"}]},
{"instanceId":"b","driver":"antigravity","status":"ready","enabled":true,"installed":true,"auth":{"status":"authenticated"},"models":[{"slug":"gemini-x"}]},
{"instanceId":"c","driver":"antigravity","status":"ready","enabled":true,"installed":true,"auth":{"status":"authenticated","email":"c@sentinel.test"},"models":[{"slug":"gemini-x"}]}]}`

type command struct {
	Type, CommandID, MessageID, ThreadID, CreatedBy, CreationSource, ManualContinuationOfRunID, Text string
	Attachments                                                                                      []string
	DispatchMode                                                                                     struct{ Type string }
	ModelSelection                                                                                   selection
}

type fixture struct {
	t                                                    *testing.T
	cfg                                                  Config
	ctl                                                  *Controller
	server                                               *httptest.Server
	health                                               *httptest.Server
	ctx                                                  context.Context
	mu                                                   sync.Mutex
	ws                                                   *websocket.Conn
	shell                                                string
	p                                                    projection
	readyB                                               bool
	amounts                                              map[string]float64
	usageReads, checks, reconciles, updates, connections int
	commands                                             chan command
	acks                                                 chan string
	delays                                               chan time.Duration
	resume                                               chan struct{}
}

func newFixture(t *testing.T) *fixture {
	_, p := failure()
	f := &fixture{t: t, p: p, shell: shellA, readyB: true, amounts: map[string]float64{"a": 0, "b": .25, "c": .5},
		commands: make(chan command, 8), acks: make(chan string, 16), delays: make(chan time.Duration, 8), resume: make(chan struct{}, 8)}
	f.server = httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(f.server.Close)
	host := Host{Name: "bee", BaseURL: f.server.URL, token: secrets, Accounts: []Account{{"a", "a@sentinel.test"}, {"b", "b@sentinel.test"}, {"c", "c@sentinel.test"}}}
	f.cfg = Config{StateDir: filepath.Join(t.TempDir(), "private"), PoolURL: f.server.URL, Hosts: []Host{host}}
	return f
}

func (f *fixture) start() {
	ctx, cancel := context.WithCancel(f.t.Context())
	f.ctx = ctx
	f.ctl = New(f.cfg)
	f.ctl.jitter = func(d time.Duration) time.Duration { return d }
	f.ctl.wait = func(ctx context.Context, d time.Duration) bool {
		select {
		case f.delays <- d:
		case <-ctx.Done():
			return false
		}
		select {
		case <-f.resume:
			return true
		case <-ctx.Done():
			return false
		}
	}
	f.health = httptest.NewServer(f.ctl)
	done := make(chan struct{})
	go func() { defer close(done); f.ctl.Run(ctx) }()
	f.t.Cleanup(func() { cancel(); <-done; f.health.Close() })
}

func (f *fixture) serve(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case "/health":
		f.mu.Lock()
		ready := f.readyB
		f.mu.Unlock()
		fmt.Fprintf(w, `{"accounts":[{"email":"a@sentinel.test","ready":true},{"email":"b@sentinel.test","ready":%t},{"email":"c@sentinel.test","ready":true}]}`, ready)
	case "/usage":
		email := r.Header.Get("X-Agy-Account")
		if r.URL.RawQuery != "includeDisabled=1" || !strings.HasSuffix(email, "@sentinel.test") {
			f.t.Error("bad pool request")
			w.WriteHeader(400)
			return
		}
		f.mu.Lock()
		amount, ok := f.amounts[strings.TrimSuffix(email, "@sentinel.test")]
		f.usageReads++
		f.mu.Unlock()
		if !ok {
			f.t.Error("unknown account")
		}
		fmt.Fprintf(w, `{"groups":[{"buckets":[{"bucketId":"gemini-5h","remainingFraction":%g}]}]}`, amount)
	case "/api/auth/websocket-ticket":
		if r.Method != "POST" || r.Header.Get("Authorization") != "Bearer "+secrets {
			f.t.Error("invalid ticket request")
		}
		fmt.Fprint(w, `{"ticket":"sentinel-ticket"}`)
	case "/ws":
		if r.URL.Query().Get("wsTicket") != "sentinel-ticket" || r.URL.Query().Get("orchestrationProtocol") != "2" {
			f.t.Error("bad handshake")
		}
		u := websocket.Upgrader{}
		conn, err := u.Upgrade(w, r, nil)
		if err != nil {
			f.t.Error("upgrade failed")
			return
		}
		defer func() {
			if errClose := conn.Close(); errClose != nil {
				f.t.Log("test socket already closed")
			}
		}()
		f.mu.Lock()
		f.ws = conn
		f.connections++
		f.mu.Unlock()
		for {
			_, data, errRead := conn.ReadMessage()
			if errRead != nil {
				return
			}
			f.handle(data)
		}
	default:
		f.t.Errorf("unexpected path %s", r.URL.Path)
	}
}

func (f *fixture) send(data string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.ws.WriteMessage(websocket.TextMessage, []byte(data)); err != nil && f.ctx.Err() == nil {
		f.t.Error("test send failed")
	}
}

func (f *fixture) handle(raw []byte) {
	var msg struct {
		Tag           string `json:"_tag"`
		Method        string `json:"tag"`
		ID, RequestID string
		Payload       json.RawMessage
		Headers       []string
	}
	if json.Unmarshal(raw, &msg) != nil {
		f.t.Error("bad frame")
		return
	}
	if msg.Tag == "Ack" || msg.Tag == "Pong" {
		f.acks <- msg.Tag
		return
	}
	if msg.Tag != "Request" || msg.Headers == nil {
		f.t.Error("invalid request frame")
	}
	var answer string
	f.mu.Lock()
	switch msg.Method {
	case "orchestration.subscribeShell":
		payload := string(msg.Payload)
		f.mu.Unlock()
		f.acks <- payload
		return
	case "server.getConfig":
		answer = catalog
	case "orchestration.getThreadProjection":
		var query struct {
			ThreadID string
			Fields   []string
		}
		if json.Unmarshal(msg.Payload, &query) != nil || query.ThreadID != "thread" {
			f.t.Error("wrong projection")
		}
		switch strings.Join(query.Fields, ",") {
		case "runs":
			f.reconciles++
		case "runs,runtimeRequests,providerThreads,turnItems":
			f.checks++
		default:
			f.t.Error("wrong projection fields")
		}
		data, err := json.Marshal(f.p)
		if err != nil {
			f.t.Error(err)
		}
		answer = string(data)
	case "orchestration.getThreadFamily":
		answer = `{"threads":[` + historical + "," + f.shell + `]}`
	case "orchestration.dispatchCommand":
		var cmd command
		if json.Unmarshal(msg.Payload, &cmd) != nil || cmd.Type != "message.dispatch" || cmd.CreatedBy != "user" || cmd.CreationSource != "web" || cmd.Text != "Continue where you left off." || cmd.Attachments == nil || cmd.DispatchMode.Type != "start_immediately" || cmd.ThreadID != "thread" || string(cmd.ModelSelection.Options) != `{"z":false,"a":1}` {
			f.t.Error("wrong continuation")
		}
		if e := openJournal(f.cfg.StateDir).lookup("bee", "thread"); e.Intents[cmd.ManualContinuationOfRunID].CommandID != cmd.CommandID {
			f.t.Error("intent missing before dispatch")
		}
		f.commands <- cmd
		answer = `{"sequence":9}`
	case "server.updateSettings":
		f.updates++
		f.t.Error("settings mutation")
	default:
		f.t.Error("unexpected RPC")
	}
	f.mu.Unlock()
	f.send(`{"_tag":"Exit","requestId":"` + msg.ID + `","exit":{"_tag":"Success","value":` + answer + `}}`)
}

func receive[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(5 * time.Second):
		t.Fatal("event missing")
		var zero T
		return zero
	}
}

func (f *fixture) chunk(items string) {
	f.t.Helper()
	f.send(`{"_tag":"Chunk","requestId":"0","values":[` + items + `]}`)
	if receive(f.t, f.acks) != "Ack" {
		f.t.Fatal("missing ack")
	}
}

func (f *fixture) snapshot(rows string) {
	f.t.Helper()
	if receive(f.t, f.acks) != "{}" {
		f.t.Fatal("expected new subscription")
	}
	f.chunk(`{"kind":"snapshot","snapshot":{"snapshotSequence":1,"threads":[` + rows + `]}}`)
}

func (f *fixture) fail() {
	f.snapshot(historical)
	f.chunk(`{"kind":"thread.updated","location":"active","sequence":2,"thread":` + f.shell + `}`)
}

func (f *fixture) until(status int, want ...string) string {
	f.t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		resp, err := http.Get(f.health.URL + "/health")
		if err != nil {
			f.t.Fatal(err)
		}
		data, errRead := io.ReadAll(resp.Body)
		if errClose := resp.Body.Close(); errClose != nil || errRead != nil {
			f.t.Fatal("read health")
		}
		ok := resp.StatusCode == status
		for _, word := range want {
			ok = ok && bytes.Contains(data, []byte(word))
		}
		if ok {
			return string(data)
		}
		select {
		case <-deadline:
			f.t.Fatalf("missing %v, health %s", want, data)
		default:
			runtime.Gosched()
		}
	}
}

type logBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *logBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *logBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func captureLogs(t *testing.T) *logBuffer {
	var logs logBuffer
	old := logrus.StandardLogger().Out
	logrus.SetOutput(&logs)
	t.Cleanup(func() { logrus.SetOutput(old) })
	return &logs
}

func TestTurn1AndMidThreadFailover(t *testing.T) {
	for _, tc := range []struct {
		name, runID string
		ordinal     int
	}{{"turn-1", "r1", 1}, {"mid-thread", "r2", 2}} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			failed := &f.p.Runs[0]
			failed.ID, failed.Ordinal = tc.runID, tc.ordinal
			if tc.ordinal == 2 {
				f.p.Runs = []run{{ID: "r1", Ordinal: 1, Status: "completed", ProviderInstanceID: "a"}, *failed}
			}
			f.p.Thread.LatestRunID = tc.runID
			f.p.TurnItems[0].RunID = tc.runID
			doc := ojson.NewDocString(shellA)
			if err := doc.Set("latestRunId", tc.runID); err != nil {
				t.Fatal(err)
			}
			f.shell = doc.String()
			f.start()
			f.fail()
			cmd := receive(t, f.commands)
			if cmd.ManualContinuationOfRunID != tc.runID || cmd.ModelSelection.InstanceID != "b" || cmd.ModelSelection.Model != "gemini-x" || !bytes.Equal(cmd.ModelSelection.Options, failed.ModelSelection.Options) {
				t.Fatalf("wrong continuation for %s", tc.runID)
			}
		})
	}
}

func TestThreadRemoved(t *testing.T) {
	f := newFixture(t)
	f.start()
	f.fail()
	receive(t, f.commands)
	f.until(200, `"switches":1`)
	if f.ctl.journal.lookup("bee", "thread").State != "active" {
		t.Fatal("missing active episode")
	}
	f.chunk(`{"kind":"thread.removed","threadId":"thread","sequence":3}`)
	deadline := time.After(5 * time.Second)
	for f.ctl.journal.lookup("bee", "thread").State != "" {
		select {
		case <-deadline:
			t.Fatal("removed thread still journaled")
		default:
			runtime.Gosched()
		}
	}
	f.send(`{"_tag":"Chunk","requestId":"0","values":[{"kind":"thread.patched","threadId":"thread","location":"active","sequence":4,"patch":{"status":"running"}}]}`)
	receive(t, f.delays)
	f.resume <- struct{}{}
	if receive(t, f.acks) != "{}" {
		t.Fatal("accepted a patch for a removed thread")
	}
	if len(f.commands) != 0 {
		t.Fatal("dispatched after removal")
	}
}

func TestContinuationChain(t *testing.T) {
	logs := captureLogs(t)
	f := newFixture(t)
	f.start()
	f.snapshot(historical + `,{"id":"thread","latestRunId":"r","activeRunId":"r","status":"running","providerInstanceId":"a"}`)
	f.send(`{"_tag":"Pong"}`)
	f.send(`{"_tag":"Ping"}`)
	if receive(t, f.acks) != "Pong" {
		t.Fatal("missing pong")
	}
	f.until(200, `"verifiedAccounts":2`, `"unverifiedEmailAccounts":1`)
	f.chunk(`{"kind":"cursor","sequence":2},{"kind":"thread.patched","threadId":"thread","location":"active","sequence":3,"patch":{"activeRunId":null,"status":"failed","lastErrorClass":"usage_limit"}}`)
	for i, account := range []string{"b", "c"} {
		cmd := receive(t, f.commands)
		if cmd.ModelSelection.InstanceID != account {
			t.Fatal("wrong target")
		}
		f.until(200, fmt.Sprintf(`"switches":%d`, i+1))
		f.mu.Lock()
		f.amounts[account] = 0
		r := f.p.Runs[0]
		r.ID = "run-" + account
		r.Ordinal = i + 2
		r.ProviderInstanceID = account
		r.ModelSelection = cmd.ModelSelection
		r.ManualContinuationOfRunID = cmd.ManualContinuationOfRunID
		r.UserMessageID = cmd.MessageID
		f.p.Runs = append(f.p.Runs, r)
		f.p.Thread.ProviderInstanceID = account
		f.p.TurnItems[0].RunID = r.ID
		f.shell = fmt.Sprintf(`{"id":"thread","status":"failed","lastErrorClass":"usage_limit","latestRunId":"%s","providerInstanceId":"%s"}`, r.ID, account)
		shell := f.shell
		f.mu.Unlock()
		f.chunk(fmt.Sprintf(`{"kind":"thread.updated","sequence":%d,"location":"active","thread":%s}`, 4+i, shell))
	}
	health := f.until(200, `"exhaustedEpisodes":1`)
	for _, secret := range []string{secrets, "sentinel-text", "sentinel-ticket", "@sentinel.test", f.server.URL} {
		if strings.Contains(health+logs.String(), secret) {
			t.Fatal("sensitive output")
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.updates != 0 || len(f.commands) != 0 || f.reconciles != 2 {
		t.Error("unexpected RPCs")
	}
}

func TestDelayedReread(t *testing.T) {
	for _, tc := range []string{"positive", "zero", "new guest"} {
		t.Run(tc, func(t *testing.T) {
			f := newFixture(t)
			f.amounts["a"] = .4
			f.start()
			f.fail()
			if receive(t, f.delays) != 30*time.Second {
				t.Fatal("wrong delay")
			}
			f.mu.Lock()
			if tc != "positive" {
				f.amounts["a"] = 0
			}
			if tc == "new guest" {
				doc := ojson.NewDocString(shellA)
				if doc.Set("pendingGuestMessageCount", 1) != nil {
					t.Fatal("fixture")
				}
				f.shell = doc.String()
			}
			f.mu.Unlock()
			f.resume <- struct{}{}
			switch tc {
			case "zero":
				if receive(t, f.commands).ModelSelection.InstanceID != "b" {
					t.Fatal("wrong target")
				}
			case "positive":
				f.until(200, "transient_rate_limit_skipped")
			case "new guest":
				f.until(200, "thread_ineligible")
			}
			f.mu.Lock()
			defer f.mu.Unlock()
			if f.checks < 2 || len(f.delays) != 0 || len(f.commands) != 0 || (tc == "positive" && f.usageReads != 2) {
				t.Fatal("unexpected reads or dispatch")
			}
		})
	}
}

func TestBlockedHosts(t *testing.T) {
	logs := captureLogs(t)
	f := newFixture(t)
	var blocked atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/ticket/") {
			blocked.Add(1)
			http.Error(w, secrets, 401)
			return
		}
		if strings.HasSuffix(r.URL.Path, "/websocket-ticket") {
			fmt.Fprint(w, `{"ticket":"sentinel-ticket"}`)
			return
		}
		blocked.Add(1)
		if strings.HasPrefix(r.URL.Path, "/upgrade/") {
			http.Error(w, secrets, 426)
		} else {
			http.Error(w, secrets, 403)
		}
	}))
	t.Cleanup(server.Close)
	for _, name := range []string{"ticket", "upgrade", "auth"} {
		h := f.cfg.Hosts[0]
		h.Name = name
		h.BaseURL = server.URL + "/" + name
		f.cfg.Hosts = append(f.cfg.Hosts, h)
	}
	f.start()
	f.fail()
	receive(t, f.commands)
	data := f.until(503, `"ticket":{"state":"blocked_auth"`, `"auth":{"state":"blocked_auth"`, `"upgrade":{"state":"blocked_protocol"`, `"switches":1`)
	output := logs.String()
	for _, fields := range []string{"host=ticket reason=blocked_auth", "host=auth reason=blocked_auth", "host=upgrade reason=blocked_protocol"} {
		if !strings.Contains(output, `level=error msg="host halted" `+fields) {
			t.Errorf("missing halt log for %s", fields)
		}
	}
	if strings.Contains(data+output, secrets) || strings.Contains(output, "sentinel-ticket") || len(f.delays) > 0 || blocked.Load() != 3 {
		t.Error("blocked host retried or leaked secret")
	}
}

func TestRestart(t *testing.T) {
	for _, state := range []string{"pending", "dispatched", "confirmed", "unavailable"} {
		t.Run(state, func(t *testing.T) {
			f := newFixture(t)
			i := newIntent("bee", "thread", f.p.Runs[0], "gemini-x", f.cfg.Hosts[0].Accounts[1])
			if state != "pending" {
				i.State = "dispatched"
			}
			e := episode{"bee", "thread", "r", "gemini", map[string]bool{"a@sentinel.test": true, "b@sentinel.test": true}, map[string]intent{"r": i}, "active"}
			if !openJournal(f.cfg.StateDir).save(t.Context(), e) {
				t.Fatal("seed journal")
			}
			f.amounts["c"] = .01
			if state == "unavailable" {
				f.readyB = false
			}
			if state == "confirmed" {
				f.p.Runs = append(f.p.Runs, run{ID: "continuation", Ordinal: 2, UserMessageID: i.MessageID, ProviderInstanceID: "b", Status: "running"})
				f.shell = `{"id":"thread","latestRunId":"continuation","providerInstanceId":"b","status":"running"}`
			}
			f.start()
			f.snapshot(f.shell)
			switch state {
			case "confirmed":
				deadline := time.After(5 * time.Second)
				for f.ctl.journal.lookup("bee", "thread").Intents["r"].State != "confirmed" {
					select {
					case <-deadline:
						t.Fatal("confirmation missing")
					default:
						runtime.Gosched()
					}
				}
			case "unavailable":
				f.until(200, "no_eligible_target")
			default:
				cmd := receive(t, f.commands)
				if cmd.CommandID != i.CommandID || cmd.MessageID != i.MessageID || cmd.ModelSelection.InstanceID != "b" {
					t.Fatal("changed replay")
				}
				f.until(200, `"switches":1`)
			}
			f.mu.Lock()
			defer f.mu.Unlock()
			if len(f.commands) != 0 || f.reconciles != 1 {
				t.Fatal("unexpected replay")
			}
		})
	}
}

func TestJournalFailure(t *testing.T) {
	f := newFixture(t)
	j := openJournal(f.cfg.StateDir)
	if err := os.WriteFile(j.path, []byte("{"), 0600); err != nil {
		t.Fatal(err)
	}
	f.start()
	f.fail()
	f.until(503, `"journalHealthy":false`, `"state":"watching"`)
	if len(f.commands) > 0 {
		t.Fatal("dispatched from corrupt journal")
	}
}

func TestReconnect(t *testing.T) {
	f := newFixture(t)
	f.start()
	f.snapshot(historical)
	f.chunk(`{"kind":"cursor","sequence":42}`)
	f.until(200, `"verifiedAccounts":2`)
	f.mu.Lock()
	if errClose := f.ws.Close(); errClose != nil {
		t.Error(errClose)
	}
	f.mu.Unlock()
	if receive(t, f.delays) != time.Second {
		t.Fatal("initial backoff")
	}
	f.resume <- struct{}{}
	if receive(t, f.acks) != `{"afterSequence":42,"requestCompletionMarker":true}` {
		t.Fatal("bad resume")
	}
	f.send(`{"_tag":"Chunk","requestId":"0","values":[{"kind":"snapshot-required"}]}`)
	if receive(t, f.delays) != 2*time.Second {
		t.Fatal("backoff")
	}
	f.resume <- struct{}{}
	f.snapshot(historical)
	f.send(`{"_tag":"Exit","requestId":"0","exit":{"_tag":"Success","value":null}}`)
	if receive(t, f.delays) != time.Second {
		t.Fatal("backoff not reset")
	}
	f.resume <- struct{}{}
	f.snapshot(historical)
	f.until(200, "watching")
}

func TestBlockedRPC(t *testing.T) {
	f := newFixture(t)
	f.start()
	f.snapshot(historical)
	f.send(`{"_tag":"Exit","requestId":"0","exit":{"_tag":"Failure","cause":[{"_tag":"Fail","error":{"_tag":"EnvironmentAuthorizationError","message":"sentinel-text"}}]}}`)
	health := f.until(503, "blocked_auth")
	if strings.Contains(health, "sentinel-text") || len(f.delays) != 0 {
		t.Fatal("authorization failure leaked or retried")
	}
}

func TestTicketRedirect(t *testing.T) {
	var redirected atomic.Bool
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { redirected.Store(true) }))
	defer other.Close()
	issuer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, other.URL, http.StatusTemporaryRedirect)
	}))
	defer issuer.Close()
	if _, err := AcquireTicket(t.Context(), Host{BaseURL: issuer.URL, token: secrets}); err == nil || redirected.Load() {
		t.Fatal("followed ticket redirect")
	}
}

func TestJournalWriteFailure(t *testing.T) {
	f := newFixture(t)
	f.amounts["a"] = .5
	f.start()
	f.fail()
	receive(t, f.delays)
	if err := os.Rename(f.cfg.StateDir, f.cfg.StateDir+".moved"); err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	f.amounts["a"] = 0
	f.mu.Unlock()
	f.resume <- struct{}{}
	f.until(503, `"journalHealthy":false`)
	if len(f.commands) > 0 {
		t.Fatal("dispatched without durable intent")
	}
}

func TestStaleHealth(t *testing.T) {
	f := newFixture(t)
	c := New(f.cfg)
	now := time.Unix(100, 0)
	c.now = func() time.Time { return now }
	c.health.pool = poolHealth{true, now}
	c.change("bee", func(h *hostHealth) { h.State = "watching"; h.LastFrameAt = now.Add(-time.Minute) })
	for range 110 {
		c.record("bee", "quota_unknown")
	}
	f.health = httptest.NewServer(c)
	defer f.health.Close()
	body := f.until(503, "stale_frames")
	if strings.Count(body, "quota_unknown") != 100 {
		t.Fatal("decision history length")
	}
}
