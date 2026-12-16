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

type delay struct {
	duration time.Duration
	resume   chan struct{}
}

type fixture struct {
	configs                                               chan struct{}
	t                                                     *testing.T
	cfg                                                   Config
	ctl                                                   *Controller
	server                                                *httptest.Server
	health                                                *httptest.Server
	ctx                                                   context.Context
	mu                                                    sync.Mutex
	ws                                                    *websocket.Conn
	shell                                                 string
	p                                                     projection
	readyB                                                bool
	amounts                                               map[string]float64
	sourceReads, checks, reconciles, updates, connections int
	settings                                              string
	denied                                                string
	reads                                                 chan struct{}
	patches                                               chan json.RawMessage
	commands                                              chan command
	acks                                                  chan string
	delays                                                chan delay
	tick                                                  chan struct{}
}

func newFixture(t *testing.T) *fixture {
	_, p := failure()
	f := &fixture{t: t, p: p, shell: shellA, readyB: true, amounts: map[string]float64{"a": 0, "b": .25, "c": .5},
		commands: make(chan command, 8), acks: make(chan string, 16), delays: make(chan delay, 8), settings: "{}", configs: make(chan struct{}, 32), reads: make(chan struct{}, 16), patches: make(chan json.RawMessage, 8)}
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
		resume := make(chan struct{})
		select {
		case f.delays <- delay{d, resume}:
		case <-ctx.Done():
			return false
		}
		select {
		case <-resume:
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
		doc := ojson.NewDocString(`{"accounts":[{"email":"a@sentinel.test","ready":true},{"email":"b@sentinel.test"},{"email":"c@sentinel.test","ready":true}]}`)
		if doc.Set("accounts.1.ready", ready) != nil {
			f.t.Error("bad health fixture")
		}
		if _, err := doc.WriteTo(w); err != nil {
			f.t.Error(err)
		}
	case "/usage":
		email := r.Header.Get("X-Agy-Account")
		if r.URL.RawQuery != "includeDisabled=1" || !strings.HasSuffix(email, "@sentinel.test") {
			f.t.Error("bad pool request")
			w.WriteHeader(400)
			return
		}
		f.mu.Lock()
		amount, ok := f.amounts[strings.TrimSuffix(email, "@sentinel.test")]
		if email == "a@sentinel.test" {
			f.sourceReads++
		}
		f.mu.Unlock()
		if !ok {
			f.t.Error("unknown account")
		}
		doc := ojson.NewDocString(`{"groups":[{"buckets":[{"bucketId":"gemini-5h"},{"bucketId":"gemini-weekly","remainingFraction":0.8}]}]}`)
		if doc.Set("groups.0.buckets.0.remainingFraction", amount) != nil {
			f.t.Error("bad usage fixture")
		}
		if _, err := doc.WriteTo(w); err != nil {
			f.t.Error(err)
		}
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
		doc := ojson.NewDocString(`{"threads":[]}`)
		if doc.SetRaw("threads.0", historical) != nil || doc.SetRaw("threads.1", f.shell) != nil {
			f.t.Error("bad thread family")
		}
		answer = doc.String()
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
	case "server.getSettings":
		if string(msg.Payload) != "{}" {
			f.t.Error("wrong settings request")
		}
		answer = f.settings
	case "server.updateSettings":
		f.updates++
		var req struct{ Patch map[string]json.RawMessage }
		if json.Unmarshal(msg.Payload, &req) != nil || len(req.Patch) == 0 {
			f.t.Error("empty settings update")
		}
		if msg.Method != f.denied {
			doc := ojson.NewDocString(f.settings)
			for field, value := range req.Patch {
				if doc.SetRawBytes(field, value) != nil {
					f.t.Error("bad settings patch")
				}
			}
			f.settings = doc.String()
		}
		f.patches <- msg.Payload
		answer = f.settings
	default:
		f.t.Error("unexpected RPC")
	}
	f.mu.Unlock()
	reply := ojson.NewDocString(`{"_tag":"Exit","exit":{"_tag":"Success"}}`)
	if msg.Method == f.denied {
		reply = ojson.NewDocString(`{"_tag":"Exit","exit":{"_tag":"Failure","cause":[{"error":{"_tag":"EnvironmentAuthorizationError","message":"sentinel-token"}}]}}`)
	} else if reply.SetRaw("exit.value", answer) != nil {
		f.t.Error("bad reply")
	}
	if reply.Set("requestId", msg.ID) != nil {
		f.t.Error("bad request ID")
	}
	f.send(reply.String())
	switch msg.Method {
	case "server.getSettings":
		f.reads <- struct{}{}
	case "server.getConfig":
		f.configs <- struct{}{}
	}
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

func (f *fixture) chunk(items ...string) {
	f.t.Helper()
	doc := ojson.NewDocString(`{"_tag":"Chunk","requestId":"0","values":[]}`)
	for _, item := range items {
		if doc.SetRaw("values.-1", item) != nil {
			f.t.Fatal("bad shell item")
		}
	}
	f.send(doc.String())
	if receive(f.t, f.acks) != "Ack" {
		f.t.Fatal("missing ack")
	}
}

func (f *fixture) snapshot(rows ...string) {
	f.t.Helper()
	if receive(f.t, f.acks) != "{}" {
		f.t.Fatal("expected new subscription")
	}
	doc := ojson.NewDocString(`{"kind":"snapshot","snapshot":{"snapshotSequence":1,"threads":[]}}`)
	for _, row := range rows {
		if doc.SetRaw("snapshot.threads.-1", row) != nil {
			f.t.Fatal("bad snapshot")
		}
	}
	f.chunk(doc.String())
	wait := receive(f.t, f.delays)
	if wait.duration != poolInterval {
		f.t.Fatal("wrong steering interval")
	}
	f.tick = wait.resume
}

func (f *fixture) fail() {
	f.snapshot(historical)
	f.threadUpdated(2, f.shell)
}

func (f *fixture) threadUpdated(sequence int, shell string) {
	doc := ojson.NewDocString(`{"kind":"thread.updated","location":"active"}`)
	if doc.Set("sequence", sequence) != nil || doc.SetRaw("thread", shell) != nil {
		f.t.Fatal("bad thread update")
	}
	f.chunk(doc.String())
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
	close(receive(t, f.delays).resume)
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
	f.snapshot(historical, `{"id":"thread","latestRunId":"r","activeRunId":"r","status":"running","providerInstanceId":"a"}`)
	f.send(`{"_tag":"Pong"}`)
	f.send(`{"_tag":"Ping"}`)
	if receive(t, f.acks) != "Pong" {
		t.Fatal("missing pong")
	}
	f.until(200, `"verifiedAccounts":2`, `"unverifiedEmailAccounts":1`)
	f.chunk(`{"kind":"cursor","sequence":2}`, `{"kind":"thread.patched","threadId":"thread","location":"active","sequence":3,"patch":{"activeRunId":null,"status":"failed","lastErrorClass":"usage_limit"}}`)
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
		doc := ojson.NewDocString(shellA)
		if doc.Set("latestRunId", r.ID) != nil || doc.Set("providerInstanceId", account) != nil {
			t.Error("bad continuation")
		}
		f.shell = doc.String()
		shell := f.shell
		f.mu.Unlock()
		f.threadUpdated(4+i, shell)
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
			wait := receive(t, f.delays)
			if wait.duration != 30*time.Second {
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
			close(wait.resume)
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
			if f.checks < 2 || len(f.delays) != 0 || len(f.commands) != 0 || (tc == "positive" && f.sourceReads != 2) {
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
	receive(t, f.reads)
	f.mu.Lock()
	if errClose := f.ws.Close(); errClose != nil {
		t.Error(errClose)
	}
	f.mu.Unlock()
	wait := receive(t, f.delays)
	if wait.duration != time.Second {
		t.Fatal("initial backoff")
	}
	close(wait.resume)
	if receive(t, f.acks) != `{"afterSequence":42,"requestCompletionMarker":true}` {
		t.Fatal("bad resume")
	}
	f.send(`{"_tag":"Chunk","requestId":"0","values":[{"kind":"snapshot-required"}]}`)
	wait = receive(t, f.delays)
	if wait.duration != 2*time.Second {
		t.Fatal("backoff")
	}
	close(wait.resume)
	f.snapshot(historical)
	receive(t, f.reads)
	f.send(`{"_tag":"Exit","requestId":"0","exit":{"_tag":"Success","value":null}}`)
	wait = receive(t, f.delays)
	if wait.duration != time.Second {
		t.Fatal("backoff not reset")
	}
	close(wait.resume)
	f.snapshot(historical)
	f.until(200, "watching")
}

func TestBlockedRPC(t *testing.T) {
	f := newFixture(t)
	f.start()
	f.snapshot(historical)
	receive(t, f.reads)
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
	wait := receive(t, f.delays)
	if err := os.Rename(f.cfg.StateDir, f.cfg.StateDir+".moved"); err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	f.amounts["a"] = 0
	f.mu.Unlock()
	close(wait.resume)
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

func TestSteering(t *testing.T) {
	f := newFixture(t)
	f.settings = `{"defaultModelSelection":{"instanceId":"a","model":"gemini-x","options":{"z":false,"a":1},"extra":9},"fallbackModelSelection":{"instanceId":"b","model":"default","options":{"effort":"high"}},"favorites":[{"provider":"a","model":"gemini-x","extra":1},{"provider":"codex","model":"gemini-x"},{"provider":"b","model":"gemini-x","extra":2},{"provider":"antigravity_harry","model":"gemini-x"},{"provider":"c","model":"default"}],"other":true}`
	f.start()
	f.snapshot(`{"id":"thread","latestRunId":"r","activeRunId":"r","status":"running","providerInstanceId":"a"}`)
	receive(t, f.reads)
	patch := ojson.GetBytes(receive(t, f.patches), "patch")
	if len(patch.Map()) != 3 ||
		patch.Get("defaultModelSelection").Raw != `{"instanceId":"b","model":"gemini-x","options":{"z":false,"a":1},"extra":9}` ||
		patch.Get("fallbackModelSelection").Raw != `{"instanceId":"c","model":"default","options":{"effort":"high"}}` ||
		patch.Get("favorites").Raw != `[{"provider":"b","model":"gemini-x","extra":1},{"provider":"codex","model":"gemini-x"},{"provider":"antigravity_harry","model":"gemini-x"},{"provider":"b","model":"default"}]` {
		t.Fatalf("unexpected patch %s", patch.Raw)
	}
	f.chunk(`{"kind":"synchronized","throughSequence":1}`)
	receive(t, f.reads)
	f.mu.Lock()
	f.amounts["c"] = 0
	f.mu.Unlock()
	close(f.tick)
	receive(t, f.reads)
	wait := receive(t, f.delays)
	if wait.duration != poolInterval {
		t.Fatal("wrong periodic interval")
	}
	patch = ojson.GetBytes(receive(t, f.patches), "patch")
	if len(patch.Map()) != 1 || patch.Get("fallbackModelSelection.instanceId").Str != "b" {
		t.Fatalf("unexpected periodic patch %s", patch.Raw)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.updates != 2 || len(f.delays) != 0 || len(f.commands) != 0 || f.checks != 0 {
		t.Fatal("redundant write, duplicate timer or active thread change")
	}
}

func TestSteeringAfterSwitch(t *testing.T) {
	f := newFixture(t)
	f.settings = `{"defaultModelSelection":{"instanceId":"codex","model":"gpt-x"},"fallbackModelSelection":{"instanceId":"claudeAgent","model":"default"},"favorites":[{"provider":"b","model":"gemini-x"},{"provider":"muse_pool","model":"muse-x"}]}`
	f.start()
	f.snapshot(historical)
	receive(t, f.reads)
	f.mu.Lock()
	f.amounts["b"] = 0
	f.mu.Unlock()
	f.threadUpdated(2, f.shell)
	if cmd := receive(t, f.commands); cmd.ModelSelection.InstanceID != "c" {
		t.Fatal("selected a five-hour exhausted account")
	}
	receive(t, f.reads)
	patch := ojson.GetBytes(receive(t, f.patches), "patch")
	if len(patch.Map()) != 1 || patch.Get("favorites").Raw != `[{"provider":"c","model":"gemini-x"},{"provider":"muse_pool","model":"muse-x"}]` {
		t.Fatalf("unexpected post-switch patch %s", patch.Raw)
	}
}

func TestSteeringUnavailable(t *testing.T) {
	for _, mode := range []string{"unreachable", "exhausted"} {
		t.Run(mode, func(t *testing.T) {
			f := newFixture(t)
			f.settings = `{"defaultModelSelection":{"instanceId":"a","model":"default"}}`
			if mode == "unreachable" {
				server := httptest.NewServer(http.NotFoundHandler())
				server.Close()
				f.cfg.PoolURL = server.URL
			} else {
				f.amounts["b"], f.amounts["c"] = 0, 0
			}
			f.start()
			f.snapshot(historical)
			receive(t, f.configs)
			f.chunk(`{"kind":"synchronized","throughSequence":1}`)
			receive(t, f.configs)
			if len(f.patches) != 0 || len(f.reads) != 0 {
				t.Fatal("accessed settings without an available account")
			}
		})
	}
}

func TestSteeringDenied(t *testing.T) {
	logs := captureLogs(t)
	f := newFixture(t)
	f.denied = "server.updateSettings"
	f.settings = `{"defaultModelSelection":{"instanceId":"a","model":"default"}}`
	f.p.Runs[0].Ordinal = 2
	f.p.Runs = append([]run{{ID: "previous", Ordinal: 1, Status: "completed", ProviderInstanceID: "a"}}, f.p.Runs...)
	f.start()
	f.snapshot(historical)
	receive(t, f.reads)
	receive(t, f.patches)
	f.until(200, "steering_denied")
	f.chunk(`{"kind":"synchronized","throughSequence":1}`)
	close(f.tick)
	receive(t, f.delays)
	f.threadUpdated(2, f.shell)
	if cmd := receive(t, f.commands); cmd.ModelSelection.InstanceID != "b" || cmd.ManualContinuationOfRunID != "r" {
		t.Fatal("wrong continuation after settings denial")
	}
	health := f.until(200, `"switches":1`, `"state":"watching"`)
	output := logs.String()
	if strings.Count(output, `level=error msg="steering disabled" host=bee reason=settings_write_denied`) != 1 || strings.Contains(output+health, secrets) || strings.Contains(output+health, "sentinel-ticket") {
		t.Fatal("missing, repeated or sensitive denial log")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.connections != 1 || f.updates != 1 || len(f.reads) != 0 {
		t.Fatal("retried steering or reconnected")
	}
}

func TestSettingsReadDenied(t *testing.T) {
	f := newFixture(t)
	f.denied = "server.getSettings"
	f.start()
	f.snapshot(historical)
	f.until(503, "blocked_auth")
}
