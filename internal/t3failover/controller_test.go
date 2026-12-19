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

type modelSetCommand struct {
	Type, CommandID, ThreadID string
	ModelSelection            selection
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
	updateFail                                            int
	beforeUpsert                                          func(json.RawMessage)
	reads                                                 chan struct{}
	patches                                               chan json.RawMessage
	commands                                              chan command
	modelSets                                             chan modelSetCommand
	taskStreams                                           chan string
	taskAcks                                              chan string
	taskUpserts                                           chan json.RawMessage
	acks                                                  chan string
	delays                                                chan delay
	tick                                                  chan struct{}
}

func newFixture(t *testing.T) *fixture {
	_, p := failure()
	f := &fixture{t: t, p: p, shell: shellA, readyB: true, amounts: map[string]float64{"a": 0, "b": .25, "c": .5},
		commands: make(chan command, 8), modelSets: make(chan modelSetCommand, 16), taskStreams: make(chan string, 16),
		taskAcks: make(chan string, 16), taskUpserts: make(chan json.RawMessage, 16),
		acks: make(chan string, 16), delays: make(chan delay, 8), settings: "{}", configs: make(chan struct{}, 32), reads: make(chan struct{}, 16), patches: make(chan json.RawMessage, 8)}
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
	if msg.Tag == "Ack" {
		if msg.RequestID == "0" {
			f.acks <- msg.Tag
		} else {
			f.taskAcks <- msg.RequestID
		}
		return
	}
	if msg.Tag == "Pong" {
		f.acks <- msg.Tag
		return
	}
	if msg.Tag != "Request" || msg.Headers == nil {
		f.t.Error("invalid request frame")
	}
	var answer string
	var nonAuthFail bool
	var beforeUpsert func(json.RawMessage)
	f.mu.Lock()
	switch msg.Method {
	case "orchestration.subscribeShell":
		payload := string(msg.Payload)
		f.mu.Unlock()
		f.acks <- payload
		return
	case "scheduledTasks.subscribe":
		if string(msg.Payload) != "{}" {
			f.t.Error("wrong scheduled tasks subscription")
		}
		id := msg.ID
		denied := msg.Method == f.denied
		f.mu.Unlock()
		f.taskStreams <- id
		if denied {
			reply := ojson.NewDocString(`{"_tag":"Exit","exit":{"_tag":"Failure","cause":[{"error":{"_tag":"EnvironmentAuthorizationError","message":"sentinel-token"}}]}}`)
			if reply.Set("requestId", id) != nil {
				f.t.Error("bad request ID")
			}
			f.send(reply.String())
		}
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
		if ojson.GetBytes(msg.Payload, "type").Str == "thread.model-selection.set" {
			var cmd modelSetCommand
			if json.Unmarshal(msg.Payload, &cmd) != nil || cmd.CommandID == "" || cmd.ThreadID == "" || cmd.ModelSelection.InstanceID == "" || cmd.ModelSelection.Model == "" {
				f.t.Error("wrong model selection set")
			}
			f.modelSets <- cmd
			answer = `{"sequence":9}`
			break
		}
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
		if f.updateFail > 0 {
			f.updateFail--
			nonAuthFail = true
		} else if msg.Method != f.denied {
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
	case "scheduledTasks.upsert":
		beforeUpsert = f.beforeUpsert
		answer = `{}`
	default:
		f.t.Error("unexpected RPC")
	}
	denied := msg.Method == f.denied
	f.mu.Unlock()
	reply := ojson.NewDocString(`{"_tag":"Exit","exit":{"_tag":"Success"}}`)
	if denied {
		reply = ojson.NewDocString(`{"_tag":"Exit","exit":{"_tag":"Failure","cause":[{"error":{"_tag":"EnvironmentAuthorizationError","message":"sentinel-token"}}]}}`)
	} else if nonAuthFail {
		reply = ojson.NewDocString(`{"_tag":"Exit","exit":{"_tag":"Failure","cause":[{"error":{"_tag":"InternalError","message":"sentinel-text"}}]}}`)
	} else if reply.SetRaw("exit.value", answer) != nil {
		f.t.Error("bad reply")
	}
	if reply.Set("requestId", msg.ID) != nil {
		f.t.Error("bad request ID")
	}
	if beforeUpsert != nil {
		go func(payload json.RawMessage, replyStr string, sendUpsert bool) {
			beforeUpsert(payload)
			f.send(replyStr)
			if sendUpsert {
				f.taskUpserts <- payload
			}
		}(msg.Payload, reply.String(), msg.Method == "scheduledTasks.upsert" && !denied)
		return
	}
	if msg.Method == "scheduledTasks.upsert" && !denied {
		f.taskUpserts <- msg.Payload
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

func (f *fixture) taskChunk(streamID string, tasks ...string) {
	f.t.Helper()
	doc := ojson.NewDocString(`{"_tag":"Chunk","values":[{"tasks":[]}]}`)
	if doc.Set("requestId", streamID) != nil {
		f.t.Fatal("bad task stream ID")
	}
	for _, task := range tasks {
		if doc.SetRaw("values.0.tasks.-1", task) != nil {
			f.t.Fatal("bad task item")
		}
	}
	f.send(doc.String())
	if got := receive(f.t, f.taskAcks); got != streamID {
		f.t.Fatalf("expected ack for %s, got %s", streamID, got)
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

func TestAutoSnoozeFailover(t *testing.T) {
	resetAt := time.Now().Add(time.Hour).UTC().Truncate(time.Second)
	resetISO := resetAt.Format(time.RFC3339)
	manualISO := resetAt.Add(time.Hour).Format(time.RFC3339)

	autoShellDoc := ojson.NewDocString(shellA)
	if autoShellDoc.Set("snoozedUntil", resetISO) != nil ||
		autoShellDoc.Set("limitRecovery.runId", "r") != nil ||
		autoShellDoc.Set("limitRecovery.resetAt", resetISO) != nil ||
		autoShellDoc.Set("limitRecovery.snooze", true) != nil {
		t.Fatal("auto shell fixture")
	}
	autoShell := autoShellDoc.String()

	t.Run("thread.updated", func(t *testing.T) {
		f := newFixture(t)
		f.shell = autoShell
		f.start()
		f.snapshot(historical)
		f.threadUpdated(2, autoShell)
		if cmd := receive(t, f.commands); cmd.ModelSelection.InstanceID != "b" || cmd.ManualContinuationOfRunID != "r" {
			t.Fatalf("unexpected failover %+v", cmd)
		}
	})

	t.Run("thread.patched", func(t *testing.T) {
		f := newFixture(t)
		f.shell = autoShell
		f.start()
		f.snapshot(historical, `{"id":"thread","latestRunId":"r","activeRunId":"r","status":"running","providerInstanceId":"a"}`)
		patchDoc := ojson.NewDocString(`{"kind":"thread.patched","threadId":"thread","location":"active","sequence":2,"patch":{"activeRunId":null,"status":"failed","lastErrorClass":"usage_limit"}}`)
		if patchDoc.Set("patch.snoozedUntil", resetISO) != nil ||
			patchDoc.Set("patch.limitRecovery.runId", "r") != nil ||
			patchDoc.Set("patch.limitRecovery.resetAt", resetISO) != nil ||
			patchDoc.Set("patch.limitRecovery.snooze", true) != nil {
			t.Fatal("patch fixture")
		}
		f.chunk(patchDoc.String())
		if cmd := receive(t, f.commands); cmd.ModelSelection.InstanceID != "b" || cmd.ManualContinuationOfRunID != "r" {
			t.Fatalf("unexpected patched failover %+v", cmd)
		}
	})

	t.Run("manual snooze aborts evaluation", func(t *testing.T) {
		f := newFixture(t)
		f.shell = autoShell
		f.amounts["a"] = .4
		f.start()
		f.snapshot(historical)
		f.threadUpdated(2, autoShell)
		wait := receive(t, f.delays)
		if wait.duration != poolInterval {
			t.Fatal("expected delayed reread")
		}
		manualDoc := ojson.NewDocString(autoShell)
		if manualDoc.Set("snoozedUntil", manualISO) != nil {
			t.Fatal("manual shell fixture")
		}
		f.mu.Lock()
		f.shell = manualDoc.String()
		f.amounts["a"] = 0
		f.mu.Unlock()
		patchDoc := ojson.NewDocString(`{"kind":"thread.patched","threadId":"thread","location":"active","sequence":3,"patch":{}}`)
		if patchDoc.Set("patch.snoozedUntil", manualISO) != nil {
			t.Fatal("manual patch fixture")
		}
		f.chunk(patchDoc.String())
		close(wait.resume)
		f.threadUpdated(4, manualDoc.String())
		f.until(200, `"state":"watching"`)
		if len(f.commands) != 0 {
			t.Fatal("dispatched after manual snooze")
		}
	})
}

func TestSteeringNonAuthError(t *testing.T) {
	logs := captureLogs(t)
	f := newFixture(t)
	f.settings = `{"defaultModelSelection":{"instanceId":"a","model":"default"}}`
	f.updateFail = 1
	f.start()
	f.snapshot(historical)
	receive(t, f.reads)
	receive(t, f.patches)
	deadline := time.After(5 * time.Second)
	for !strings.Contains(logs.String(), `level=warning msg="steering failed"`) {
		select {
		case <-deadline:
			t.Fatalf("missing steering warning log: %s", logs.String())
		default:
			runtime.Gosched()
		}
	}
	if strings.Contains(logs.String(), "sentinel-text") || strings.Contains(logs.String(), "steering disabled") {
		t.Fatalf("unexpected log output: %s", logs.String())
	}
	close(f.tick)
	receive(t, f.delays)
	receive(t, f.reads)
	patch := ojson.GetBytes(receive(t, f.patches), "patch")
	if patch.Get("defaultModelSelection.instanceId").Str != "b" {
		t.Fatalf("expected retry patch to b, got %s", patch.Raw)
	}
	health := f.until(200, `"state":"watching"`)
	if strings.Contains(health, "steering_denied") {
		t.Fatalf("unexpected steering_denied in health: %s", health)
	}
}

func TestScheduledTaskSteering(t *testing.T) {
	logs := captureLogs(t)
	f := newFixture(t)
	f.settings = `{"defaultModelSelection":{"instanceId":"b","model":"default"},"fallbackModelSelection":{"instanceId":"c","model":"default"}}`
	f.start()

	streamID := receive(t, f.taskStreams)
	if streamID != "1" {
		t.Fatalf("expected reserved task stream ID 1, got %s", streamID)
	}

	threadFresh := `{"id":"t-fresh","latestRunId":"rf","providerInstanceId":"a","status":"completed","modelSelection":{"instanceId":"a","model":"gemini-custom","options":{"thinking":"high"}}}`
	threadBusy := `{"id":"t-busy","latestRunId":"rb","providerInstanceId":"a","status":"completed","handoffBlocked":true,"modelSelection":{"instanceId":"a","model":"gemini-busy","options":{"effort":"low"}}}`
	threadShared := `{"id":"t-shared","latestRunId":"rs","providerInstanceId":"a","status":"completed","modelSelection":{"instanceId":"a","model":"gemini-shared"}}`

	f.snapshot(historical, threadFresh, threadBusy, threadShared)
	receive(t, f.reads)

	taskWebhook := `{
		"id":"task-webhook",
		"title":"Webhook Job",
		"prompt":"sentinel-prompt",
		"enabled":true,
		"projectId":"proj-1",
		"threadId":null,
		"sendMode":"immediate",
		"workspaceStrategy":"default",
		"runtimeMode":"auto",
		"interactionMode":"default",
		"gateScript":"echo ok",
		"createdBy":"user",
		"creationSource":"web",
		"schedule":{
			"type":"webhook",
			"signature":{"header":"x-sig","encoding":"hex","prefix":"sha256=","secret":"sentinel-secret","secretRef":"sec-ref","hasSecret":true},
			"maxDeliveryAgeMinutes":10,
			"dedupe":{"windowMs":60000},
			"filters":[{"field":"event","equals":"push"}]
		},
		"modelSelection":{"instanceId":"a","model":"gemini-x","options":{"effort":"high"}},
		"createdAt":"2026-01-01T00:00:00Z",
		"updatedAt":"2026-01-02T00:00:00Z",
		"nextRunAt":"2026-01-03T00:00:00Z",
		"lastRunAt":"2026-01-02T00:00:00Z",
		"lastRunStatus":"ok",
		"lastRunError":null,
		"lastRunQueued":false,
		"lastRunInProgress":false,
		"runCount":4,
		"webhook":{"url":"https://sentinel-webhook.invalid/hook"},
		"blockedByPolicy":false
	}`
	taskOnce := `{
		"id":"task-once",
		"title":"Once Job",
		"prompt":"run once",
		"enabled":true,
		"projectId":"proj-1",
		"threadId":"t-fresh",
		"threadMode":"fresh_session",
		"workspaceStrategy":"default",
		"runtimeMode":"auto",
		"interactionMode":"default",
		"schedule":{"type":"once","runAt":"2027-01-01T00:00:00Z"},
		"modelSelection":{"instanceId":"a","model":"gemini-task"},
		"createdAt":"2026-01-01T00:00:00Z",
		"updatedAt":"2026-01-02T00:00:00Z"
	}`
	taskDisabled := `{"id":"task-disabled","title":"Off","prompt":"p","enabled":false,"schedule":{"type":"interval","everyMs":60000},"modelSelection":{"instanceId":"a","model":"gemini-x"},"createdAt":"1","updatedAt":"1"}`
	taskNonPool := `{"id":"task-codex","title":"Codex","prompt":"p","enabled":true,"schedule":{"type":"interval","everyMs":60000},"modelSelection":{"instanceId":"codex","model":"gpt-x"},"createdAt":"1","updatedAt":"1"}`
	taskNoopBusy := `{"id":"task-noop","title":"Busy","prompt":"p","enabled":true,"threadId":"t-busy","threadMode":"fresh_session","schedule":{"type":"interval","everyMs":60000},"modelSelection":{"instanceId":"b","model":"gemini-x"},"createdAt":"1","updatedAt":"1"}`
	taskLegacy := `{"id":"task-legacy","title":"Legacy","prompt":"sentinel-prompt","enabled":true,"schedule":{"type":"interval","everyMs":30000},"modelSelection":{"instanceId":"a","model":"gemini-x"},"createdAt":"1","updatedAt":"1"}`
	taskSharedFresh := `{"id":"task-shared-fresh","title":"SF","prompt":"p","enabled":true,"threadId":"t-shared","threadMode":"fresh_session","schedule":{"type":"interval","everyMs":60000},"modelSelection":{"instanceId":"b","model":"gemini-x"},"createdAt":"1","updatedAt":"1"}`
	taskSharedContinue := `{"id":"task-shared-continue","title":"SC","prompt":"p","enabled":true,"threadId":"t-shared","schedule":{"type":"interval","everyMs":60000},"modelSelection":{"instanceId":"b","model":"gemini-x"},"createdAt":"1","updatedAt":"1"}`

	f.taskChunk(streamID, taskWebhook, taskOnce, taskDisabled, taskNonPool, taskNoopBusy, taskLegacy, taskSharedFresh, taskSharedContinue)

	receive(t, f.reads)
	upsert1 := ojson.ParseBytes(receive(t, f.taskUpserts))
	upsert2 := ojson.ParseBytes(receive(t, f.taskUpserts))
	if upsert1.Get("id").Str != "task-webhook" || upsert2.Get("id").Str != "task-once" {
		t.Fatalf("unexpected upserts: %s / %s", upsert1.Raw, upsert2.Raw)
	}
	if !upsert1.Get("requireExisting").Bool() ||
		upsert1.Get("modelSelection.instanceId").Str != "b" ||
		upsert1.Get("modelSelection.model").Str != "gemini-x" ||
		upsert1.Get("modelSelection.options.effort").Str != "high" ||
		upsert1.Get("schedule.signature.header").Str != "x-sig" ||
		upsert1.Get("schedule.signature.encoding").Str != "hex" ||
		upsert1.Get("schedule.signature.prefix").Str != "sha256=" ||
		upsert1.Get("schedule.signature.secret").Exists() ||
		upsert1.Get("schedule.signature.secretRef").Exists() ||
		upsert1.Get("schedule.signature.hasSecret").Exists() ||
		upsert1.Get("schedule.maxDeliveryAgeMinutes").Int() != 10 ||
		upsert1.Get("schedule.dedupe.windowMs").Int() != 60000 ||
		upsert1.Get("schedule.filters.0.equals").Str != "push" ||
		upsert1.Get("gateScript").Str != "echo ok" ||
		upsert1.Get("createdBy").Str != "user" ||
		upsert1.Get("creationSource").Str != "web" ||
		upsert1.Get("sendMode").Str != "immediate" ||
		upsert1.Get("threadId").Exists() ||
		upsert1.Get("unbindThread").Exists() {
		t.Fatalf("bad webhook upsert: %s", upsert1.Raw)
	}
	for _, forbidden := range []string{"createdAt", "updatedAt", "nextRunAt", "lastRunAt", "lastRunStatus", "lastRunError", "lastRunQueued", "lastRunInProgress", "runCount", "webhook", "blockedByPolicy"} {
		if upsert1.Get(forbidden).Exists() {
			t.Fatalf("output-only field %s copied into upsert: %s", forbidden, upsert1.Raw)
		}
	}
	if !upsert2.Get("requireExisting").Bool() ||
		upsert2.Get("modelSelection.instanceId").Str != "b" ||
		upsert2.Get("schedule.type").Str != "once" ||
		upsert2.Get("threadId").Str != "t-fresh" ||
		upsert2.Get("threadMode").Str != "fresh_session" {
		t.Fatalf("bad once upsert: %s", upsert2.Raw)
	}

	setFresh := receive(t, f.modelSets)
	if setFresh.ThreadID != "t-fresh" || setFresh.ModelSelection.InstanceID != "b" ||
		setFresh.ModelSelection.Model != "gemini-custom" || string(setFresh.ModelSelection.Options) != `{"thinking":"high"}` {
		t.Fatalf("unexpected bound thread steer: %+v", setFresh)
	}

	taskWebhookDone := ojson.NewDocString(taskWebhook)
	taskOnceDone := ojson.NewDocString(taskOnce)
	if taskWebhookDone.Set("modelSelection.instanceId", "b") != nil || taskOnceDone.Set("modelSelection.instanceId", "b") != nil {
		t.Fatal("task done fixture")
	}
	f.taskChunk(streamID, taskWebhookDone.String(), taskOnceDone.String(), taskDisabled, taskNonPool, taskNoopBusy, taskLegacy, taskSharedFresh, taskSharedContinue)

	f.chunk(
		`{"kind":"thread.patched","threadId":"t-fresh","location":"active","sequence":2,"patch":{"providerInstanceId":"b","modelSelection":{"instanceId":"b","model":"gemini-custom","options":{"thinking":"high"}}}}`,
		`{"kind":"thread.patched","threadId":"t-busy","location":"active","sequence":3,"patch":{"handoffBlocked":false}}`,
	)
	close(f.tick)
	receive(t, f.delays)
	receive(t, f.reads)

	setBusy := receive(t, f.modelSets)
	if setBusy.ThreadID != "t-busy" || setBusy.ModelSelection.InstanceID != "b" ||
		setBusy.ModelSelection.Model != "gemini-busy" || string(setBusy.ModelSelection.Options) != `{"effort":"low"}` ||
		setBusy.CommandID == setFresh.CommandID {
		t.Fatalf("unexpected second bound thread steer: %+v", setBusy)
	}

	out := logs.String()
	if !strings.Contains(out, "taskId=task-legacy") {
		t.Fatalf("missing legacy interval warning: %s", out)
	}
	for _, secret := range []string{"sentinel-prompt", "sentinel-secret", "sentinel-webhook.invalid"} {
		if strings.Contains(out, secret) {
			t.Fatalf("leaked sensitive task field %s in logs: %s", secret, out)
		}
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	if f.updates != 0 || len(f.taskUpserts) != 0 || len(f.modelSets) != 0 {
		t.Fatalf("unexpected extra writes: updates=%d upserts=%d modelSets=%d", f.updates, len(f.taskUpserts), len(f.modelSets))
	}
}

func TestScheduledTaskConcurrentEditAndResubscribe(t *testing.T) {
	f := newFixture(t)
	f.settings = `{"defaultModelSelection":{"instanceId":"b","model":"default"},"fallbackModelSelection":{"instanceId":"c","model":"default"}}`
	f.start()

	streamID := receive(t, f.taskStreams)
	f.snapshot(historical)
	receive(t, f.reads)

	task1 := `{"id":"t1","title":"One","prompt":"p1","enabled":true,"schedule":{"type":"interval","everyMs":60000},"modelSelection":{"instanceId":"a","model":"gemini-x"},"createdAt":"2026-01-01T00:00:00Z","updatedAt":"2026-01-01T00:00:00Z"}`
	task2 := `{"id":"t2","title":"Two","prompt":"p2","enabled":true,"schedule":{"type":"interval","everyMs":60000},"modelSelection":{"instanceId":"a","model":"gemini-x"},"createdAt":"2026-01-01T00:00:00Z","updatedAt":"2026-01-01T00:00:00Z"}`
	task3 := `{"id":"t3","title":"Three","prompt":"p3","enabled":true,"schedule":{"type":"interval","everyMs":60000},"modelSelection":{"instanceId":"a","model":"gemini-x"},"createdAt":"2026-01-01T00:00:00Z","updatedAt":"2026-01-01T00:00:00Z"}`
	task4 := `{"id":"t4","title":"Four","prompt":"p4","enabled":true,"schedule":{"type":"interval","everyMs":60000},"modelSelection":{"instanceId":"a","model":"gemini-x"},"createdAt":"2026-01-01T00:00:00Z","updatedAt":"2026-01-01T00:00:00Z"}`
	task2Edited := `{"id":"t2","title":"Two edited","prompt":"p2","enabled":true,"schedule":{"type":"interval","everyMs":60000},"modelSelection":{"instanceId":"a","model":"gemini-x"},"createdAt":"2026-01-01T00:00:00Z","updatedAt":"2026-01-02T00:00:00Z"}`

	var fired atomic.Bool
	f.mu.Lock()
	f.beforeUpsert = func(payload json.RawMessage) {
		if ojson.GetBytes(payload, "id").Str == "t1" && fired.CompareAndSwap(false, true) {
			f.taskChunk(streamID, task1, task2Edited, task4)
		}
	}
	f.mu.Unlock()

	f.taskChunk(streamID, task1, task2, task3, task4)
	receive(t, f.reads)
	got1 := ojson.ParseBytes(receive(t, f.taskUpserts))
	got2 := ojson.ParseBytes(receive(t, f.taskUpserts))
	if got1.Get("id").Str != "t1" || got2.Get("id").Str != "t4" {
		t.Fatalf("expected only t1 and t4 upserts, got %s and %s", got1.Raw, got2.Raw)
	}

	exitDoc := ojson.NewDocString(`{"_tag":"Exit","exit":{"_tag":"Failure","cause":[{"error":{"_tag":"StreamClosed"}}]}}`)
	if exitDoc.Set("requestId", streamID) != nil {
		t.Fatal("exit fixture")
	}
	f.send(exitDoc.String())

	f.threadUpdated(2, f.shell)
	if cmd := receive(t, f.commands); cmd.ModelSelection.InstanceID != "b" {
		t.Fatalf("shell failover broken after task stream exit: %+v", cmd)
	}
	f.until(200, `"switches":1`, `"state":"watching"`)

	newStreamID := receive(t, f.taskStreams)
	if newStreamID == "" || newStreamID == "0" || newStreamID == streamID {
		t.Fatalf("expected fresh task stream ID, got %q (old %q)", newStreamID, streamID)
	}
	receive(t, f.reads)

	taskAfter := `{"id":"t-after","title":"After","prompt":"p","enabled":true,"schedule":{"type":"interval","everyMs":60000},"modelSelection":{"instanceId":"a","model":"gemini-x"},"createdAt":"2026-01-01T00:00:00Z","updatedAt":"2026-01-01T00:00:00Z"}`
	f.taskChunk(newStreamID, taskAfter)
	receive(t, f.reads)
	afterUpsert := ojson.ParseBytes(receive(t, f.taskUpserts))
	if afterUpsert.Get("id").Str != "t-after" || afterUpsert.Get("modelSelection.instanceId").Str != "b" {
		t.Fatalf("unexpected post-resubscribe upsert: %s", afterUpsert.Raw)
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	if f.connections != 1 || len(f.taskUpserts) != 0 {
		t.Fatalf("unexpected reconnect or extra upserts: connections=%d upserts=%d", f.connections, len(f.taskUpserts))
	}
}

func TestScheduledTaskStreamAuthDenied(t *testing.T) {
	f := newFixture(t)
	f.denied = "scheduledTasks.subscribe"
	f.start()

	receive(t, f.taskStreams)
	f.snapshot(historical)
	receive(t, f.reads)

	f.threadUpdated(2, f.shell)
	if cmd := receive(t, f.commands); cmd.ModelSelection.InstanceID != "b" {
		t.Fatalf("shell failover broken after task stream auth denial: %+v", cmd)
	}
	f.until(200, `"switches":1`, `"state":"watching"`)
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.connections != 1 || len(f.taskStreams) != 0 {
		t.Fatalf("resubscribed or reconnected after task auth denial: connections=%d streams=%d", f.connections, len(f.taskStreams))
	}
}
