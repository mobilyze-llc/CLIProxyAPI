package management

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/MoeForge/moego/json"
	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
)

const agyPoolElitmanUsage = `{"groups":[{"displayName":"Gemini","description":"Gemini models","buckets":[` +
	`{"bucketId":"daily","displayName":"Daily","window":"daily","remainingFraction":0,"resetTime":"2026-12-05T00:00:00Z"}]}]}`

const agyPoolAllBucketsUsage = `{"groups":[{"displayName":"Gemini","buckets":[` +
	`{"bucketId":"daily","remainingFraction":0},{"bucketId":"off","remainingFraction":0.5,"disabled":true}]}]}`

type agyPoolSidecarStub struct {
	mu       sync.Mutex
	accounts []string
	uris     []string
	replies  map[string]func(http.ResponseWriter)
}

func (s *agyPoolSidecarStub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	account := r.Header.Get("X-Agy-Account")
	s.mu.Lock()
	s.accounts = append(s.accounts, account)
	s.uris = append(s.uris, r.URL.RequestURI())
	reply := s.replies[account]
	s.mu.Unlock()
	if r.Method != http.MethodGet || r.URL.Path != "/usage" || reply == nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"error":{"code":503,"message":"agy-pool has no account ` + account + `"}}`))
		return
	}
	reply(w)
}

func (s *agyPoolSidecarStub) seen() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.accounts...)
}

func (s *agyPoolSidecarStub) seenURIs() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.uris...)
}

func agyPoolReply(status int, body string) func(http.ResponseWriter) {
	return func(w http.ResponseWriter) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}
}

func newAgyPoolSidecarStub(t *testing.T) (*agyPoolSidecarStub, string) {
	t.Helper()
	stub := &agyPoolSidecarStub{replies: map[string]func(http.ResponseWriter){
		"elitman@example.com":  agyPoolReply(http.StatusOK, agyPoolElitmanUsage),
		"helium@example.com":   agyPoolReply(http.StatusOK, `{"groups":[]}`),
		"broken@example.com":   agyPoolReply(http.StatusBadGateway, `{"error":{"code":502,"message":"agy usage exited with 1"}}`),
		"garbled@example.com":  agyPoolReply(http.StatusOK, `{"groups":`),
		"all@example.com":      agyPoolReply(http.StatusOK, agyPoolAllBucketsUsage),
		"nogroups@example.com": agyPoolReply(http.StatusOK, `{"buckets":[]}`),
	}}
	server := httptest.NewServer(stub)
	t.Cleanup(server.Close)
	return stub, server.URL
}

func newAgyPoolQuotaRouter(t *testing.T, baseURL string) (*gin.Engine, map[string]string) {
	t.Helper()
	gin.SetMode(gin.TestMode)
	manager := coreauth.NewManager(nil, nil, nil)
	manager.RegisterExecutor(&refreshRecordExecutor{provider: agyPoolProvider})
	credentials := []*coreauth.Auth{
		{ID: "agy-elitman", Provider: "agy-pool", Metadata: map[string]any{"email": "elitman@example.com"}},
		{ID: "agy-helium", Provider: "agy-pool", Metadata: map[string]any{"email": "helium@example.com"}},
		{ID: "agy-broken", Provider: "agy-pool", Metadata: map[string]any{"email": "broken@example.com"}},
		{ID: "agy-garbled", Provider: "agy-pool", Metadata: map[string]any{"email": "garbled@example.com"}},
		{ID: "agy-noemail", Provider: "agy-pool", Metadata: map[string]any{}},
		{ID: "agy-all", Provider: "agy-pool", Metadata: map[string]any{"email": "all@example.com"}},
		{ID: "agy-nogroups", Provider: "agy-pool", Metadata: map[string]any{"email": "nogroups@example.com"}},
		{ID: "agy-project", Provider: "agy-pool", Metadata: map[string]any{"email": "project@example.com", "project_id": "my-project", "priority": float64(7)}},
		{ID: "codex-other", Provider: "codex", Metadata: map[string]any{"email": "elitman@example.com"}},
	}
	for _, auth := range credentials {
		auth.Status = coreauth.StatusActive
		auth.Attributes = map[string]string{"runtime_only": "true"}
		if _, errRegister := manager.Register(context.Background(), auth); errRegister != nil {
			t.Fatalf("register %s: %v", auth.ID, errRegister)
		}
	}
	indexes := make(map[string]string)
	for _, auth := range manager.List() {
		auth.EnsureIndex()
		indexes[auth.ID] = auth.Index
	}
	h := NewHandlerWithoutConfigFilePath(&config.Config{
		AuthDir: t.TempDir(),
		AgyPool: config.AgyPoolConfig{BaseURL: baseURL},
	}, manager)

	router := gin.New()
	v8 := router.Group("/v8/management", func(c *gin.Context) {
		c.Set(ConfigV8ContextKey, true)
		c.Next()
	})
	v8.GET("/credentials", h.ListAuthFiles)
	v8.POST("/credentials/refresh", h.RefreshAuthFiles)
	v8.GET("/plugins/:id/quota", h.GetPluginQuota)
	v8.POST("/plugins/:id/quota", h.FetchPluginQuota)
	v8.POST("/requests/api-call", h.APICall)
	router.POST("/v0/management/api-call", h.APICall)
	router.GET("/v0/management/auth-files", h.ListAuthFiles)
	router.GET("/v0/management/plugins/:id/quota", h.GetPluginQuota)
	router.POST("/v0/management/plugins/:id/quota", h.FetchPluginQuota)
	router.POST("/v0/management/quota/fetch", h.FetchCredentialQuota)
	return router, indexes
}

func serveAgyPoolQuota(router *gin.Engine, method, target, body string) *httptest.ResponseRecorder {
	var req *http.Request
	if body == "" {
		req = httptest.NewRequest(method, target, nil)
	} else {
		req = httptest.NewRequest(method, target, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
	}
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	return rec
}

func agyPoolListEntry(t *testing.T, router *gin.Engine, target, id string) map[string]any {
	t.Helper()
	rec := serveAgyPoolQuota(router, http.MethodGet, target, "")
	if rec.Code != http.StatusOK {
		t.Fatalf("GET %s = %d %s", target, rec.Code, rec.Body.String())
	}
	var list struct {
		Files []map[string]any `json:"files"`
	}
	if errJSON := json.Unmarshal(rec.Body.Bytes(), &list); errJSON != nil {
		t.Fatalf("decode %s: %v", target, errJSON)
	}
	for _, entry := range list.Files {
		if entry["id"] == id {
			return entry
		}
	}
	t.Fatalf("GET %s has no entry %s: %s", target, id, rec.Body.String())
	return nil
}

func TestAgyPoolCredentialsAdvertiseQuotaWhenBaseURLIsConfigured(t *testing.T) {
	_, baseURL := newAgyPoolSidecarStub(t)
	for _, tc := range []struct {
		name         string
		baseURL      string
		target       string
		wantQuota    bool
		wantPluginID bool
		wantProvider string
	}{
		{name: "v8 configured", baseURL: baseURL, target: "/v8/management/credentials", wantQuota: true, wantPluginID: true, wantProvider: "agy-pool"},
		{name: "v0 configured", baseURL: baseURL, target: "/v0/management/auth-files", wantQuota: true, wantProvider: "antigravity"},
		{name: "v8 unconfigured", target: "/v8/management/credentials", wantProvider: "agy-pool"},
		{name: "v0 unconfigured", target: "/v0/management/auth-files", wantProvider: "agy-pool"},
		{name: "v8 non-http base URL", baseURL: "unix:///tmp/agy.sock", target: "/v8/management/credentials", wantProvider: "agy-pool"},
		{name: "v0 non-http base URL", baseURL: "unix:///tmp/agy.sock", target: "/v0/management/auth-files", wantProvider: "agy-pool"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			router, _ := newAgyPoolQuotaRouter(t, tc.baseURL)
			entry := agyPoolListEntry(t, router, tc.target, "agy-elitman")
			if got := entry["supports_quota"] == true; got != tc.wantQuota {
				t.Fatalf("supports_quota = %v, want %v: %v", entry["supports_quota"], tc.wantQuota, entry)
			}
			wantQuotaProvider, wantPluginID := any(nil), any(nil)
			if tc.wantQuota {
				wantQuotaProvider = "agy-pool"
			}
			if tc.wantPluginID {
				wantPluginID = "agy-pool"
			}
			if entry["quota_provider"] != wantQuotaProvider || entry["quota_plugin_id"] != wantPluginID {
				t.Fatalf("quota_provider = %v, quota_plugin_id = %v, want %v / %v", entry["quota_provider"], entry["quota_plugin_id"], wantQuotaProvider, wantPluginID)
			}
			if entry["type"] != tc.wantProvider || entry["provider"] != tc.wantProvider {
				t.Fatalf("type = %v, provider = %v, want %s", entry["type"], entry["provider"], tc.wantProvider)
			}
			wantProjectID := any(nil)
			if tc.wantProvider == "antigravity" {
				wantProjectID = "agy-pool"
			}
			if entry["project_id"] != wantProjectID {
				t.Fatalf("project_id = %v, want %v", entry["project_id"], wantProjectID)
			}
			if other := agyPoolListEntry(t, router, tc.target, "codex-other"); other["supports_quota"] != nil || other["type"] != "codex" {
				t.Fatalf("codex credential = %v, want type codex without supports_quota", other)
			}
		})
	}
}

func TestAgyPoolV0ProjectionKeepsCredentialFields(t *testing.T) {
	_, baseURL := newAgyPoolSidecarStub(t)
	router, indexes := newAgyPoolQuotaRouter(t, baseURL)
	entry := agyPoolListEntry(t, router, "/v0/management/auth-files", "agy-project")
	want := map[string]any{
		"type":       "antigravity",
		"provider":   "antigravity",
		"project_id": "my-project",
		"auth_index": indexes["agy-project"],
		"email":      "project@example.com",
		"priority":   float64(7),
	}
	for key, value := range want {
		if entry[key] != value {
			t.Fatalf("%s = %v, want %v: %v", key, entry[key], value, entry)
		}
	}
	if entry["supports_quota"] != true || entry["quota_provider"] != "agy-pool" {
		t.Fatalf("supports_quota = %v, quota_provider = %v, want true / agy-pool", entry["supports_quota"], entry["quota_provider"])
	}
}

func TestAgyPoolQuotaRoutesReadEachAccountFromTheSidecar(t *testing.T) {
	routes := []struct {
		name    string
		request func(index string) (method, target, body string)
	}{
		{name: "v8 POST plugin quota", request: func(index string) (string, string, string) {
			return http.MethodPost, "/v8/management/plugins/agy-pool/quota", `{"auth_index":"` + index + `"}`
		}},
		{name: "v8 GET plugin quota", request: func(index string) (string, string, string) {
			return http.MethodGet, "/v8/management/plugins/agy-pool/quota?auth_index=" + index, ""
		}},
		{name: "v0 GET plugin quota", request: func(index string) (string, string, string) {
			return http.MethodGet, "/v0/management/plugins/agy-pool/quota?auth_index=" + index, ""
		}},
		{name: "v0 quota fetch", request: func(index string) (string, string, string) {
			return http.MethodPost, "/v0/management/quota/fetch", `{"auth_index":"` + index + `"}`
		}},
	}
	for _, route := range routes {
		t.Run(route.name, func(t *testing.T) {
			stub, baseURL := newAgyPoolSidecarStub(t)
			router, indexes := newAgyPoolQuotaRouter(t, baseURL)

			method, target, body := route.request(indexes["agy-elitman"])
			rec := serveAgyPoolQuota(router, method, target, body)
			if rec.Code != http.StatusOK {
				t.Fatalf("elitman = %d %s", rec.Code, rec.Body.String())
			}
			want := `{"groups":[{"displayName":"Gemini","description":"Gemini models","buckets":[` +
				`{"bucketId":"daily","displayName":"Daily","window":"daily","remainingFraction":0,"resetTime":"2026-12-05T00:00:00Z"}]}]}`
			if rec.Body.String() != want {
				t.Fatalf("elitman body = %s, want %s", rec.Body.String(), want)
			}

			method, target, body = route.request(indexes["agy-helium"])
			rec = serveAgyPoolQuota(router, method, target, body)
			if rec.Code != http.StatusOK || rec.Body.String() != `{"groups":[]}` {
				t.Fatalf("helium = %d %s, want 200 {\"groups\":[]}", rec.Code, rec.Body.String())
			}

			if seen := strings.Join(stub.seen(), ","); seen != "elitman@example.com,helium@example.com" {
				t.Fatalf("sidecar saw X-Agy-Account %q", seen)
			}
		})
	}
}

func TestAgyPoolQuotaRejectsCredentialsFromOtherProviders(t *testing.T) {
	stub, baseURL := newAgyPoolSidecarStub(t)
	router, indexes := newAgyPoolQuotaRouter(t, baseURL)
	codex := indexes["codex-other"]
	for _, tc := range []struct {
		name, method, target, body string
		want                       int
	}{
		{name: "v8 plugin quota", method: http.MethodPost, target: "/v8/management/plugins/agy-pool/quota", body: `{"auth_index":"` + codex + `"}`, want: http.StatusBadRequest},
		{name: "v0 quota fetch with plugin_id", method: http.MethodPost, target: "/v0/management/quota/fetch", body: `{"auth_index":"` + codex + `","plugin_id":"agy-pool"}`, want: http.StatusBadRequest},
		{name: "v0 quota fetch with provider", method: http.MethodPost, target: "/v0/management/quota/fetch", body: `{"auth_index":"` + codex + `","provider":"agy-pool"}`, want: http.StatusNotImplemented},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := serveAgyPoolQuota(router, tc.method, tc.target, tc.body)
			if rec.Code != tc.want {
				t.Fatalf("%s = %d %s, want %d", tc.target, rec.Code, rec.Body.String(), tc.want)
			}
		})
	}
	if seen := stub.seen(); len(seen) != 0 {
		t.Fatalf("sidecar was called for a codex credential: %v", seen)
	}
	overrideRec := serveAgyPoolQuota(router, http.MethodPost, "/v0/management/quota/fetch", `{"auth_index":"`+indexes["agy-elitman"]+`","provider":"codex"}`)
	if overrideRec.Code != http.StatusNotImplemented {
		t.Fatalf("provider override = %d %s, want 501", overrideRec.Code, overrideRec.Body.String())
	}
	if seen := stub.seen(); len(seen) != 0 {
		t.Fatalf("sidecar was called when provider override selected codex: %v", seen)
	}
}

func TestAgyPoolRefreshV8PreservesQuotaCapability(t *testing.T) {
	_, baseURL := newAgyPoolSidecarStub(t)
	router, indexes := newAgyPoolQuotaRouter(t, baseURL)
	rec := serveAgyPoolQuota(router, http.MethodPost, "/v8/management/credentials/refresh", `{"name":"agy-elitman","auth_index":"`+indexes["agy-elitman"]+`"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("refresh = %d %s", rec.Code, rec.Body.String())
	}
	var payload struct {
		Auth map[string]any `json:"auth"`
	}
	if errJSON := json.Unmarshal(rec.Body.Bytes(), &payload); errJSON != nil {
		t.Fatalf("unmarshal refresh: %v", errJSON)
	}
	if payload.Auth["supports_quota"] != true || payload.Auth["quota_provider"] != "agy-pool" || payload.Auth["quota_plugin_id"] != "agy-pool" {
		t.Fatalf("refreshed auth missing quota fields: %+v", payload.Auth)
	}
}

func TestAgyPoolQuotaReportsMisconfigurationAndSidecarFailures(t *testing.T) {
	_, baseURL := newAgyPoolSidecarStub(t)
	for _, tc := range []struct {
		name, baseURL, id string
		want              int
		message           string
	}{
		{name: "no email", baseURL: baseURL, id: "agy-noemail", want: http.StatusServiceUnavailable, message: "agy-pool auth has no email"},
		{name: "no base URL", id: "agy-elitman", want: http.StatusServiceUnavailable, message: "agy-pool.base-url must be an http URL"},
		{name: "sidecar error", baseURL: baseURL, id: "agy-broken", want: http.StatusBadGateway, message: "agy-pool usage returned status 502: agy usage exited with 1"},
		{name: "malformed sidecar JSON", baseURL: baseURL, id: "agy-garbled", want: http.StatusBadGateway, message: "decode agy-pool usage response"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			router, indexes := newAgyPoolQuotaRouter(t, tc.baseURL)
			rec := serveAgyPoolQuota(router, http.MethodPost, "/v8/management/plugins/agy-pool/quota", `{"auth_index":"`+indexes[tc.id]+`"}`)
			if rec.Code != tc.want || !strings.Contains(rec.Body.String(), tc.message) {
				t.Fatalf("%s = %d %s, want %d containing %q", tc.id, rec.Code, rec.Body.String(), tc.want, tc.message)
			}
		})
	}
}

func agyPoolAPICall(t *testing.T, router *gin.Engine, target, index, method, rawURL string) (*httptest.ResponseRecorder, apiCallResponse) {
	t.Helper()
	body := `{"auth_index":"` + index + `","method":"` + method + `","url":"` + rawURL + `",` +
		`"header":{"Authorization":"Bearer $TOKEN$","Content-Type":"application/json"},"data":"{}"}`
	rec := serveAgyPoolQuota(router, http.MethodPost, target, body)
	var inner apiCallResponse
	if rec.Code == http.StatusOK {
		if errJSON := json.Unmarshal(rec.Body.Bytes(), &inner); errJSON != nil {
			t.Fatalf("decode api-call response: %v: %s", errJSON, rec.Body.String())
		}
	}
	return rec, inner
}

const (
	agyPoolQuotaSummaryURL = "https://cloudcode-pa.googleapis.com/v1internal:retrieveUserQuotaSummary"
	agyPoolLoadCodeAssist  = "https://cloudcode-pa.googleapis.com/v1internal:loadCodeAssist"
)

func TestAgyPoolV0APICallReadsQuotaSummaryFromTheSidecar(t *testing.T) {
	stub, baseURL := newAgyPoolSidecarStub(t)
	router, indexes := newAgyPoolQuotaRouter(t, baseURL)
	rec, inner := agyPoolAPICall(t, router, "/v0/management/api-call", indexes["agy-all"], http.MethodPost, agyPoolQuotaSummaryURL)
	if rec.Code != http.StatusOK || inner.StatusCode != http.StatusOK || inner.Body != agyPoolAllBucketsUsage {
		t.Fatalf("api-call = %d %s", rec.Code, rec.Body.String())
	}
	if got := inner.Header["Content-Type"]; len(got) != 1 || got[0] != "application/json" {
		t.Fatalf("inner Content-Type = %v", got)
	}
	if seen := strings.Join(stub.seen(), ","); seen != "all@example.com" {
		t.Fatalf("sidecar saw X-Agy-Account %q", seen)
	}
	if uris := strings.Join(stub.seenURIs(), ","); uris != "/usage?includeDisabled=1" {
		t.Fatalf("sidecar saw %q, want /usage?includeDisabled=1", uris)
	}
}

func TestAgyPoolV0APICallAnswersLoadCodeAssistLocally(t *testing.T) {
	stub, baseURL := newAgyPoolSidecarStub(t)
	router, indexes := newAgyPoolQuotaRouter(t, baseURL)
	rec, inner := agyPoolAPICall(t, router, "/v0/management/api-call", indexes["agy-elitman"], http.MethodPost, agyPoolLoadCodeAssist)
	if rec.Code != http.StatusOK || inner.StatusCode != http.StatusNotFound || inner.Body != "{}" {
		t.Fatalf("api-call = %d %s", rec.Code, rec.Body.String())
	}
	if seen := stub.seen(); len(seen) != 0 {
		t.Fatalf("sidecar was called for loadCodeAssist: %v", seen)
	}
}

func TestAgyPoolV0APICallReportsSidecarFailuresAsInnerBadGateway(t *testing.T) {
	_, baseURL := newAgyPoolSidecarStub(t)
	closed := httptest.NewServer(http.NotFoundHandler())
	closedURL := closed.URL
	closed.Close()
	for _, tc := range []struct {
		name, baseURL, id, message string
	}{
		{name: "sidecar error", baseURL: baseURL, id: "agy-broken", message: "agy-pool usage returned status 502: agy usage exited with 1"},
		{name: "invalid JSON", baseURL: baseURL, id: "agy-garbled", message: "agy-pool usage response has no groups array"},
		{name: "missing groups", baseURL: baseURL, id: "agy-nogroups", message: "agy-pool usage response has no groups array"},
		{name: "transport error", baseURL: closedURL, id: "agy-elitman", message: "agy-pool usage request failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			router, indexes := newAgyPoolQuotaRouter(t, tc.baseURL)
			rec, inner := agyPoolAPICall(t, router, "/v0/management/api-call", indexes[tc.id], http.MethodPost, agyPoolQuotaSummaryURL)
			if rec.Code != http.StatusOK || inner.StatusCode != http.StatusBadGateway {
				t.Fatalf("api-call = %d %s, want outer 200 inner 502", rec.Code, rec.Body.String())
			}
			var errBody struct {
				Error string `json:"error"`
			}
			if errJSON := json.Unmarshal([]byte(inner.Body), &errBody); errJSON != nil || !strings.Contains(errBody.Error, tc.message) {
				t.Fatalf("inner body = %s, want error containing %q", inner.Body, tc.message)
			}
		})
	}
}

func TestAgyPoolV0APICallReportsMisconfiguration(t *testing.T) {
	_, baseURL := newAgyPoolSidecarStub(t)
	for _, tc := range []struct {
		name, baseURL, id, message string
	}{
		{name: "no base URL", id: "agy-elitman", message: "agy-pool.base-url must be an http URL"},
		{name: "no email", baseURL: baseURL, id: "agy-noemail", message: "agy-pool auth has no email"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			router, indexes := newAgyPoolQuotaRouter(t, tc.baseURL)
			rec, _ := agyPoolAPICall(t, router, "/v0/management/api-call", indexes[tc.id], http.MethodPost, agyPoolQuotaSummaryURL)
			if rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), tc.message) {
				t.Fatalf("api-call = %d %s, want 503 containing %q", rec.Code, rec.Body.String(), tc.message)
			}
		})
	}
}

func TestAgyPoolAPICallFallsThroughOutsideTheV0QuotaSummary(t *testing.T) {
	stub, baseURL := newAgyPoolSidecarStub(t)
	router, indexes := newAgyPoolQuotaRouter(t, baseURL)
	for _, tc := range []struct {
		name, target, id, method, url string
	}{
		{name: "v8 api-call", target: "/v8/management/requests/api-call", id: "agy-elitman", method: http.MethodPost, url: agyPoolQuotaSummaryURL},
		{name: "GET", target: "/v0/management/api-call", id: "agy-elitman", method: http.MethodGet, url: agyPoolQuotaSummaryURL},
		{name: "codex credential", target: "/v0/management/api-call", id: "codex-other", method: http.MethodPost, url: agyPoolQuotaSummaryURL},
		{name: "other host", target: "/v0/management/api-call", id: "agy-elitman", method: http.MethodPost, url: "https://example.com/v1internal:retrieveUserQuotaSummary"},
		{name: "bare googleapis host", target: "/v0/management/api-call", id: "agy-elitman", method: http.MethodPost, url: "https://googleapis.com/v1internal:loadCodeAssist"},
		{name: "unmatched path", target: "/v0/management/api-call", id: "agy-elitman", method: http.MethodPost, url: "https://cloudcode-pa.googleapis.com/v1internal:fetchAvailableModels"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec, _ := agyPoolAPICall(t, router, tc.target, indexes[tc.id], tc.method, tc.url)
			if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "auth token") {
				t.Fatalf("api-call = %d %s, want the ordinary $TOKEN$ resolution failure", rec.Code, rec.Body.String())
			}
		})
	}
	if seen := stub.seen(); len(seen) != 0 {
		t.Fatalf("sidecar was called for a passthrough api-call: %v", seen)
	}
}
