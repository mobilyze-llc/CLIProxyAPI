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

type agyPoolSidecarStub struct {
	mu       sync.Mutex
	accounts []string
	replies  map[string]func(http.ResponseWriter)
}

func (s *agyPoolSidecarStub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	account := r.Header.Get("X-Agy-Account")
	s.mu.Lock()
	s.accounts = append(s.accounts, account)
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
		"elitman@example.com": agyPoolReply(http.StatusOK, agyPoolElitmanUsage),
		"helium@example.com":  agyPoolReply(http.StatusOK, `{"groups":[]}`),
		"broken@example.com":  agyPoolReply(http.StatusBadGateway, `{"error":{"code":502,"message":"agy usage exited with 1"}}`),
		"garbled@example.com": agyPoolReply(http.StatusOK, `{"groups":`),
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
		name       string
		baseURL    string
		target     string
		wantQuota  bool
		wantPlugin bool
	}{
		{name: "v8 configured", baseURL: baseURL, target: "/v8/management/credentials", wantQuota: true, wantPlugin: true},
		{name: "v0 configured", baseURL: baseURL, target: "/v0/management/auth-files", wantQuota: true},
		{name: "v8 unconfigured", target: "/v8/management/credentials"},
		{name: "v0 unconfigured", target: "/v0/management/auth-files"},
		{name: "v8 non-http base URL", baseURL: "unix:///tmp/agy.sock", target: "/v8/management/credentials"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			router, _ := newAgyPoolQuotaRouter(t, tc.baseURL)
			entry := agyPoolListEntry(t, router, tc.target, "agy-elitman")
			if got := entry["supports_quota"] == true; got != tc.wantQuota {
				t.Fatalf("supports_quota = %v, want %v: %v", entry["supports_quota"], tc.wantQuota, entry)
			}
			if tc.wantQuota && entry["quota_provider"] != "agy-pool" {
				t.Fatalf("quota_provider = %v, want agy-pool", entry["quota_provider"])
			}
			if got := entry["quota_plugin_id"] == "agy-pool"; got != tc.wantPlugin {
				t.Fatalf("quota_plugin_id = %v, want agy-pool %v", entry["quota_plugin_id"], tc.wantPlugin)
			}
			if other := agyPoolListEntry(t, router, tc.target, "codex-other"); other["supports_quota"] != nil {
				t.Fatalf("codex credential supports_quota = %v, want absent", other["supports_quota"])
			}
		})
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
