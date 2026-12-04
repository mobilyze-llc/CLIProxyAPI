package management

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/MoeForge/moego/json"
	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/auth/antigravity"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
)

type countingAntigravityOAuthService struct {
	stubAntigravityProjectOAuthService
	authURLs, exchanges atomic.Int32
}

func (s *countingAntigravityOAuthService) BuildAuthURL(state, redirectURI string) string {
	s.authURLs.Add(1)
	return s.stubAntigravityProjectOAuthService.BuildAuthURL(state, redirectURI)
}

func (s *countingAntigravityOAuthService) ExchangeCodeForTokens(ctx context.Context, code, redirectURI string) (*antigravity.TokenResponse, error) {
	s.exchanges.Add(1)
	return s.stubAntigravityProjectOAuthService.ExchangeCodeForTokens(ctx, code, redirectURI)
}

func agyPoolOAuthRouter(t *testing.T, disabled bool) (*Handler, *gin.Engine, *countingAntigravityOAuthService, string) {
	t.Helper()
	gin.SetMode(gin.TestMode)
	service := &countingAntigravityOAuthService{stubAntigravityProjectOAuthService: stubAntigravityProjectOAuthService{
		email:     "ag@example.com",
		projectID: "ag-project",
	}}
	original := newAntigravityOAuthService
	newAntigravityOAuthService = func(*config.Config) antigravityOAuthService { return service }
	t.Cleanup(func() { newAntigravityOAuthService = original })

	authDir := t.TempDir()
	cfg := &config.Config{AuthDir: authDir, AgyPool: config.AgyPoolConfig{DisableAntigravityOAuth: disabled}}
	h := NewHandlerWithoutConfigFilePath(cfg, coreauth.NewManager(nil, nil, nil))
	router := gin.New()
	router.POST("/v8/management/oauth/auth-url", h.StartOAuthV8)
	router.GET("/v0/management/antigravity-auth-url", h.RequestAntigravityToken)
	router.POST("/v0/management/oauth-callback", h.PostOAuthCallback)
	router.GET("/status", h.GetAuthStatus)
	return h, router, service, authDir
}

func startAntigravityOAuth(t *testing.T, router *gin.Engine) string {
	t.Helper()
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v8/management/oauth/auth-url", strings.NewReader(`{"provider":"antigravity"}`))
	req.Header.Set("Content-Type", "application/json")
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("start status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var resp struct {
		State string `json:"state"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil || resp.State == "" {
		t.Fatalf("start response %s: %v", rec.Body.String(), err)
	}
	t.Cleanup(func() { CancelOAuthSession(resp.State) })
	return resp.State
}

func disableAntigravityOAuth(h *Handler, authDir string) {
	h.SetConfig(&config.Config{AuthDir: authDir, AgyPool: config.AgyPoolConfig{DisableAntigravityOAuth: true}})
}

func TestAntigravityOAuthStartIsRefusedWhenDisabled(t *testing.T) {
	_, router, service, _ := agyPoolOAuthRouter(t, true)
	for _, req := range []*http.Request{
		httptest.NewRequest(http.MethodPost, "/v8/management/oauth/auth-url", strings.NewReader(`{"provider":"antigravity"}`)),
		httptest.NewRequest(http.MethodGet, "/v0/management/antigravity-auth-url", nil),
	} {
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden || !strings.Contains(rec.Body.String(), "disable-antigravity-oauth") {
			t.Fatalf("%s %s = %d %s, want 403", req.Method, req.URL.Path, rec.Code, rec.Body.String())
		}
	}
	if service.authURLs.Load() != 0 || service.exchanges.Load() != 0 {
		t.Fatalf("OAuth service used: %d auth URLs, %d exchanges", service.authURLs.Load(), service.exchanges.Load())
	}
}

func TestAntigravityOAuthCallbackIsRefusedWhenDisabledMidSession(t *testing.T) {
	h, router, service, authDir := agyPoolOAuthRouter(t, false)
	state := startAntigravityOAuth(t, router)
	disableAntigravityOAuth(h, authDir)

	rec := httptest.NewRecorder()
	body := `{"provider":"antigravity","state":"` + state + `","code":"ag-code"}`
	req := httptest.NewRequest(http.MethodPost, "/v0/management/oauth-callback", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("callback = %d %s, want 403", rec.Code, rec.Body.String())
	}
	status := waitForOAuthStatus(t, router, state)
	if status.Status != "error" || !strings.Contains(status.Error, "disable-antigravity-oauth") {
		t.Fatalf("status = %#v, want the disable error", status)
	}
	if service.exchanges.Load() != 0 {
		t.Fatalf("exchanged %d codes", service.exchanges.Load())
	}
}

func TestAntigravityOAuthCodeExchangeIsSkippedWhenDisabledMidSession(t *testing.T) {
	h, router, service, authDir := agyPoolOAuthRouter(t, false)
	state := startAntigravityOAuth(t, router)
	disableAntigravityOAuth(h, authDir)

	if _, err := WriteOAuthCallbackFileForPendingSession(authDir, "antigravity", state, "ag-code", ""); err != nil {
		t.Fatal(err)
	}
	status := waitForOAuthStatus(t, router, state)
	if status.Status != "error" || !strings.Contains(status.Error, "disable-antigravity-oauth") {
		t.Fatalf("status = %#v, want the disable error", status)
	}
	if service.exchanges.Load() != 0 {
		t.Fatalf("exchanged %d codes", service.exchanges.Load())
	}
	if registered := h.authManager.List(); len(registered) != 0 {
		t.Fatalf("registered %d auths", len(registered))
	}
}
