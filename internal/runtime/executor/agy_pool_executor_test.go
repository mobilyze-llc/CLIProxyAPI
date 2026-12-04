package executor

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

const agyPoolOKBody = `{"candidates":[{"content":{"role":"model","parts":[{"text":"ok"}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":1,"candidatesTokenCount":1,"totalTokenCount":2}}`

func agyPoolRequest() (cliproxyexecutor.Request, cliproxyexecutor.Options) {
	return cliproxyexecutor.Request{
		Model:   "gemini-4-neon-high",
		Payload: []byte(`{"contents":[{"role":"user","parts":[{"text":"hi"}]}]}`),
	}, cliproxyexecutor.Options{
		SourceFormat:   sdktranslator.FormatGemini,
		ResponseFormat: sdktranslator.FormatGemini,
	}
}

func agyPoolAuth(id, email string) *cliproxyauth.Auth {
	metadata := map[string]any{"type": "agy-pool"}
	if email != "" {
		metadata["email"] = email
	}
	return &cliproxyauth.Auth{ID: id, Provider: "agy-pool", Status: cliproxyauth.StatusActive, Metadata: metadata}
}

type scopedStatus interface {
	StatusCode() int
	IsRequestScoped() bool
	IsCredentialScoped() bool
}

func requireScopedStatus(t *testing.T, err error, code int, requestScoped, credentialScoped bool) {
	t.Helper()
	var status scopedStatus
	if !errors.As(err, &status) {
		t.Fatalf("error %v carries no status", err)
	}
	if status.StatusCode() != code || status.IsRequestScoped() != requestScoped || status.IsCredentialScoped() != credentialScoped {
		t.Fatalf("status = %d request=%t credential=%t, want %d request=%t credential=%t",
			status.StatusCode(), status.IsRequestScoped(), status.IsCredentialScoped(), code, requestScoped, credentialScoped)
	}
}

func TestAgyPoolExecutorSendsAccountHeaderDirectly(t *testing.T) {
	var account, apiKey, path string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		account, apiKey, path = r.Header.Get("X-Agy-Account"), r.Header.Get("X-Goog-Api-Key"), r.URL.Path
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(agyPoolOKBody))
	}))
	defer server.Close()

	cfg := &config.Config{AgyPool: config.AgyPoolConfig{BaseURL: server.URL + "/"}}
	cfg.ProxyURL = "http://127.0.0.1:1"
	auth := agyPoolAuth("agy-elitman", "elitman@example.com")
	auth.Attributes = map[string]string{"api_key": "stale"}
	req, opts := agyPoolRequest()
	if _, err := NewAgyPoolExecutor(cfg).Execute(context.Background(), auth, req, opts); err != nil {
		t.Fatalf("Execute() error = %v", err)
	}
	if account != "elitman@example.com" {
		t.Fatalf("X-Agy-Account = %q", account)
	}
	if apiKey != "" {
		t.Fatalf("X-Goog-Api-Key = %q, want none", apiKey)
	}
	if path != "/v1beta/models/gemini-4-neon-high:generateContent" {
		t.Fatalf("path = %q", path)
	}
	if auth.Attributes["api_key"] != "stale" || auth.ProxyURL != "" {
		t.Fatalf("Execute mutated the caller's auth: %+v", auth)
	}
}

func TestAgyPoolExecutorPassesImageRepliesThrough(t *testing.T) {
	for name, body := range map[string]string{
		"inlineData":   `{"candidates":[{"content":{"role":"model","parts":[{"inlineData":{"mimeType":"image/png","data":"iVBORw0KGgo="}}]},"index":0,"finishReason":"STOP"}],"modelVersion":"gemini-nano-banana-2.1"}`,
		"IMAGE_SAFETY": `{"candidates":[{"content":{"role":"model","parts":[]},"index":0,"finishReason":"IMAGE_SAFETY"}],"modelVersion":"gemini-nano-banana-2.1"}`,
	} {
		t.Run(name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(body))
			}))
			defer server.Close()

			req, opts := agyPoolRequest()
			req.Model = "gemini-nano-banana-2.1"
			exec := NewAgyPoolExecutor(&config.Config{AgyPool: config.AgyPoolConfig{BaseURL: server.URL}})
			resp, err := exec.Execute(context.Background(), agyPoolAuth("agy", "elitman@example.com"), req, opts)
			if err != nil {
				t.Fatalf("Execute() error = %v", err)
			}
			if !strings.Contains(string(resp.Payload), name) {
				t.Fatalf("payload = %s, want %s", resp.Payload, name)
			}
		})
	}
}

func TestAgyPoolExecutorRejectsBadBaseURLForTheRequest(t *testing.T) {
	for _, baseURL := range []string{"", "   ", "127.0.0.1:8321", "ftp://127.0.0.1:8321", "http://"} {
		t.Run(baseURL, func(t *testing.T) {
			exec := NewAgyPoolExecutor(&config.Config{AgyPool: config.AgyPoolConfig{BaseURL: baseURL}})
			req, opts := agyPoolRequest()
			_, err := exec.Execute(context.Background(), agyPoolAuth("agy", "elitman@example.com"), req, opts)
			requireScopedStatus(t, err, http.StatusServiceUnavailable, true, false)
			_, err = exec.ExecuteStream(context.Background(), agyPoolAuth("agy", "elitman@example.com"), req, opts)
			requireScopedStatus(t, err, http.StatusServiceUnavailable, true, false)
		})
	}
	req, opts := agyPoolRequest()
	_, err := NewAgyPoolExecutor(nil).Execute(context.Background(), agyPoolAuth("agy", "elitman@example.com"), req, opts)
	requireScopedStatus(t, err, http.StatusServiceUnavailable, true, false)
}

func TestAgyPoolExecutorRejectsAuthWithoutEmailForTheCredential(t *testing.T) {
	exec := NewAgyPoolExecutor(&config.Config{AgyPool: config.AgyPoolConfig{BaseURL: "http://127.0.0.1:8321"}})
	req, opts := agyPoolRequest()
	for _, auth := range []*cliproxyauth.Auth{agyPoolAuth("agy", ""), agyPoolAuth("agy", "  ")} {
		_, err := exec.Execute(context.Background(), auth, req, opts)
		requireScopedStatus(t, err, http.StatusServiceUnavailable, false, true)
	}
}

func TestAgyPoolExecutorUnsupportedOperations(t *testing.T) {
	exec := NewAgyPoolExecutor(&config.Config{})
	auth := agyPoolAuth("agy", "elitman@example.com")
	refreshed, err := exec.Refresh(context.Background(), auth)
	if err != nil || refreshed != auth {
		t.Fatalf("Refresh() = %p, %v; want the same auth", refreshed, err)
	}
	req, opts := agyPoolRequest()
	if _, err = exec.CountTokens(context.Background(), auth, req, opts); err == nil {
		t.Fatal("CountTokens() returned no error")
	}
	requireScopedStatus(t, err, http.StatusNotImplemented, false, false)
	httpReq, _ := http.NewRequest(http.MethodGet, "http://127.0.0.1/", nil)
	if _, err = exec.HttpRequest(context.Background(), auth, httpReq); err == nil {
		t.Fatal("HttpRequest() returned no error")
	}
	requireScopedStatus(t, err, http.StatusNotImplemented, false, false)
	if exec.Identifier() != "agy-pool" {
		t.Fatalf("Identifier() = %q", exec.Identifier())
	}
	if format := exec.RequestToFormat(req, opts); format != sdktranslator.FormatGemini {
		t.Fatalf("RequestToFormat() = %q", format)
	}
}

func TestAgyPoolManagerFailsOverByPriority(t *testing.T) {
	for _, tc := range []struct {
		name          string
		primaryStatus int
		wantAccounts  []string
		wantErr       bool
	}{
		{"429 moves to the next account", http.StatusTooManyRequests, []string{"elitman@example.com", "helium@example.com"}, false},
		{"503 moves to the next account", http.StatusServiceUnavailable, []string{"elitman@example.com", "helium@example.com"}, false},
		{"422 stops", http.StatusUnprocessableEntity, []string{"elitman@example.com"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var mu sync.Mutex
			var accounts []string
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				account := r.Header.Get("X-Agy-Account")
				mu.Lock()
				accounts = append(accounts, account)
				mu.Unlock()
				w.Header().Set("Content-Type", "application/json")
				if account == "elitman@example.com" {
					w.WriteHeader(tc.primaryStatus)
					_, _ = w.Write([]byte(`{"error":{"message":"primary failed"}}`))
					return
				}
				_, _ = w.Write([]byte(agyPoolOKBody))
			}))
			defer server.Close()

			cfg := &config.Config{AgyPool: config.AgyPoolConfig{BaseURL: server.URL}}
			manager := cliproxyauth.NewManager(nil, nil, nil)
			manager.SetConfig(cfg)
			manager.RegisterExecutor(NewAgyPoolExecutor(cfg))
			primary := agyPoolAuth(t.Name()+"-elitman", "elitman@example.com")
			primary.Attributes = map[string]string{"priority": "1"}
			secondary := agyPoolAuth(t.Name()+"-helium", "helium@example.com")
			secondary.Attributes = map[string]string{"priority": "0"}
			for _, auth := range []*cliproxyauth.Auth{secondary, primary} {
				if _, err := manager.Register(context.Background(), auth); err != nil {
					t.Fatalf("Register(%s) error = %v", auth.ID, err)
				}
				registry.GetGlobalRegistry().RegisterClient(auth.ID, auth.Provider, registry.GetAgyPoolModels())
				id := auth.ID
				t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(id) })
			}

			req, opts := agyPoolRequest()
			resp, err := manager.Execute(context.Background(), []string{"agy-pool"}, req, opts)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("Execute() succeeded with %s", resp.Payload)
				}
				requireStatus(t, err, tc.primaryStatus)
			} else if err != nil {
				t.Fatalf("Execute() error = %v", err)
			}
			mu.Lock()
			defer mu.Unlock()
			if len(accounts) != len(tc.wantAccounts) {
				t.Fatalf("accounts = %v, want %v", accounts, tc.wantAccounts)
			}
			for i := range accounts {
				if accounts[i] != tc.wantAccounts[i] {
					t.Fatalf("accounts = %v, want %v", accounts, tc.wantAccounts)
				}
			}
		})
	}
}

func requireStatus(t *testing.T, err error, code int) {
	t.Helper()
	var status interface{ StatusCode() int }
	if !errors.As(err, &status) || status.StatusCode() != code {
		t.Fatalf("error %v, want status %d", err, code)
	}
}
