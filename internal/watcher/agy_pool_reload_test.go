package watcher

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"gopkg.in/yaml.v3"
)

func TestReloadConfigRedispatchesAntigravityAuthWhenOAuthIsReenabled(t *testing.T) {
	tmpDir := t.TempDir()
	authDir := filepath.Join(tmpDir, "auth")
	if err := os.MkdirAll(authDir, 0o755); err != nil {
		t.Fatal(err)
	}
	authFile := `{"type":"antigravity","email":"a@example.com","access_token":"token","refresh_token":"refresh"}`
	if err := os.WriteFile(filepath.Join(authDir, "antigravity.json"), []byte(authFile), 0o600); err != nil {
		t.Fatal(err)
	}
	newConfig := func(disabled bool) *config.Config {
		return &config.Config{
			AuthDir:            authDir,
			CredentialInFlight: config.DefaultCredentialInFlightConfig(),
			AgyPool:            config.AgyPoolConfig{DisableAntigravityOAuth: disabled},
		}
	}
	configPath := filepath.Join(tmpDir, "config.yaml")
	data, errMarshal := yaml.Marshal(newConfig(false))
	if errMarshal != nil {
		t.Fatal(errMarshal)
	}
	if err := os.WriteFile(configPath, data, 0o600); err != nil {
		t.Fatal(err)
	}

	queue := make(chan AuthUpdate, 8)
	w := &Watcher{configPath: configPath, authDir: authDir, lastAuthHashes: make(map[string]string)}
	w.SetConfig(newConfig(true))
	w.SetAuthUpdateQueue(queue)
	defer w.stopDispatch()

	nextUpdate := func(stage string) AuthUpdate {
		t.Helper()
		select {
		case update := <-queue:
			if update.Auth == nil || update.Auth.Provider != "antigravity" {
				t.Fatalf("%s: unexpected auth update %+v", stage, update)
			}
			return update
		case <-time.After(2 * time.Second):
			t.Fatalf("%s: timed out waiting for auth update", stage)
		}
		return AuthUpdate{}
	}

	w.refreshAuthState(false)
	initial := nextUpdate("initial load")

	if !w.reloadConfig() {
		t.Fatal("reloadConfig failed")
	}
	reloaded := nextUpdate("disable-antigravity-oauth true -> false")
	if reloaded.ID != initial.ID || reloaded.Action != AuthUpdateActionModify {
		t.Fatalf("reloaded update = %s %q, want modify %q", reloaded.Action, reloaded.ID, initial.ID)
	}
}

func TestAntigravityOAuthReenabledOnlyOnTrueToFalse(t *testing.T) {
	cfg := func(disabled bool) *config.Config {
		return &config.Config{AgyPool: config.AgyPoolConfig{DisableAntigravityOAuth: disabled}}
	}
	for _, tc := range []struct {
		name     string
		old, new *config.Config
		want     bool
	}{
		{"true to false", cfg(true), cfg(false), true},
		{"false to true", cfg(false), cfg(true), false},
		{"unchanged true", cfg(true), cfg(true), false},
		{"unchanged false", cfg(false), cfg(false), false},
		{"no old config", nil, cfg(false), false},
	} {
		if got := antigravityOAuthReenabled(tc.old, tc.new); got != tc.want {
			t.Errorf("%s: antigravityOAuthReenabled = %t, want %t", tc.name, got, tc.want)
		}
	}
}
