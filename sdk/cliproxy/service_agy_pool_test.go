package cliproxy

import (
	"context"
	"fmt"
	"sort"
	"testing"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
)

func TestApplyManagerConfigEvictsAntigravityAuthsWhenOAuthIsDisabled(t *testing.T) {
	service := &Service{coreManager: coreauth.NewManager(nil, nil, nil)}
	apply := func(sequence uint64, disabled bool) {
		t.Helper()
		cfg := &internalconfig.Config{AgyPool: internalconfig.AgyPoolConfig{DisableAntigravityOAuth: disabled}}
		if !service.applyManagerConfig(context.Background(), configCommit{cfg: cfg, sequence: sequence}) {
			t.Fatalf("applyManagerConfig(disabled=%t) failed", disabled)
		}
	}
	admitted := func() string {
		var ids []string
		for _, auth := range service.coreManager.List() {
			ids = append(ids, auth.ID)
		}
		sort.Strings(ids)
		return fmt.Sprint(ids)
	}

	apply(1, false)
	for id, provider := range map[string]string{"ag": "antigravity", "pool": "agy-pool", "gem": "gemini"} {
		auth := &coreauth.Auth{ID: id, Provider: provider, Status: coreauth.StatusActive, Metadata: map[string]any{"email": id + "@example.com"}}
		if _, err := service.coreManager.Register(context.Background(), auth); err != nil {
			t.Fatalf("Register(%s) error = %v", id, err)
		}
	}

	apply(2, true)
	if got := admitted(); got != "[gem pool]" {
		t.Fatalf("after disable admitted = %s, want [gem pool]", got)
	}

	apply(3, false)
	auth := &coreauth.Auth{ID: "ag", Provider: "antigravity", Status: coreauth.StatusActive, Metadata: map[string]any{"email": "ag@example.com"}}
	if _, err := service.coreManager.Register(context.Background(), auth); err != nil {
		t.Fatalf("Register after re-enable error = %v", err)
	}
	if got := admitted(); got != "[ag gem pool]" {
		t.Fatalf("after re-enable admitted = %s, want [ag gem pool]", got)
	}
}
