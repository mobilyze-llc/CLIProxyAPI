package auth

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"testing"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
)

type agyPoolListStore struct{ auths []*Auth }

func (s *agyPoolListStore) List(context.Context) ([]*Auth, error) {
	out := make([]*Auth, 0, len(s.auths))
	for _, auth := range s.auths {
		out = append(out, auth.Clone())
	}
	return out, nil
}

func (*agyPoolListStore) Save(_ context.Context, auth *Auth) (string, error) { return auth.ID, nil }

func (*agyPoolListStore) Delete(context.Context, string) error { return nil }

func agyPoolConfig(disabled bool) *internalconfig.Config {
	return &internalconfig.Config{AgyPool: internalconfig.AgyPoolConfig{DisableAntigravityOAuth: disabled}}
}

func agyPoolTestAuth(id, provider string) *Auth {
	return &Auth{ID: id, Provider: provider, Status: StatusActive, Metadata: map[string]any{"email": id + "@example.com"}}
}

func sortedIDs(m *Manager) []string {
	var ids []string
	for _, auth := range m.List() {
		ids = append(ids, auth.ID)
	}
	sort.Strings(ids)
	return ids
}

func TestManagerRefusesAntigravityRegisterWhenOAuthDisabled(t *testing.T) {
	m := NewManager(nil, nil, nil)
	m.SetConfig(agyPoolConfig(true))
	if _, err := m.Register(context.Background(), agyPoolTestAuth("ag", " Antigravity ")); !errors.Is(err, ErrAntigravityOAuthDisabled) {
		t.Fatalf("Register(antigravity) error = %v, want ErrAntigravityOAuthDisabled", err)
	}
	for _, provider := range []string{"agy-pool", "gemini"} {
		if _, err := m.Register(context.Background(), agyPoolTestAuth(provider, provider)); err != nil {
			t.Fatalf("Register(%s) error = %v", provider, err)
		}
	}
	if ids := sortedIDs(m); fmt.Sprint(ids) != "[agy-pool gemini]" {
		t.Fatalf("admitted = %v", ids)
	}
}

func TestManagerRefusesAntigravityUpdateWhenOAuthDisabled(t *testing.T) {
	m := NewManager(nil, nil, nil)
	m.SetConfig(agyPoolConfig(false))
	if _, err := m.Register(context.Background(), agyPoolTestAuth("ag", "antigravity")); err != nil {
		t.Fatal(err)
	}
	m.SetConfig(agyPoolConfig(true))
	if _, err := m.Update(context.Background(), agyPoolTestAuth("ag", "antigravity")); !errors.Is(err, ErrAntigravityOAuthDisabled) {
		t.Fatalf("Update(antigravity) error = %v, want ErrAntigravityOAuthDisabled", err)
	}
	if ids := m.RefusedAuthIDs(); fmt.Sprint(ids) != "[ag]" {
		t.Fatalf("RefusedAuthIDs = %v, want [ag]", ids)
	}
	m.SetConfig(agyPoolConfig(false))
	if ids := m.RefusedAuthIDs(); ids != nil {
		t.Fatalf("RefusedAuthIDs with OAuth enabled = %v, want nil", ids)
	}
	if _, err := m.Update(context.Background(), agyPoolTestAuth("ag", "antigravity")); err != nil {
		t.Fatalf("Update(antigravity) with OAuth enabled error = %v", err)
	}
}

func TestManagerLoadSkipsAntigravityWhenOAuthDisabled(t *testing.T) {
	store := &agyPoolListStore{auths: []*Auth{agyPoolTestAuth("ag", "antigravity"), agyPoolTestAuth("pool", "agy-pool")}}
	m := NewManager(store, nil, nil)
	m.SetConfig(agyPoolConfig(true))
	if err := m.Load(context.Background()); err != nil {
		t.Fatal(err)
	}
	if ids := sortedIDs(m); fmt.Sprint(ids) != "[pool]" {
		t.Fatalf("loaded = %v, want [pool]", ids)
	}
	m.SetConfig(agyPoolConfig(false))
	if err := m.Load(context.Background()); err != nil {
		t.Fatal(err)
	}
	if ids := sortedIDs(m); fmt.Sprint(ids) != "[ag pool]" {
		t.Fatalf("loaded with OAuth enabled = %v, want [ag pool]", ids)
	}
}

func TestManagerConcurrentRegisterCannotOutliveOAuthDisable(t *testing.T) {
	for round := 0; round < 50; round++ {
		m := NewManager(nil, nil, nil)
		m.SetConfig(agyPoolConfig(false))
		var wg sync.WaitGroup
		start := make(chan struct{})
		for i := 0; i < 8; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				<-start
				_, err := m.Register(context.Background(), agyPoolTestAuth(fmt.Sprintf("ag-%d", i), "antigravity"))
				if err != nil && !errors.Is(err, ErrAntigravityOAuthDisabled) {
					t.Errorf("Register error = %v", err)
				}
			}(i)
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			m.SetConfig(agyPoolConfig(true))
			for _, id := range m.RefusedAuthIDs() {
				m.Remove(context.Background(), id)
			}
		}()
		close(start)
		wg.Wait()
		if ids := sortedIDs(m); len(ids) != 0 {
			t.Fatalf("round %d: antigravity auths survived the disable: %v", round, ids)
		}
	}
}
