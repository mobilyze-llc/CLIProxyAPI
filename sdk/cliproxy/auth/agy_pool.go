package auth

import (
	"errors"
	"strings"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
)

// ErrAntigravityOAuthDisabled reports an antigravity auth refused by agy-pool.disable-antigravity-oauth.
var ErrAntigravityOAuthDisabled = errors.New("antigravity OAuth is disabled by agy-pool.disable-antigravity-oauth")

func (m *Manager) antigravityOAuthDisabled() bool {
	cfg, _ := m.runtimeConfig.Load().(*internalconfig.Config)
	return cfg != nil && cfg.AgyPool.DisableAntigravityOAuth
}

func isAntigravityProviderAuth(auth *Auth) bool {
	return auth != nil && strings.EqualFold(strings.TrimSpace(auth.Provider), "antigravity")
}

func (m *Manager) refusesAuth(auth *Auth) bool {
	return isAntigravityProviderAuth(auth) && m.antigravityOAuthDisabled()
}

// RefusedAuthIDs lists admitted auths that the current config refuses.
func (m *Manager) RefusedAuthIDs() []string {
	if !m.antigravityOAuthDisabled() {
		return nil
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	var ids []string
	for id, auth := range m.auths {
		if isAntigravityProviderAuth(auth) {
			ids = append(ids, id)
		}
	}
	return ids
}
