package auth

import (
	"errors"
	"strings"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
)

// ErrAntigravityOAuthDisabled reports an antigravity auth refused by agy-pool.disable-antigravity-oauth.
var ErrAntigravityOAuthDisabled = errors.New("antigravity OAuth is disabled by agy-pool.disable-antigravity-oauth")

func (m *Manager) refusesAuth(auth *Auth) bool {
	cfg, _ := m.runtimeConfig.Load().(*internalconfig.Config)
	return cfg != nil && cfg.AgyPool.DisableAntigravityOAuth && auth != nil &&
		strings.EqualFold(strings.TrimSpace(auth.Provider), "antigravity")
}

// RefusedAuthIDs lists admitted auths that the current config refuses.
func (m *Manager) RefusedAuthIDs() []string {
	var ids []string
	for _, auth := range m.List() {
		if m.refusesAuth(auth) {
			ids = append(ids, auth.ID)
		}
	}
	return ids
}
