package config

// AgyPoolConfig routes agy-pool auths to the local agy ACP sidecar.
type AgyPoolConfig struct {
	// BaseURL is the sidecar's loopback URL, such as http://127.0.0.1:8321.
	BaseURL string `yaml:"base-url,omitempty" json:"base-url,omitempty"`

	// DisableAntigravityOAuth keeps antigravity OAuth auths out of the auth manager,
	// so the proxy makes no Antigravity OAuth or Cloud Code calls.
	DisableAntigravityOAuth bool `yaml:"disable-antigravity-oauth,omitempty" json:"disable-antigravity-oauth,omitempty"`
}
