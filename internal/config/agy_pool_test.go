package config

import (
	"os"
	"path/filepath"
	"testing"

	"gopkg.in/yaml.v3"
)

func TestAgyPoolConfigLoadsFromLegacyAndV8Layouts(t *testing.T) {
	want := AgyPoolConfig{BaseURL: "http://127.0.0.1:8321", DisableAntigravityOAuth: true}
	for name, raw := range map[string]string{
		"legacy": "agy-pool:\n  base-url: http://127.0.0.1:8321\n  disable-antigravity-oauth: true\n",
		"v8":     "config-version: 8\nupstream:\n  agy-pool:\n    base-url: http://127.0.0.1:8321\n    disable-antigravity-oauth: true\n",
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.yaml")
			if err := os.WriteFile(path, []byte(raw), 0o600); err != nil {
				t.Fatal(err)
			}
			cfg, err := LoadConfig(path)
			if err != nil {
				t.Fatal(err)
			}
			if cfg.AgyPool != want {
				t.Fatalf("AgyPool = %+v, want %+v", cfg.AgyPool, want)
			}
		})
	}
}

func TestAgyPoolConfigDefaultsOff(t *testing.T) {
	cfg, err := ParseConfigBytes([]byte("port: 8317\n"))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.AgyPool != (AgyPoolConfig{}) {
		t.Fatalf("AgyPool = %+v, want zero", cfg.AgyPool)
	}
}

func TestAgyPoolConfigMigratesToV8Upstream(t *testing.T) {
	raw := []byte("port: 8317\nagy-pool:\n  base-url: http://127.0.0.1:8321\n  disable-antigravity-oauth: true\n")
	before, err := ParseConfigBytes(raw)
	if err != nil {
		t.Fatal(err)
	}
	migrated, _, err := NormalizeConfigLayout(raw, true)
	if err != nil {
		t.Fatal(err)
	}
	if err = ValidateV8Config(migrated); err != nil {
		t.Fatal(err)
	}
	var doc yaml.Node
	if err = yaml.Unmarshal(migrated, &doc); err != nil {
		t.Fatal(err)
	}
	if yamlPath(doc.Content[0], "agy-pool") != nil {
		t.Fatalf("legacy agy-pool key survived migration:\n%s", migrated)
	}
	if node := yamlPath(doc.Content[0], "upstream.agy-pool.disable-antigravity-oauth"); node == nil || node.Value != "true" {
		t.Fatalf("upstream.agy-pool.disable-antigravity-oauth missing:\n%s", migrated)
	}
	after, err := ParseConfigBytes(migrated)
	if err != nil {
		t.Fatal(err)
	}
	if after.AgyPool != before.AgyPool {
		t.Fatalf("migrated AgyPool = %+v, want %+v", after.AgyPool, before.AgyPool)
	}
}
