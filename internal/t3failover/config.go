package t3failover

import (
	"errors"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/MoeForge/moego/json"
)

type Config struct {
	HealthAddr    string
	PoolURL       string
	StateDir      string
	Hosts         []Host
	ModelFamilies map[string]string
}

type Host struct {
	Name, BaseURL, TokenFile string
	Accounts                 []Account
	token                    string
}

type Account struct{ InstanceID, Email string }

func privateFile(path string) ([]byte, error) {
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm() != 0600 {
		return nil, errors.New("expected private regular file with mode 0600")
	}
	return os.ReadFile(path)
}

func validURL(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || strings.HasSuffix(u.Host, ":") {
		return false
	}
	if u.Port() != "" {
		port, errPort := strconv.ParseUint(u.Port(), 10, 16)
		return errPort == nil && port > 0
	}
	return true
}

func normalize(email string) string { return strings.ToLower(strings.TrimSpace(email)) }

func LoadConfig(path string) (Config, error) {
	var c Config
	data, err := privateFile(path)
	if err != nil {
		return c, errors.New("config must be a readable 0600 regular file")
	}
	if json.Unmarshal(data, &c) != nil {
		return Config{}, errors.New("invalid config JSON")
	}
	host, port, errAddr := net.SplitHostPort(c.HealthAddr)
	_, errPort := strconv.ParseUint(port, 10, 16)
	if errAddr != nil || errPort != nil || !net.ParseIP(host).IsLoopback() {
		return Config{}, errors.New("healthAddr must use a loopback IP and port")
	}
	if !validURL(c.PoolURL) || c.StateDir == "" || len(c.Hosts) == 0 {
		return Config{}, errors.New("invalid poolUrl, stateDir or hosts")
	}
	for _, family := range c.ModelFamilies {
		if family != "gemini" && family != "3p" {
			return Config{}, errors.New("invalid model family")
		}
	}
	resolve := func(p string) string {
		if filepath.IsAbs(p) {
			return p
		}
		return filepath.Join(filepath.Dir(path), p)
	}
	c.StateDir = resolve(c.StateDir)
	c.PoolURL = strings.TrimRight(c.PoolURL, "/")
	names := map[string]bool{}
	for i := range c.Hosts {
		h := &c.Hosts[i]
		h.Name = strings.TrimSpace(h.Name)
		if h.Name == "" || strings.ContainsAny(h.Name, "@/:") || names[h.Name] || !validURL(h.BaseURL) || len(h.Accounts) == 0 {
			return Config{}, errors.New("invalid or duplicate host")
		}
		names[h.Name] = true
		h.BaseURL = strings.TrimRight(h.BaseURL, "/")
		h.TokenFile = resolve(h.TokenFile)
		raw, errToken := privateFile(h.TokenFile)
		h.token = strings.TrimSpace(string(raw))
		if errToken != nil || h.token == "" || strings.ContainsAny(h.token, "\r\n") {
			return Config{}, errors.New("token must be a nonempty 0600 regular file")
		}
		ids, emails := map[string]bool{}, map[string]bool{}
		for j := range h.Accounts {
			a := &h.Accounts[j]
			a.Email = normalize(a.Email)
			if strings.TrimSpace(a.InstanceID) == "" || a.Email == "" || ids[a.InstanceID] || emails[a.Email] {
				return Config{}, errors.New("invalid or duplicate account")
			}
			ids[a.InstanceID], emails[a.Email] = true, true
		}
	}
	return c, nil
}
