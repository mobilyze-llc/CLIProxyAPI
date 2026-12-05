package management

import (
	"context"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"strings"

	"github.com/MoeForge/moego/json"
	"github.com/MoeForge/moego/ojson"
	"github.com/gin-gonic/gin"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginapi"
	log "github.com/sirupsen/logrus"
)

const agyPoolProvider = "agy-pool"

var agyPoolHTTPClient = &http.Client{
	Transport: &http.Transport{
		Proxy: nil,
	},
}

func (h *Handler) agyPoolBaseURL() string {
	h.mu.Lock()
	var baseURL string
	if h.cfg != nil {
		baseURL = h.cfg.AgyPool.BaseURL
	}
	h.mu.Unlock()
	baseURL = strings.TrimRight(strings.TrimSpace(baseURL), "/")
	parsed, errParse := url.Parse(baseURL)
	if baseURL == "" || errParse != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return ""
	}
	return baseURL
}

func (h *Handler) withAgyPoolQuota(pluginIDs map[string]string) map[string]string {
	if h.agyPoolBaseURL() == "" {
		return pluginIDs
	}
	out := make(map[string]string, len(pluginIDs)+1)
	maps.Copy(out, pluginIDs)
	out[agyPoolProvider] = agyPoolProvider
	return out
}

func isAgyPoolAuth(auth *coreauth.Auth) bool {
	return auth != nil && strings.EqualFold(strings.TrimSpace(auth.Provider), agyPoolProvider)
}

func (h *Handler) fetchAgyPoolQuota(c *gin.Context, auth *coreauth.Auth) {
	if !isAgyPoolAuth(auth) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "credential is not an agy-pool credential"})
		return
	}
	baseURL := h.agyPoolBaseURL()
	if baseURL == "" {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "agy-pool.base-url must be an http URL"})
		return
	}
	email, _ := auth.Metadata["email"].(string)
	email = strings.TrimSpace(email)
	if email == "" {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "agy-pool auth has no email"})
		return
	}
	groups, errFetch := readAgyPoolUsage(c.Request.Context(), baseURL, email)
	if errFetch != nil {
		log.WithError(errFetch).Warnf("failed to fetch agy-pool quota for credential %s", auth.Index)
		c.JSON(http.StatusBadGateway, gin.H{"error": fmt.Sprintf("failed to fetch quota: %v", errFetch)})
		return
	}
	c.JSON(http.StatusOK, gin.H{"groups": groups})
}

func readAgyPoolUsage(ctx context.Context, baseURL, email string) ([]pluginapi.QuotaGroup, error) {
	req, errReq := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/usage", nil)
	if errReq != nil {
		return nil, fmt.Errorf("build agy-pool usage request: %w", errReq)
	}
	req.Header.Set("X-Agy-Account", email)
	resp, errDo := agyPoolHTTPClient.Do(req)
	if errDo != nil {
		return nil, fmt.Errorf("agy-pool usage request failed: %w", errDo)
	}
	defer func() {
		if errClose := resp.Body.Close(); errClose != nil {
			log.Errorf("agy-pool usage response body close error: %v", errClose)
		}
	}()
	body, errRead := io.ReadAll(resp.Body)
	if errRead != nil {
		return nil, fmt.Errorf("read agy-pool usage response: %w", errRead)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		message := ojson.GetBytes(body, "error.message").String()
		if message == "" {
			message = strings.TrimSpace(string(body))
		}
		return nil, fmt.Errorf("agy-pool usage returned status %d: %s", resp.StatusCode, message)
	}
	var usage pluginapi.QuotaFetchResponse
	if errJSON := json.Unmarshal(body, &usage); errJSON != nil {
		return nil, fmt.Errorf("decode agy-pool usage response: %w", errJSON)
	}
	if usage.Groups == nil {
		return []pluginapi.QuotaGroup{}, nil
	}
	return usage.Groups, nil
}
