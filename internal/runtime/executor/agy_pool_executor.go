package executor

import (
	"context"
	"net/http"
	"net/url"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

const agyPoolIdentifier = "agy-pool"

// AgyPoolExecutor sends Gemini requests for tokenless agy-pool auths to the local agy ACP sidecar.
type AgyPoolExecutor struct {
	cfg    *config.Config
	gemini *GeminiExecutor
}

// NewAgyPoolExecutor creates an executor bound to cfg.AgyPool.
func NewAgyPoolExecutor(cfg *config.Config) *AgyPoolExecutor {
	return &AgyPoolExecutor{cfg: cfg, gemini: &GeminiExecutor{cfg: cfg, identifier: agyPoolIdentifier}}
}

// Identifier returns the executor identifier.
func (e *AgyPoolExecutor) Identifier() string { return agyPoolIdentifier }

// RequestToFormat reports the upstream request format used after auth selection.
func (e *AgyPoolExecutor) RequestToFormat(cliproxyexecutor.Request, cliproxyexecutor.Options) sdktranslator.Format {
	return sdktranslator.FormatGemini
}

// Execute performs a non-streaming generateContent request through the sidecar.
func (e *AgyPoolExecutor) Execute(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (cliproxyexecutor.Response, error) {
	routed, err := e.sidecarAuth(auth)
	if err != nil {
		return cliproxyexecutor.Response{}, err
	}
	return e.gemini.Execute(ctx, routed, req, opts)
}

// ExecuteStream performs a streamGenerateContent request through the sidecar.
func (e *AgyPoolExecutor) ExecuteStream(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
	routed, err := e.sidecarAuth(auth)
	if err != nil {
		return nil, err
	}
	return e.gemini.ExecuteStream(ctx, routed, req, opts)
}

// CountTokens is not supported by the sidecar.
func (e *AgyPoolExecutor) CountTokens(context.Context, *cliproxyauth.Auth, cliproxyexecutor.Request, cliproxyexecutor.Options) (cliproxyexecutor.Response, error) {
	return cliproxyexecutor.Response{}, statusErr{code: http.StatusNotImplemented, msg: "agy-pool does not support countTokens"}
}

// HttpRequest is not supported because agy-pool auths carry no token.
func (e *AgyPoolExecutor) HttpRequest(context.Context, *cliproxyauth.Auth, *http.Request) (*http.Response, error) {
	return nil, statusErr{code: http.StatusNotImplemented, msg: "agy-pool does not support raw HTTP requests"}
}

// Refresh returns auth unchanged; the sidecar owns the agy login.
func (e *AgyPoolExecutor) Refresh(_ context.Context, auth *cliproxyauth.Auth) (*cliproxyauth.Auth, error) {
	return auth, nil
}

func (e *AgyPoolExecutor) sidecarAuth(auth *cliproxyauth.Auth) (*cliproxyauth.Auth, error) {
	var baseURL string
	if e.cfg != nil {
		baseURL = strings.TrimRight(strings.TrimSpace(e.cfg.AgyPool.BaseURL), "/")
	}
	parsed, errParse := url.Parse(baseURL)
	if baseURL == "" || errParse != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return nil, statusErr{code: http.StatusServiceUnavailable, msg: "agy-pool.base-url must be an http URL", requestScoped: true}
	}
	var email string
	if auth != nil {
		email, _ = auth.Metadata["email"].(string)
		email = strings.TrimSpace(email)
	}
	if email == "" {
		return nil, statusErr{code: http.StatusServiceUnavailable, msg: "agy-pool auth has no email", credentialScoped: true}
	}
	routed := auth.Clone()
	if routed.Attributes == nil {
		routed.Attributes = make(map[string]string)
	}
	delete(routed.Attributes, "api_key")
	routed.Attributes["base_url"] = baseURL
	routed.Attributes["header:X-Agy-Account"] = email
	routed.ProxyURL = "direct"
	return routed, nil
}
