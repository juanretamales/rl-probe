package restutil

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"rl-probe/internal/domain"
)

const (
	DefaultHTTPTimeout = 30 * time.Second
	MaxResponseBytes   = 16 * 1024 * 1024 // 16 MiB
)

// AuthConfig holds HTTP authentication settings shared by REST connectors.
type AuthConfig struct {
	User       string
	Password   string `json:"-" yaml:"-"`
	AuthHeader string
	Token      string `json:"-" yaml:"-"`
}

// Client wraps an http.Client with standardized size limits, auth, and domain error mapping.
type Client struct {
	HTTP *http.Client
}

// NewClient creates a Client with the default HTTP timeout.
func NewClient() *Client {
	return &Client{
		HTTP: &http.Client{Timeout: DefaultHTTPTimeout},
	}
}

// Close closes idle connections on the underlying HTTP client.
func (c *Client) Close() {
	if c != nil && c.HTTP != nil {
		c.HTTP.CloseIdleConnections()
	}
}

// ResolveBaseURL normalizes an explicit baseURL or builds http://host:port using defaultPort.
func ResolveBaseURL(baseURL, host string, port, defaultPort int, engineName string) (string, error) {
	if strings.TrimSpace(baseURL) != "" {
		u, err := url.Parse(strings.TrimSpace(baseURL))
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return "", fmt.Errorf("%s invalid base_url", engineName)
		}
		return strings.TrimRight(u.String(), "/"), nil
	}
	if strings.TrimSpace(host) == "" {
		return "", fmt.Errorf("%s requires host or spec_url", engineName)
	}
	if port <= 0 {
		port = defaultPort
	}
	return fmt.Sprintf("http://%s:%d", strings.TrimSpace(host), port), nil
}

// Get performs an HTTP GET against baseURL+path and maps failures to domain errors.
func (c *Client) Get(ctx context.Context, baseURL, path string, auth AuthConfig, headers map[string]string, engineName string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+path, nil)
	if err != nil {
		return nil, domain.NewError(domain.ErrQueryError, fmt.Sprintf("failed to create %s request", engineName), nil)
	}
	if auth.Token != "" {
		hdr := strings.TrimSpace(auth.AuthHeader)
		if hdr == "" {
			req.Header.Set("Authorization", "Bearer "+auth.Token)
		} else {
			req.Header.Set(hdr, auth.Token)
		}
	} else if auth.User != "" {
		req.SetBasicAuth(auth.User, auth.Password)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}

	resp, err := c.HTTP.Do(req)
	if err != nil {
		return nil, domain.NewError(domain.ErrConnectivityError, fmt.Sprintf("failed to reach %s endpoint", engineName), nil)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, MaxResponseBytes+1))
	if err != nil {
		return nil, domain.NewError(domain.ErrQueryError, fmt.Sprintf("failed to read %s response", engineName), nil)
	}
	if len(body) > MaxResponseBytes {
		return nil, domain.NewError(domain.ErrQueryError, fmt.Sprintf("%s response exceeds maximum allowed size", engineName), nil)
	}
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return nil, domain.NewError(domain.ErrCredentialError, fmt.Sprintf("%s authentication failed", engineName), nil)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, domain.NewError(domain.ErrQueryError, fmt.Sprintf("%s returned HTTP %d", engineName, resp.StatusCode), nil)
	}
	return body, nil
}

// GetJSON performs an HTTP GET and unmarshals the JSON response into out.
func (c *Client) GetJSON(ctx context.Context, baseURL, path string, auth AuthConfig, headers map[string]string, engineName string, out any) error {
	body, err := c.Get(ctx, baseURL, path, auth, headers, engineName)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(body, out); err != nil {
		return domain.NewError(domain.ErrQueryError, fmt.Sprintf("invalid %s JSON response", engineName), nil)
	}
	return nil
}
