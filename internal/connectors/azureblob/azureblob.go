package azureblob

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"rl-probe/internal/connectors"
	"rl-probe/internal/domain"
)

const (
	defaultHTTPTimeout = 30 * time.Second
	maxResponseBytes   = 16 * 1024 * 1024 // 16 MiB
	azureAPIVersion    = "2021-12-02"
)

// Config holds configuration for a read-only Azure Blob Storage / Azurite connector.
type Config struct {
	TargetID    string
	BaseURL     string
	Host        string
	Port        int
	AccountName string
	AccountKey  string `json:"-" yaml:"-"`
	Container   string
}

// Connector implements connectors.Connector for Azure Blob Storage / Azurite (Read-Only V1).
type Connector struct {
	cfg        Config
	httpClient *http.Client
	nowFunc    func() time.Time
}

// NewConnector creates a new read-only Azure Blob Storage connector.
func NewConnector(cfg Config) *Connector {
	return &Connector{
		cfg:        cfg,
		httpClient: &http.Client{Timeout: defaultHTTPTimeout},
		nowFunc:    time.Now,
	}
}

func (c *Connector) accountName() string {
	if strings.TrimSpace(c.cfg.AccountName) != "" {
		return strings.TrimSpace(c.cfg.AccountName)
	}
	return "devstoreaccount1"
}

func (c *Connector) resolveBaseURL() (string, error) {
	if strings.TrimSpace(c.cfg.BaseURL) != "" {
		u, err := url.Parse(strings.TrimSpace(c.cfg.BaseURL))
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return "", fmt.Errorf("azure_blob invalid base_url")
		}
		return strings.TrimRight(u.String(), "/"), nil
	}
	if strings.TrimSpace(c.cfg.Host) != "" {
		port := c.cfg.Port
		if port <= 0 {
			port = 10000
		}
		return fmt.Sprintf("http://%s:%d/%s", strings.TrimSpace(c.cfg.Host), port, c.accountName()), nil
	}
	return fmt.Sprintf("https://%s.blob.core.windows.net", c.accountName()), nil
}

func (c *Connector) doGetXML(ctx context.Context, rawURL string, dst any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return domain.NewError(domain.ErrQueryError, "failed to create azure_blob request", nil)
	}
	req.Header.Set("x-ms-date", c.nowFunc().UTC().Format(http.TimeFormat))
	req.Header.Set("x-ms-version", azureAPIVersion)

	if c.cfg.AccountKey != "" {
		if err := c.signSharedKey(req); err != nil {
			return domain.NewError(domain.ErrConfigurationError, "invalid azure_blob account key", nil)
		}
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return domain.NewError(domain.ErrConnectivityError, "failed to reach azure_blob endpoint", nil)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return domain.NewError(domain.ErrQueryError, "failed to read azure_blob response", nil)
	}
	if len(body) > maxResponseBytes {
		return domain.NewError(domain.ErrQueryError, "azure_blob response exceeds maximum allowed size", nil)
	}

	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return domain.NewError(domain.ErrCredentialError, "azure_blob authentication failed", nil)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return domain.NewError(domain.ErrQueryError, fmt.Sprintf("azure_blob returned HTTP %d", resp.StatusCode), nil)
	}
	if dst != nil {
		if err := xml.Unmarshal(body, dst); err != nil {
			return domain.NewError(domain.ErrQueryError, "invalid azure_blob XML response", nil)
		}
	}
	return nil
}

func (c *Connector) signSharedKey(req *http.Request) error {
	keyBytes, err := base64.StdEncoding.DecodeString(c.cfg.AccountKey)
	if err != nil {
		return err
	}
	u, err := url.Parse(req.URL.String())
	if err != nil {
		return err
	}
	acct := c.accountName()
	canonicalResource := "/" + acct + u.EscapedPath()

	q := u.Query()
	qKeys := make([]string, 0, len(q))
	for k := range q {
		qKeys = append(qKeys, strings.ToLower(k))
	}
	sort.Strings(qKeys)
	for _, k := range qKeys {
		canonicalResource += "\n" + k + ":" + strings.Join(q[k], ",")
	}

	canonicalHeaders := fmt.Sprintf("x-ms-date:%s\nx-ms-version:%s\n",
		req.Header.Get("x-ms-date"),
		req.Header.Get("x-ms-version"),
	)

	stringToSign := strings.Join([]string{
		req.Method,
		"", "", "", "", "", "", "", "", "", "", "",
		canonicalHeaders + canonicalResource,
	}, "\n")

	mac := hmac.New(sha256.New, keyBytes)
	mac.Write([]byte(stringToSign))
	sig := base64.StdEncoding.EncodeToString(mac.Sum(nil))
	req.Header.Set("Authorization", fmt.Sprintf("SharedKey %s:%s", acct, sig))
	return nil
}

type listContainersResult struct {
	Containers struct {
		Container []struct {
			Name string `xml:"Name"`
		} `xml:"Container"`
	} `xml:"Containers"`
}

type listBlobsResult struct {
	Blobs struct {
		Blob []struct {
			Name       string `xml:"Name"`
			Properties struct {
				ContentLength int64  `xml:"Content-Length"`
				ContentType   string `xml:"Content-Type"`
			} `xml:"Properties"`
		} `xml:"Blob"`
	} `xml:"Blobs"`
}

func (c *Connector) listContainers(ctx context.Context) ([]string, error) {
	if strings.TrimSpace(c.cfg.Container) != "" {
		return []string{strings.TrimSpace(c.cfg.Container)}, nil
	}
	base, err := c.resolveBaseURL()
	if err != nil {
		return nil, domain.NewError(domain.ErrConfigurationError, err.Error(), nil)
	}
	var res listContainersResult
	if err := c.doGetXML(ctx, base+"?comp=list", &res); err != nil {
		return nil, err
	}
	out := make([]string, 0, len(res.Containers.Container))
	for _, ct := range res.Containers.Container {
		if ct.Name != "" {
			out = append(out, ct.Name)
		}
	}
	sort.Strings(out)
	return out, nil
}

type blobAgg struct {
	count int64
	bytes int64
}

func (c *Connector) summarizeContainer(ctx context.Context, container string) (map[string]*blobAgg, error) {
	base, err := c.resolveBaseURL()
	if err != nil {
		return nil, domain.NewError(domain.ErrConfigurationError, err.Error(), nil)
	}
	targetURL := fmt.Sprintf("%s/%s?restype=container&comp=list&maxresults=1000", base, url.PathEscape(container))
	var res listBlobsResult
	if err := c.doGetXML(ctx, targetURL, &res); err != nil {
		return nil, err
	}
	aggs := make(map[string]*blobAgg)
	for _, b := range res.Blobs.Blob {
		prefix := "_root"
		if idx := strings.Index(b.Name, "/"); idx > 0 {
			prefix = b.Name[:idx]
		}
		agg, ok := aggs[prefix]
		if !ok {
			agg = &blobAgg{}
			aggs[prefix] = agg
		}
		agg.count++
		agg.bytes += b.Properties.ContentLength
	}
	return aggs, nil
}

// Connect verifies Azure Blob / Azurite connectivity.
func (c *Connector) Connect(ctx context.Context) error {
	return c.Ping(ctx)
}

// Ping verifies Azure Blob / Azurite reachability.
func (c *Connector) Ping(ctx context.Context) error {
	_, err := c.listContainers(ctx)
	return err
}

// Close closes idle HTTP connections.
func (c *Connector) Close() error {
	if c.httpClient != nil {
		c.httpClient.CloseIdleConnections()
	}
	return nil
}

// DiscoverMetadata returns Azure Blob connector metadata.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	if err := c.Ping(ctx); err != nil {
		return nil, err
	}
	return &connectors.Metadata{
		Name:    "azure_blob",
		Version: azureAPIVersion,
	}, nil
}

// DiscoverStructures returns blob containers and top-level virtual prefixes within effectiveScope.
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Structure{}, nil
	}
	containers, err := c.listContainers(ctx)
	if err != nil {
		return nil, err
	}

	out := make([]connectors.Structure, 0)
	for _, ct := range containers {
		if filter.HasDatabases && !filter.AllowsDatabase(ct) {
			continue
		}
		aggs, err := c.summarizeContainer(ctx, ct)
		if err != nil {
			return nil, err
		}
		if len(aggs) == 0 {
			if filter.AllowsObject(ct, ct, ct) {
				out = append(out, connectors.Structure{
					Database: ct,
					Schema:   ct,
					Name:     ct,
					Type:     "blob_container",
				})
			}
			continue
		}
		prefixes := make([]string, 0, len(aggs))
		for p := range aggs {
			prefixes = append(prefixes, p)
		}
		sort.Strings(prefixes)
		for _, p := range prefixes {
			if !filter.AllowsObject(ct, ct, p) {
				continue
			}
			out = append(out, connectors.Structure{
				Database: ct,
				Schema:   ct,
				Name:     p,
				Type:     "blob_prefix",
			})
		}
	}
	return out, nil
}

// DiscoverFields returns standard blob metadata fields for allowed prefixes/containers.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	structs, err := c.DiscoverStructures(ctx, effectiveScope)
	if err != nil {
		return nil, err
	}
	stdFields := []struct {
		name string
		typ  string
		pk   bool
	}{
		{"blob_name", "string", true},
		{"content_length", "int64", false},
		{"content_type", "string", false},
		{"last_modified", "timestamp", false},
		{"etag", "string", false},
	}
	out := make([]connectors.Field, 0, len(structs)*len(stdFields))
	for _, st := range structs {
		for _, sf := range stdFields {
			out = append(out, connectors.Field{
				Database: st.Database,
				Schema:   st.Schema,
				Table:    st.Name,
				Name:     sf.name,
				Type:     sf.typ,
				IsPK:     sf.pk,
			})
		}
	}
	return out, nil
}

// DiscoverStatistics returns blob counts and byte sizes per allowed prefix/container.
func (c *Connector) DiscoverStatistics(ctx context.Context, effectiveScope map[string]any) ([]connectors.Statistic, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Statistic{}, nil
	}
	containers, err := c.listContainers(ctx)
	if err != nil {
		return nil, err
	}

	out := make([]connectors.Statistic, 0)
	for _, ct := range containers {
		if filter.HasDatabases && !filter.AllowsDatabase(ct) {
			continue
		}
		aggs, err := c.summarizeContainer(ctx, ct)
		if err != nil {
			return nil, err
		}
		if len(aggs) == 0 {
			if filter.AllowsObject(ct, ct, ct) {
				out = append(out, connectors.Statistic{Database: ct, Schema: ct, Table: ct})
			}
			continue
		}
		prefixes := make([]string, 0, len(aggs))
		for p := range aggs {
			prefixes = append(prefixes, p)
		}
		sort.Strings(prefixes)
		for _, p := range prefixes {
			if !filter.AllowsObject(ct, ct, p) {
				continue
			}
			agg := aggs[p]
			out = append(out, connectors.Statistic{
				Database: ct,
				Schema:   ct,
				Table:    p,
				RowCount: agg.count,
				Size:     agg.bytes,
			})
		}
	}
	return out, nil
}

// DiscoverUsers returns an empty slice in V1.
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}

var _ = strconv.Itoa
