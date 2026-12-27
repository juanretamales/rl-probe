package sftp

import (
	"context"
	"fmt"
	"io/fs"
	"path"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/pkg/sftp"
	"golang.org/x/crypto/ssh"

	"rl-probe/internal/connectors"
	"rl-probe/internal/domain"
)

const defaultTimeout = 15 * time.Second

// Config holds configuration for a read-only SFTP connector.
type Config struct {
	TargetID string
	Host     string
	Port     int
	User     string
	Password string `json:"-" yaml:"-"`
	BasePath string
}

// Connector implements connectors.Connector for SFTP servers (Read-Only V1).
type Connector struct {
	cfg        Config
	mu         sync.Mutex
	sshClient  *ssh.Client
	sftpClient *sftp.Client
}

// NewConnector creates a new read-only SFTP connector.
func NewConnector(cfg Config) *Connector {
	return &Connector{cfg: cfg}
}

func (c *Connector) basePath() string {
	p := strings.TrimSpace(c.cfg.BasePath)
	if p == "" {
		return "/"
	}
	return path.Clean(p)
}

func (c *Connector) addr() (string, error) {
	if strings.TrimSpace(c.cfg.Host) == "" {
		return "", domain.NewError(domain.ErrConfigurationError, "sftp requires host", nil)
	}
	port := c.cfg.Port
	if port <= 0 {
		port = 22
	}
	return fmt.Sprintf("%s:%d", strings.TrimSpace(c.cfg.Host), port), nil
}

// Connect establishes an SSH + SFTP session.
func (c *Connector) Connect(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.sftpClient != nil {
		return nil
	}
	addr, err := c.addr()
	if err != nil {
		return err
	}
	sshCfg := &ssh.ClientConfig{
		User:            c.cfg.User,
		Auth:            []ssh.AuthMethod{ssh.Password(c.cfg.Password)},
		HostKeyCallback: ssh.InsecureIgnoreHostKey(),
		Timeout:         defaultTimeout,
	}
	conn, err := ssh.Dial("tcp", addr, sshCfg)
	if err != nil {
		if strings.Contains(err.Error(), "unable to authenticate") {
			return domain.NewError(domain.ErrCredentialError, "sftp authentication failed", err)
		}
		return domain.NewError(domain.ErrConnectivityError, "failed to dial sftp server", err)
	}
	sc, err := sftp.NewClient(conn)
	if err != nil {
		conn.Close()
		return domain.NewError(domain.ErrConnectivityError, "failed to open sftp subsystem", err)
	}
	c.sshClient = conn
	c.sftpClient = sc
	return nil
}

func (c *Connector) ensureClient(ctx context.Context) (*sftp.Client, *ssh.Client, error) {
	if err := c.Connect(ctx); err != nil {
		return nil, nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.sftpClient, c.sshClient, nil
}

// Ping verifies SFTP connectivity by stat-ing BasePath.
func (c *Connector) Ping(ctx context.Context) error {
	sc, _, err := c.ensureClient(ctx)
	if err != nil {
		return err
	}
	if _, err := sc.Stat(c.basePath()); err != nil {
		return domain.NewError(domain.ErrConnectivityError, "sftp stat failed", err)
	}
	return nil
}

// Close closes the SFTP and SSH sessions.
func (c *Connector) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.sftpClient != nil {
		_ = c.sftpClient.Close()
		c.sftpClient = nil
	}
	if c.sshClient != nil {
		_ = c.sshClient.Close()
		c.sshClient = nil
	}
	return nil
}

// DiscoverMetadata returns SFTP server banner version.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	_, sshConn, err := c.ensureClient(ctx)
	if err != nil {
		return nil, err
	}
	ver := "sftp-ssh"
	if sshConn != nil {
		if sv := strings.TrimSpace(string(sshConn.ServerVersion())); sv != "" {
			ver = sv
		}
	}
	return &connectors.Metadata{Name: "sftp", Version: ver}, nil
}

type fileEntry struct {
	schema string
	name   string
	size   int64
}

func (c *Connector) listEntries(ctx context.Context, effectiveScope map[string]any) ([]fileEntry, error) {
	sf := connectors.ParseScopeFilter(effectiveScope)
	if sf.IsEmptyObjectScope() {
		return nil, nil
	}
	sc, _, err := c.ensureClient(ctx)
	if err != nil {
		return nil, err
	}
	root := c.basePath()
	entries, err := sc.ReadDir(root)
	if err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "failed to list sftp directory", err)
	}
	var out []fileEntry
	for _, e := range entries {
		if e.IsDir() {
			subDir := path.Join(root, e.Name())
			subEntries, err := sc.ReadDir(subDir)
			if err != nil {
				continue
			}
			for _, se := range subEntries {
				if !se.IsDir() && sf.AllowsObject(root, e.Name(), se.Name()) {
					out = append(out, fileEntry{schema: e.Name(), name: se.Name(), size: se.Size()})
				}
			}
			if len(subEntries) == 0 && sf.AllowsObject(root, e.Name(), e.Name()) {
				out = append(out, fileEntry{schema: e.Name(), name: e.Name(), size: 0})
			}
		} else if e.Mode()&fs.ModeType == 0 {
			if sf.AllowsObject(root, "root", e.Name()) {
				out = append(out, fileEntry{schema: "root", name: e.Name(), size: e.Size()})
			}
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].schema != out[j].schema {
			return out[i].schema < out[j].schema
		}
		return out[i].name < out[j].name
	})
	return out, nil
}

// DiscoverStructures returns discovered files/directories under BasePath.
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	entries, err := c.listEntries(ctx, effectiveScope)
	if err != nil {
		return nil, err
	}
	db := c.basePath()
	out := make([]connectors.Structure, 0, len(entries))
	for _, e := range entries {
		out = append(out, connectors.Structure{Database: db, Schema: e.schema, Name: e.name, Type: "file"})
	}
	return out, nil
}

// DiscoverFields returns standard file metadata fields per discovered SFTP entry.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	entries, err := c.listEntries(ctx, effectiveScope)
	if err != nil {
		return nil, err
	}
	db := c.basePath()
	std := []struct{ name, typ string }{
		{"path", "string"},
		{"size_bytes", "int64"},
		{"modified_at", "timestamp"},
	}
	var out []connectors.Field
	for _, e := range entries {
		for _, f := range std {
			out = append(out, connectors.Field{
				Database: db, Schema: e.schema, Table: e.name,
				Name: f.name, Type: f.typ, IsPK: f.name == "path",
			})
		}
	}
	return out, nil
}

// DiscoverStatistics returns byte sizes per discovered SFTP entry.
func (c *Connector) DiscoverStatistics(ctx context.Context, effectiveScope map[string]any) ([]connectors.Statistic, error) {
	entries, err := c.listEntries(ctx, effectiveScope)
	if err != nil {
		return nil, err
	}
	db := c.basePath()
	out := make([]connectors.Statistic, 0, len(entries))
	for _, e := range entries {
		out = append(out, connectors.Statistic{
			Database: db, Schema: e.schema, Table: e.name,
			RowCount: 1, Size: e.size,
		})
	}
	return out, nil
}

// DiscoverUsers returns an empty slice in V1.
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}
