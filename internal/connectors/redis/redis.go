package redis

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"sort"
	"strconv"
	"strings"
	"time"

	"rl-probe/internal/connectors"
	"rl-probe/internal/domain"
)

const (
	defaultDialTimeout = 10 * time.Second
	maxScanKeys        = 500
)

// Config holds configuration for a read-only Redis / Valkey connector.
type Config struct {
	TargetID string
	Host     string
	Port     int
	Database string
	User     string
	Password string `json:"-" yaml:"-"`
}

// Connector implements connectors.Connector for Redis / Valkey using RESP2 (Read-Only V1).
// It never reads key values (no GET/HGET); it only inspects INFO, SCAN, and TYPE.
type Connector struct {
	cfg Config
}

// NewConnector creates a new read-only Redis/Valkey connector.
func NewConnector(cfg Config) *Connector {
	return &Connector{cfg: cfg}
}

func (c *Connector) addr() (string, error) {
	host := strings.TrimSpace(c.cfg.Host)
	if host == "" {
		return "", fmt.Errorf("redis host is required")
	}
	port := c.cfg.Port
	if port <= 0 {
		port = 6379
	}
	return fmt.Sprintf("%s:%d", host, port), nil
}

type respConn struct {
	conn net.Conn
	r    *bufio.Reader
}

func (c *Connector) dial(ctx context.Context) (*respConn, error) {
	address, err := c.addr()
	if err != nil {
		return nil, domain.NewError(domain.ErrConfigurationError, err.Error(), nil)
	}
	d := &net.Dialer{Timeout: defaultDialTimeout}
	conn, err := d.DialContext(ctx, "tcp", address)
	if err != nil {
		return nil, domain.NewError(domain.ErrConnectivityError, "failed to reach redis endpoint", nil)
	}
	_ = conn.SetDeadline(time.Now().Add(defaultDialTimeout))
	rc := &respConn{conn: conn, r: bufio.NewReader(conn)}

	if c.cfg.Password != "" {
		var authResp any
		if c.cfg.User != "" {
			authResp, err = rc.cmd("AUTH", c.cfg.User, c.cfg.Password)
		} else {
			authResp, err = rc.cmd("AUTH", c.cfg.Password)
		}
		if err != nil || authResp == nil {
			_ = conn.Close()
			return nil, domain.NewError(domain.ErrCredentialError, "redis authentication failed", nil)
		}
	}
	return rc, nil
}

func (rc *respConn) Close() {
	if rc.conn != nil {
		_ = rc.conn.Close()
	}
}

func (rc *respConn) cmd(args ...string) (any, error) {
	var sb strings.Builder
	fmt.Fprintf(&sb, "*%d\r\n", len(args))
	for _, a := range args {
		fmt.Fprintf(&sb, "$%d\r\n%s\r\n", len(a), a)
	}
	if _, err := io.WriteString(rc.conn, sb.String()); err != nil {
		return nil, domain.NewError(domain.ErrConnectivityError, "redis write failed", nil)
	}
	return rc.readValue()
}

func (rc *respConn) readLine() (string, error) {
	line, err := rc.r.ReadString('\n')
	if err != nil {
		return "", domain.NewError(domain.ErrConnectivityError, "redis read failed", nil)
	}
	return strings.TrimSuffix(strings.TrimSuffix(line, "\n"), "\r"), nil
}

func (rc *respConn) readValue() (any, error) {
	line, err := rc.readLine()
	if err != nil {
		return nil, err
	}
	if len(line) == 0 {
		return nil, domain.NewError(domain.ErrQueryError, "empty redis response", nil)
	}
	prefix := line[0]
	payload := line[1:]
	switch prefix {
	case '+':
		return payload, nil
	case '-':
		if strings.Contains(strings.ToUpper(payload), "WRONGPASS") || strings.Contains(strings.ToUpper(payload), "NOAUTH") {
			return nil, domain.NewError(domain.ErrCredentialError, "redis authentication failed", nil)
		}
		return nil, domain.NewError(domain.ErrQueryError, "redis error response", nil)
	case ':':
		n, _ := strconv.ParseInt(payload, 10, 64)
		return n, nil
	case '$':
		n, err := strconv.Atoi(payload)
		if err != nil || n < 0 {
			return "", nil
		}
		buf := make([]byte, n+2)
		if _, err := io.ReadFull(rc.r, buf); err != nil {
			return nil, domain.NewError(domain.ErrConnectivityError, "redis bulk read failed", nil)
		}
		return string(buf[:n]), nil
	case '*':
		n, err := strconv.Atoi(payload)
		if err != nil || n < 0 {
			return []any{}, nil
		}
		arr := make([]any, 0, n)
		for i := 0; i < n; i++ {
			v, err := rc.readValue()
			if err != nil {
				return nil, err
			}
			arr = append(arr, v)
		}
		return arr, nil
	default:
		return payload, nil
	}
}

// Connect verifies Redis connectivity.
func (c *Connector) Connect(ctx context.Context) error {
	return c.Ping(ctx)
}

// Ping executes a Redis PING command.
func (c *Connector) Ping(ctx context.Context) error {
	rc, err := c.dial(ctx)
	if err != nil {
		return err
	}
	defer rc.Close()
	_, err = rc.cmd("PING")
	return err
}

// Close is a no-op since connections are short-lived per operation.
func (c *Connector) Close() error {
	return nil
}

// DiscoverMetadata returns Redis server version from INFO server.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	rc, err := c.dial(ctx)
	if err != nil {
		return nil, err
	}
	defer rc.Close()

	raw, err := rc.cmd("INFO", "server")
	if err != nil {
		return nil, err
	}
	ver := "unknown"
	if s, ok := raw.(string); ok {
		for _, line := range strings.Split(s, "\n") {
			line = strings.TrimSpace(line)
			if strings.HasPrefix(line, "redis_version:") {
				ver = strings.TrimPrefix(line, "redis_version:")
				break
			}
		}
	}
	return &connectors.Metadata{
		Name:    "redis",
		Version: ver,
	}, nil
}

type prefixSummary struct {
	prefix string
	count  int64
	types  map[string]bool
}

func (c *Connector) scanKeyspaces(ctx context.Context, filter connectors.ScopeFilter) (map[string]map[string]*prefixSummary, error) {
	rc, err := c.dial(ctx)
	if err != nil {
		return nil, err
	}
	defer rc.Close()

	raw, err := rc.cmd("INFO", "keyspace")
	if err != nil {
		return nil, err
	}

	dbs := make([]string, 0)
	if s, ok := raw.(string); ok {
		for _, line := range strings.Split(s, "\n") {
			line = strings.TrimSpace(line)
			if strings.HasPrefix(line, "db") && strings.Contains(line, ":") {
				dbName := strings.SplitN(line, ":", 2)[0]
				dbs = append(dbs, dbName)
			}
		}
	}
	if len(dbs) == 0 {
		dbName := strings.TrimSpace(c.cfg.Database)
		if dbName == "" {
			dbName = "db0"
		}
		dbs = append(dbs, dbName)
	}
	sort.Strings(dbs)

	result := make(map[string]map[string]*prefixSummary)
	for _, dbName := range dbs {
		if !filter.AllowsDatabase(dbName) {
			continue
		}
		dbIdx := strings.TrimPrefix(dbName, "db")
		if _, err := strconv.Atoi(dbIdx); err == nil {
			if _, err := rc.cmd("SELECT", dbIdx); err != nil {
				continue
			}
		}

		prefixes := make(map[string]*prefixSummary)
		cursor := "0"
		scanned := 0
		for {
			resp, err := rc.cmd("SCAN", cursor, "COUNT", "100")
			if err != nil {
				return nil, err
			}
			arr, ok := resp.([]any)
			if !ok || len(arr) < 2 {
				break
			}
			nextCursor, _ := arr[0].(string)
			keys, _ := arr[1].([]any)
			for _, kAny := range keys {
				kStr, _ := kAny.(string)
				if kStr == "" {
					continue
				}
				prefix := "_unprefixed"
				if idx := strings.Index(kStr, ":"); idx > 0 {
					prefix = kStr[:idx]
				}
				ps, ok := prefixes[prefix]
				if !ok {
					ps = &prefixSummary{prefix: prefix, types: make(map[string]bool)}
					prefixes[prefix] = ps
				}
				ps.count++
				if tVal, err := rc.cmd("TYPE", kStr); err == nil {
					if tStr, ok := tVal.(string); ok && tStr != "" && tStr != "none" {
						ps.types[tStr] = true
					}
				}
				scanned++
				if scanned >= maxScanKeys {
					break
				}
			}
			if nextCursor == "" || nextCursor == "0" || scanned >= maxScanKeys {
				break
			}
			cursor = nextCursor
		}
		result[dbName] = prefixes
	}
	return result, nil
}

// DiscoverStructures returns key prefixes per Redis logical database within effectiveScope.
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Structure{}, nil
	}

	keyspaces, err := c.scanKeyspaces(ctx, filter)
	if err != nil {
		return nil, err
	}

	dbs := make([]string, 0, len(keyspaces))
	for db := range keyspaces {
		dbs = append(dbs, db)
	}
	sort.Strings(dbs)

	out := make([]connectors.Structure, 0)
	for _, db := range dbs {
		prefixes := keyspaces[db]
		pNames := make([]string, 0, len(prefixes))
		for p := range prefixes {
			pNames = append(pNames, p)
		}
		sort.Strings(pNames)
		for _, p := range pNames {
			if !filter.AllowsObject(db, db, p) {
				continue
			}
			out = append(out, connectors.Structure{
				Database: db,
				Schema:   db,
				Name:     p,
				Type:     "key_prefix",
			})
		}
	}
	return out, nil
}

// DiscoverFields returns observed Redis data types per key prefix without reading values.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Field{}, nil
	}

	keyspaces, err := c.scanKeyspaces(ctx, filter)
	if err != nil {
		return nil, err
	}

	dbs := make([]string, 0, len(keyspaces))
	for db := range keyspaces {
		dbs = append(dbs, db)
	}
	sort.Strings(dbs)

	out := make([]connectors.Field, 0)
	for _, db := range dbs {
		prefixes := keyspaces[db]
		pNames := make([]string, 0, len(prefixes))
		for p := range prefixes {
			pNames = append(pNames, p)
		}
		sort.Strings(pNames)
		for _, p := range pNames {
			if !filter.AllowsObject(db, db, p) {
				continue
			}
			ps := prefixes[p]
			types := make([]string, 0, len(ps.types))
			for t := range ps.types {
				types = append(types, t)
			}
			sort.Strings(types)
			if len(types) == 0 {
				types = []string{"string"}
			}
			for _, t := range types {
				out = append(out, connectors.Field{
					Database: db,
					Schema:   db,
					Table:    p,
					Name:     "value_type." + t,
					Type:     t,
					Nullable: true,
				})
			}
		}
	}
	return out, nil
}

// DiscoverStatistics returns key counts per discovered prefix.
func (c *Connector) DiscoverStatistics(ctx context.Context, effectiveScope map[string]any) ([]connectors.Statistic, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Statistic{}, nil
	}

	keyspaces, err := c.scanKeyspaces(ctx, filter)
	if err != nil {
		return nil, err
	}

	dbs := make([]string, 0, len(keyspaces))
	for db := range keyspaces {
		dbs = append(dbs, db)
	}
	sort.Strings(dbs)

	out := make([]connectors.Statistic, 0)
	for _, db := range dbs {
		prefixes := keyspaces[db]
		pNames := make([]string, 0, len(prefixes))
		for p := range prefixes {
			pNames = append(pNames, p)
		}
		sort.Strings(pNames)
		for _, p := range pNames {
			if !filter.AllowsObject(db, db, p) {
				continue
			}
			out = append(out, connectors.Statistic{
				Database: db,
				Schema:   db,
				Table:    p,
				RowCount: prefixes[p].count,
			})
		}
	}
	return out, nil
}

// DiscoverUsers returns an empty slice in V1.
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}
