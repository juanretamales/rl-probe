package config

import (
	"fmt"
	"io"
	"os"
	"strconv"

	"gopkg.in/yaml.v3"
)

type Config struct {
	ConfigVersion string         `yaml:"config_version,omitempty"`
	Probe         ProbeConfig    `yaml:"probe"`
	Server        ServerConfig   `yaml:"server"`
	Security      SecurityConfig `yaml:"security"`
	Audit         AuditConfig    `yaml:"audit"`
	Limits        LimitsConfig   `yaml:"limits,omitempty"`
	Targets       []TargetConfig `yaml:"targets"`
}

type ProbeConfig struct {
	ID                   string `yaml:"id"`
	MinRLVersion         string `yaml:"min_rl_version,omitempty"`
	EnableBetaConnectors bool   `yaml:"enable_beta_connectors,omitempty"`
}

// LimitsConfig defines global pagination and concurrency bounds.
type LimitsConfig struct {
	DefaultPageSize      int `yaml:"default_page_size,omitempty"`
	MaxPageSize          int `yaml:"max_page_size,omitempty"`
	MaxConcurrentQueries int `yaml:"max_concurrent_queries,omitempty"`
}

type ServerConfig struct {
	ListenAddress string `yaml:"listen_address"`
	Port          int    `yaml:"port"`
}

type AuditConfig struct {
	Mode                   string            `yaml:"mode"`
	FailureMode            string            `yaml:"failure_mode"`
	CapabilityFailureModes map[string]string `yaml:"capability_failure_modes,omitempty"`
	ArchiveDir             string            `yaml:"archive_dir"`
	LogDir                 string            `yaml:"log_dir"`
	ShadowDir              string            `yaml:"shadow_dir"`
	RetentionDays          int               `yaml:"retention_days,omitempty"`
	Export                 AuditExportConfig `yaml:"export"`
}

type AuditExportConfig struct {
	Enabled        bool   `yaml:"enabled"`
	Destination    string `yaml:"destination"`
	Endpoint       string `yaml:"endpoint"`
	Protocol       string `yaml:"protocol"`
	Bucket         string `yaml:"bucket"`
	Prefix         string `yaml:"prefix"`
	Region         string `yaml:"region"`
	AccessKeyEnv   string `yaml:"access_key_env"`
	SecretKeyEnv   string `yaml:"secret_key_env"`
	TokenEnv       string `yaml:"token_env"`
	TimeoutSeconds int    `yaml:"timeout_seconds"`
}

type SecurityConfig struct {
	AllowedSources []string             `yaml:"allowed_sources"`
	Authentication AuthenticationConfig `yaml:"authentication"`
}

type AuthenticationConfig struct {
	Mode                 string      `yaml:"mode"`
	KeyID                string      `yaml:"key_id"`
	SecretFile           string      `yaml:"secret_file"`
	Keys                 []KeyConfig `yaml:"keys"`
	MaxClockSkewSeconds  int         `yaml:"max_clock_skew_seconds"`
}

type KeyConfig struct {
	ID            string `yaml:"id"`
	Algorithm     string `yaml:"algorithm"`
	SecretFile    string `yaml:"secret_file,omitempty"`
	SecretEnv     string `yaml:"secret_env,omitempty"`
	PublicKeyFile string `yaml:"public_key_file,omitempty"`
	PublicKeyEnv  string `yaml:"public_key_env,omitempty"`
}

type TargetConfig struct {
	ID           string             `yaml:"id"`
	Connector    string             `yaml:"connector"`
	Host         string             `yaml:"host"`
	HostEnv      string             `yaml:"host_env,omitempty"`
	Port         int                `yaml:"port"`
	PortEnv      string             `yaml:"port_env,omitempty"`
	Database     string             `yaml:"database"`
	DatabaseEnv  string             `yaml:"database_env,omitempty"`
	User         string             `yaml:"user"`
	UserEnv      string             `yaml:"user_env,omitempty"`
	Password     string             `yaml:"password"`
	PasswordEnv  string             `yaml:"password_env,omitempty"`
	ServiceName  string             `yaml:"service_name"`
	SpecURL      string             `yaml:"spec_url,omitempty"`
	SpecFile     string             `yaml:"spec_file,omitempty"`
	AuthHeader   string             `yaml:"auth_header,omitempty"`
	TokenEnv     string             `yaml:"token_env,omitempty"`
	Scope        ScopeConfig        `yaml:"scope"`
	Capabilities CapabilitiesConfig `yaml:"capabilities"`
	Monitoring   MonitoringConfig   `yaml:"monitoring"`
}

type ScopeConfig struct {
	Mode      string         `yaml:"mode"`
	Schemas   ResourceFilter `yaml:"schemas"`
	Databases ResourceFilter `yaml:"databases"`
}

type ResourceFilter struct {
	Allow []string `yaml:"allow"`
}

type CapabilitiesConfig struct {
	Metadata    bool `yaml:"metadata"`
	Structures  bool `yaml:"structures"`
	Fields      bool `yaml:"fields"`
	Constraints bool `yaml:"constraints"`
	Indexes     bool `yaml:"indexes"`
	Statistics  bool `yaml:"statistics"`
	Definitions bool `yaml:"definitions"`
	Users       bool `yaml:"users"`
	Roles       bool `yaml:"roles"`
	Memberships bool `yaml:"memberships"`
	Grants      bool `yaml:"grants"`
	SampleData  bool `yaml:"sample_data"`
}

type MonitoringConfig struct {
	Enabled       bool   `yaml:"enabled"`
	Interval      string `yaml:"interval"`
	RetentionDays int    `yaml:"retention_days"`
}

// Parse reads the configuration from the provided io.Reader.
func Parse(r io.Reader) (*Config, error) {
	var cfg Config
	decoder := yaml.NewDecoder(r)
	decoder.KnownFields(true) // strict parsing

	if err := decoder.Decode(&cfg); err != nil {
		return nil, fmt.Errorf("failed to parse config: %w", err)
	}

	cfg.ResolveEnv()

	return &cfg, nil
}

// ResolveEnv parses environment variables if defined in the config
func (c *Config) ResolveEnv() {
	for i := range c.Targets {
		t := &c.Targets[i]
		if t.HostEnv != "" {
			if val := os.Getenv(t.HostEnv); val != "" {
				t.Host = val
			}
		}
		if t.PortEnv != "" {
			if val := os.Getenv(t.PortEnv); val != "" {
				if p, err := strconv.Atoi(val); err == nil {
					t.Port = p
				}
			}
		}
		if t.DatabaseEnv != "" {
			if val := os.Getenv(t.DatabaseEnv); val != "" {
				t.Database = val
			}
		}
		if t.UserEnv != "" {
			if val := os.Getenv(t.UserEnv); val != "" {
				t.User = val
			}
		}
		if t.PasswordEnv != "" {
			if val := os.Getenv(t.PasswordEnv); val != "" {
				t.Password = val
			}
		}
	}
}
