package main

// @title           RL Probe API
// @version         1.0
// @description     Servicio de lectura para exponer metadatos de múltiples tecnologías hacia RL Catalog.
// @BasePath        /v1
// @securityDefinitions.apikey BearerAuth
// @in header
// @name Authorization

import (
	"context"
	"flag"
	"fmt"
	"os"
	"path/filepath"

	"rl-probe/internal/config"
	"rl-probe/internal/enrollment"
	"rl-probe/internal/export"
	"rl-probe/internal/server"

	"github.com/joho/godotenv"
)

func main() {
	// Attempt to load .env file if it exists, ignoring errors if it doesn't
	_ = godotenv.Load()

	if len(os.Args) < 2 {
		printUsage()
		os.Exit(1)
	}

	cmd := os.Args[1]

	switch cmd {
	case "config":
		handleConfigCmd(os.Args[2:])
	case "serve":
		handleServeCmd(os.Args[2:])
	case "info":
		handleInfoCmd(os.Args[2:])
	case "enroll":
		handleEnrollCmd(os.Args[2:])
	case "rotate":
		handleRotateCmd(os.Args[2:])
	case "audit":
		handleAuditCmd(os.Args[2:])
	default:
		fmt.Printf("Unknown command: %s\n", cmd)
		printUsage()
		os.Exit(1)
	}
}

func printUsage() {
	fmt.Println("Usage: rl-probe <command> [options]")
	fmt.Println()
	fmt.Println("Commands:")
	fmt.Println("  serve --config <file>                                             Start the RL Probe server")
	fmt.Println("  config validate --config <file>                                   Validate the configuration file")
	fmt.Println("  info --config <file>                                              Show registration information for RL Catalog")
	fmt.Println("  enroll --rl-url <url> --token <token> --config <file>         Enroll this probe with RL Catalog")
	fmt.Println("  rotate --rl-url <url> --config <file>                         Rotate this probe's Ed25519 keypair")
	fmt.Println("  audit export --config <file> [--date YYYYMMDD]                    Export daily audit logs to external destination")
}

func handleConfigCmd(args []string) {
	if len(args) < 1 {
		fmt.Println("Usage: rl-probe config validate --config <file>")
		os.Exit(1)
	}

	subCmd := args[0]
	if subCmd != "validate" {
		fmt.Printf("Unknown config subcommand: %s\n", subCmd)
		os.Exit(1)
	}

	configFlagSet := flag.NewFlagSet("validate", flag.ExitOnError)
	configFile := configFlagSet.String("config", "", "Path to the configuration file")
	configFlagSet.Parse(args[1:])

	if *configFile == "" {
		fmt.Println("Error: --config flag is required")
		os.Exit(1)
	}

	file, err := os.Open(*configFile)
	if err != nil {
		fmt.Printf("Error opening config file: %v\n", err)
		os.Exit(1)
	}
	defer file.Close()

	cfg, err := config.Parse(file)
	if err != nil {
		fmt.Printf("Error parsing config: %v\n", err)
		os.Exit(1)
	}

	if err := cfg.Validate(); err != nil {
		fmt.Printf("Configuration validation failed: %v\n", err)
		os.Exit(1)
	}

	fmt.Println("Configuration is valid.")
}

func handleServeCmd(args []string) {
	serveFlagSet := flag.NewFlagSet("serve", flag.ExitOnError)
	configFile := serveFlagSet.String("config", "", "Path to the configuration file")
	serveFlagSet.Parse(args)

	if *configFile == "" {
		fmt.Println("Error: --config flag is required")
		os.Exit(1)
	}

	file, err := os.Open(*configFile)
	if err != nil {
		fmt.Printf("Error opening config file: %v\n", err)
		os.Exit(1)
	}
	defer file.Close()

	cfg, err := config.Parse(file)
	if err != nil {
		fmt.Printf("Error parsing config: %v\n", err)
		os.Exit(1)
	}

	if err := cfg.Validate(); err != nil {
		fmt.Printf("Configuration validation failed: %v\n", err)
		os.Exit(1)
	}

	srv := server.NewServer(cfg)
	if err := srv.Start(); err != nil {
		fmt.Printf("Server failed: %v\n", err)
		os.Exit(1)
	}
}

func handleInfoCmd(args []string) {
	infoFlagSet := flag.NewFlagSet("info", flag.ExitOnError)
	configFile := infoFlagSet.String("config", "", "Path to the configuration file")
	infoFlagSet.Parse(args)

	if *configFile == "" {
		fmt.Println("Error: --config flag is required")
		os.Exit(1)
	}

	file, err := os.Open(*configFile)
	if err != nil {
		fmt.Printf("Error opening config file: %v\n", err)
		os.Exit(1)
	}
	defer file.Close()

	cfg, err := config.Parse(file)
	if err != nil {
		fmt.Printf("Error parsing config: %v\n", err)
		os.Exit(1)
	}

	fmt.Println("======================================================")
	fmt.Println(" DATOS DE REGISTRO PARA RL PLATFORM")
	fmt.Println("======================================================")
	fmt.Println("Utiliza la siguiente información para registrar este")
	fmt.Println("probe en la plataforma RL:")
	fmt.Println()
	
	fmt.Printf("   - **Código:** %s (Recomendado)\n", cfg.Probe.ID)
	fmt.Printf("   - **Nombre:** Probe %s\n", cfg.Probe.ID)
	
	port := cfg.Server.Port
	if port == 0 {
		port = 8080
	}
	fmt.Printf("   - **Base URL:** http://<IP_ACCESIBLE>:%d\n", port)
	
	fmt.Printf("   - **Probe ID:** %s\n", cfg.Probe.ID)
	fmt.Println("   - **Llaves Configuradas:**")
	if len(cfg.Security.Authentication.Keys) == 0 {
		fmt.Println("       (No hay llaves configuradas)")
	} else {
		for _, key := range cfg.Security.Authentication.Keys {
			status := "Válida"
			if key.ID == "" {
				status = "Inválida (ID faltante)"
			} else if key.Algorithm != "hmac-sha256" && key.Algorithm != "ed25519" {
				status = fmt.Sprintf("Inválida (Algoritmo no soportado: %s)", key.Algorithm)
			} else if key.Algorithm == "hmac-sha256" && key.SecretFile == "" && key.SecretEnv == "" {
				status = "Inválida (Falta secret_file o secret_env)"
			} else if key.Algorithm == "ed25519" && key.PublicKeyFile == "" && key.PublicKeyEnv == "" {
				status = "Inválida (Falta public_key_file o public_key_env)"
			}
			
			fmt.Printf("       - Key ID: %s | Algoritmo: %s | Verificación: %s\n", key.ID, key.Algorithm, status)
		}
	}
	
	fmt.Println("   - **Estado:** Activo")
	fmt.Println("======================================================")
}

func loadConfigFile(configFile string) (*config.Config, error) {
	file, err := os.Open(configFile)
	if err != nil {
		return nil, fmt.Errorf("error opening config file: %w", err)
	}
	defer file.Close()

	cfg, err := config.Parse(file)
	if err != nil {
		return nil, fmt.Errorf("error parsing config: %w", err)
	}
	return cfg, nil
}

func handleEnrollCmd(args []string) {
	enrollFlagSet := flag.NewFlagSet("enroll", flag.ExitOnError)
	rlURL := enrollFlagSet.String("rl-url", "", "Base URL of RL Catalog")
	token := enrollFlagSet.String("token", "", "One-time enrollment token")
	configFile := enrollFlagSet.String("config", "", "Path to the configuration file")
	baseURL := enrollFlagSet.String("base-url", "", "Public base URL of this probe (optional)")
	enrollFlagSet.Parse(args)

	if *rlURL == "" || *token == "" || *configFile == "" {
		fmt.Println("Error: --rl-url, --token, and --config flags are required")
		os.Exit(1)
	}

	cfg, err := loadConfigFile(*configFile)
	if err != nil {
		fmt.Println(err)
		os.Exit(1)
	}

	keyDir := filepath.Dir(*configFile)
	var opts []enrollment.Option
	if *baseURL != "" {
		opts = append(opts, enrollment.WithBaseURL(*baseURL))
	}

	resp, err := enrollment.Enroll(context.Background(), *rlURL, *token, cfg, keyDir, opts...)
	if err != nil {
		fmt.Printf("Enrollment failed: %v\n", err)
		os.Exit(1)
	}

	fmt.Printf("Probe %q enrolled successfully (key_id=%s, expires_at=%s, key_dir=%s)\n",
		cfg.Probe.ID, resp.KeyID, resp.ExpiresAt, keyDir)
}

func handleRotateCmd(args []string) {
	rotateFlagSet := flag.NewFlagSet("rotate", flag.ExitOnError)
	rlURL := rotateFlagSet.String("rl-url", "", "Base URL of RL Catalog")
	configFile := rotateFlagSet.String("config", "", "Path to the configuration file")
	rotateFlagSet.Parse(args)

	if *rlURL == "" || *configFile == "" {
		fmt.Println("Error: --rl-url and --config flags are required")
		os.Exit(1)
	}

	cfg, err := loadConfigFile(*configFile)
	if err != nil {
		fmt.Println(err)
		os.Exit(1)
	}

	keyDir := filepath.Dir(*configFile)
	resp, err := enrollment.Rotate(context.Background(), *rlURL, cfg, keyDir)
	if err != nil {
		fmt.Printf("Key rotation failed: %v\n", err)
		os.Exit(1)
	}

	fmt.Printf("Probe %q key rotated successfully (key_id=%s, key_dir=%s)\n",
		cfg.Probe.ID, resp.KeyID, keyDir)
}

func handleAuditCmd(args []string) {
	if len(args) < 1 {
		fmt.Println("Usage: rl-probe audit export --config <file> [--date YYYYMMDD]")
		os.Exit(1)
	}

	subCmd := args[0]
	if subCmd != "export" {
		fmt.Printf("Unknown audit subcommand: %s\n", subCmd)
		os.Exit(1)
	}

	auditFlagSet := flag.NewFlagSet("export", flag.ExitOnError)
	configFile := auditFlagSet.String("config", "", "Path to the configuration file")
	dateFlag := auditFlagSet.String("date", "", "UTC date in YYYYMMDD format (defaults to today UTC)")
	auditFlagSet.Parse(args[1:])

	if *configFile == "" {
		fmt.Println("Error: --config flag is required")
		os.Exit(1)
	}

	cfg, err := loadConfigFile(*configFile)
	if err != nil {
		fmt.Println(err)
		os.Exit(1)
	}

	if err := cfg.Validate(); err != nil {
		fmt.Printf("Configuration validation failed: %v\n", err)
		os.Exit(1)
	}

	date, err := export.ResolveDate(*dateFlag)
	if err != nil {
		fmt.Printf("Invalid date: %v\n", err)
		os.Exit(1)
	}

	exporter, err := export.NewExporter(cfg.Audit.Export)
	if err != nil {
		fmt.Printf("Failed to initialize audit exporter: %v\n", err)
		os.Exit(1)
	}

	records, err := export.LoadDailyRecords(cfg.Audit.LogDir, date)
	if err != nil {
		fmt.Printf("Failed to load audit records: %v\n", err)
		os.Exit(1)
	}

	if err := exporter.Export(context.Background(), date, records); err != nil {
		fmt.Printf("Audit export failed: %v\n", err)
		os.Exit(1)
	}

	fmt.Printf("Exported %d audit records for %s via %s\n", len(records), date, exporter.Name())
}
