package server

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"rl-probe/internal/api"
	"rl-probe/internal/audit"
	"rl-probe/internal/config"
	"rl-probe/internal/observability"
	"rl-probe/internal/policy"

	_ "rl-probe/docs"
	httpSwagger "github.com/swaggo/http-swagger/v2"
)

// OmittedTarget represents a target that could not be loaded and was skipped
type OmittedTarget struct {
	ID        string
	Connector string
	Reason    error
}

// Server represents the HTTP server for RL Probe
type Server struct {
	httpServer     *http.Server
	config         *config.Config
	engine         *policy.Engine
	registry       api.ConnectorRegistry
	logger         *audit.Logger
	poller         *observability.Poller
	omittedTargets []OmittedTarget
	closers        []io.Closer
}

// NewServer initializes a new Server instance with routes and middlewares
func NewServer(cfg *config.Config) *Server {
	mux := http.NewServeMux()

	// Register Health Check endpoints (no auth required)
	minRL := cfg.Probe.MinRLVersion
	if minRL == "" {
		minRL = "1.0.0"
	}
	cfgVer := cfg.ConfigVersion
	if cfgVer == "" {
		cfgVer = "1"
	}
	mux.Handle("/v1/health/live", api.LiveHandler())
	mux.Handle("/v1/health/ready", api.ReadyHandlerWithInfo(minRL, cfgVer))

	// Security Middleware
	secMiddleware, err := NewSecurityMiddleware(cfg)
	if err != nil {
		// In a real app we'd return error from NewServer, but for now panicking or logging is fine for this demo phase.
		panic(fmt.Sprintf("failed to init security middleware: %v", err))
	}

	// Audit Logger (Writing to MultiWriter)
	var logWriter io.Writer = os.Stdout
	var shadowWriter io.Writer = nil
	var initialSig string = ""
	var closers []io.Closer
	
	if fileWriter, err := audit.NewDailyFileWriter(cfg.Audit.LogDir, "audit_%s.log"); err == nil {
		logWriter = io.MultiWriter(os.Stdout, fileWriter)
		closers = append(closers, fileWriter)
	} else {
		fmt.Printf("Warning: failed to initialize daily audit log file: %v\n", err)
	}
	
	if shadowWriterTmp, err := audit.NewDailyFileWriter(cfg.Audit.ShadowDir, "shadow_%s.sig"); err == nil {
		shadowWriter = shadowWriterTmp
		closers = append(closers, shadowWriterTmp)
	} else {
		fmt.Printf("Warning: failed to initialize daily shadow log file: %v\n", err)
	}
	
	auditLogger := audit.NewLogger(logWriter, shadowWriter, initialSig, cfg.Audit.Mode, cfg.Audit.FailureMode)
	auditLogger.SetCapabilityFailureModes(cfg.Audit.CapabilityFailureModes)

	// Registry & Connector Factory
	registry := api.NewSimpleRegistry()
	factory := NewConnectorFactoryWithOptions(cfg.Probe.EnableBetaConnectors)
	
	// Observability Storage & Poller
	storage := observability.NewStorage("metrics_data")
	poller := observability.NewPoller(storage)

	var loadedTargets []config.TargetConfig
	var omittedTargets []OmittedTarget

	for _, targetCfg := range cfg.Targets {
		connector, err := factory.Create(targetCfg)
		if err != nil {
			fmt.Printf("Error: target '%s' (%s) could not be loaded: %v (omitting target)\n", targetCfg.ID, targetCfg.Connector, err)
			omittedTargets = append(omittedTargets, OmittedTarget{
				ID:        targetCfg.ID,
				Connector: targetCfg.Connector,
				Reason:    err,
			})
			continue
		}
		if config.IsBetaConnector(targetCfg.Connector) {
			fmt.Printf("Warning: el conector [%s] (target '%s') se encuentra en BETA; si funciona o encuentras algun bug por favor reportarlo al repositorio.\n", targetCfg.Connector, targetCfg.ID)
		}
		registry.Register(targetCfg.ID, connector)
		
		// Register target into the background poller
		poller.RegisterTarget(targetCfg.ID, connector, targetCfg.Monitoring)
		loadedTargets = append(loadedTargets, targetCfg)
	}

	// Keep only successfully loaded targets active in the config
	cfg.Targets = loadedTargets

	engine := policy.NewEngine(cfg)

	// Observability Endpoint
	mux.HandleFunc("/v1/info", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{"service": "rl-probe", "version": "1.0.0", "status": "running"}`))
	})

	// Swagger Docs Endpoint
	mux.Handle("/swagger/", httpSwagger.Handler(
		httpSwagger.URL("/swagger/doc.json"), // The url pointing to API definition
	))

	// Register authenticated /v1/ endpoints wrapped with SecurityMiddlewares
	mux.Handle("/v1/targets", secMiddleware.RequireAuth(api.TargetsHandler(engine)))
	mux.Handle("/v1/settings", secMiddleware.RequireAuth(api.SettingsHandler(cfg)))
	queryOpts := api.QueryOptions{
		DefaultPageSize: cfg.Limits.DefaultPageSize,
		MaxPageSize:     cfg.Limits.MaxPageSize,
		Limiter:         api.NewQueryLimiter(cfg.Limits.MaxConcurrentQueries),
	}
	mux.Handle("/v1/query", secMiddleware.RequireAuth(api.QueryHandlerWithOptions(engine, auditLogger, registry, queryOpts)))
	mux.Handle("/v1/users", secMiddleware.RequireAuth(api.UsersHandlerWithOptions(engine, auditLogger, registry, queryOpts)))
	mux.Handle("/v1/logs", secMiddleware.RequireAuth(api.AuditLogsHandler(cfg)))
	mux.Handle("/v1/targets/", secMiddleware.RequireAuth(api.MetricsHandler(storage, poller, cfg))) // Catch-all for /v1/targets/{id}/metrics

	address := fmt.Sprintf("%s:%d", cfg.Server.ListenAddress, cfg.Server.Port)

	rootHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		if cfg.Probe.ID != "" {
			ctx = context.WithValue(ctx, "probe_id", cfg.Probe.ID)
		}
		mux.ServeHTTP(w, r.WithContext(ctx))
	})

	httpServer := &http.Server{
		Addr:         address,
		Handler:      rootHandler,
		ReadTimeout:  15 * time.Second,
		WriteTimeout: 15 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	return &Server{
		httpServer:     httpServer,
		config:         cfg,
		engine:         engine,
		registry:       registry,
		logger:         auditLogger,
		poller:         poller,
		omittedTargets: omittedTargets,
		closers:        closers,
	}
}

// OmittedTargets returns the targets that failed to load
func (s *Server) OmittedTargets() []OmittedTarget {
	return s.omittedTargets
}

// Close releases resources held by the server
func (s *Server) Close() {
	if s.logger != nil {
		s.logger.Close()
	}
	for _, c := range s.closers {
		_ = c.Close()
	}
	if s.poller != nil {
		s.poller.Stop()
	}
}

// Start begins listening and serving HTTP requests
func (s *Server) Start() error {
	fmt.Println("=========================================")
	fmt.Println(" RL Probe (v1.0.0) is running!")
	fmt.Println("=========================================")
	fmt.Println()
	fmt.Println(" Settings loaded:")
	fmt.Printf("   - Audit Mode: %s\n", s.config.Audit.Mode)
	fmt.Printf("   - Auth Mode: %s\n", s.config.Security.Authentication.Mode)
	fmt.Printf("   - Allowed Sources: %v\n", s.config.Security.AllowedSources)
	fmt.Println()
	
	host := s.config.Server.ListenAddress
	if host == "0.0.0.0" || host == "" {
		host = "localhost"
	}
	fmt.Printf(" Swagger UI: http://%s:%d/swagger/index.html\n", host, s.config.Server.Port)
	fmt.Println()
	
	// Group targets by connector to print a summary
	targetsByConnector := make(map[string][]config.TargetConfig)
	for _, t := range s.config.Targets {
		targetsByConnector[t.Connector] = append(targetsByConnector[t.Connector], t)
	}

	if len(targetsByConnector) > 0 {
		fmt.Println(" Loaded Targets:")
		for connector, targets := range targetsByConnector {
			fmt.Printf("   [%s]\n", connector)
			for _, t := range targets {
				thost := t.Host
				if thost == "" {
					thost = "localhost"
				}
				fmt.Printf("     - %s: user:***@%s:%d\n", t.ID, thost, t.Port)
			}
		}
		fmt.Println()
	}

	if len(s.omittedTargets) > 0 {
		fmt.Println(" Omitted Targets (Unsupported or Error):")
		for _, o := range s.omittedTargets {
			fmt.Printf("   - %s (%s): %v\n", o.ID, o.Connector, o.Reason)
		}
		fmt.Println()
	}

	// Start background poller
	s.poller.Start()

	errChan := make(chan error, 1)
	go func() {
		errChan <- s.httpServer.ListenAndServe()
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, os.Interrupt, syscall.SIGTERM)

	select {
	case err := <-errChan:
		return err
	case <-quit:
		fmt.Println("\nShutting down server gracefully...")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	if err := s.httpServer.Shutdown(ctx); err != nil {
		fmt.Printf("Server forced to shutdown: %v\n", err)
	}

	fmt.Println("Flushing audit logs and releasing resources...")
	s.Close()
	
	fmt.Println("Server exited properly")

	return nil
}
