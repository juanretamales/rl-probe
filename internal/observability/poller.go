package observability

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	"rl-probe/internal/config"
)

// TargetPinger defines the interface needed by the poller to check a target
type TargetPinger interface {
	Ping(ctx context.Context) error
}

// Poller runs background monitoring for targets
type Poller struct {
	storage *Storage
	targets map[string]TargetPinger
	configs map[string]config.MonitoringConfig
	
	cancelFuncs map[string]context.CancelFunc
	wg          sync.WaitGroup
	mu          sync.Mutex
}

// NewPoller creates a new background poller
func NewPoller(storage *Storage) *Poller {
	return &Poller{
		storage:     storage,
		targets:     make(map[string]TargetPinger),
		configs:     make(map[string]config.MonitoringConfig),
		cancelFuncs: make(map[string]context.CancelFunc),
	}
}

// RegisterTarget adds a target to be polled
func (p *Poller) RegisterTarget(targetID string, pinger TargetPinger, cfg config.MonitoringConfig) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.targets[targetID] = pinger
	p.configs[targetID] = cfg
}

// Start begins the polling loops
func (p *Poller) Start() {
	p.mu.Lock()
	defer p.mu.Unlock()

	for targetID, cfg := range p.configs {
		if !cfg.Enabled {
			continue
		}

		duration, err := time.ParseDuration(cfg.Interval)
		if err != nil || duration < time.Second {
			duration = 30 * time.Second // default
		}
		
		retentionDays := cfg.RetentionDays
		if retentionDays <= 0 {
			retentionDays = 7
		}

		ctx, cancel := context.WithCancel(context.Background())
		p.cancelFuncs[targetID] = cancel

		p.wg.Add(1)
		go p.pollLoop(ctx, targetID, duration, retentionDays)
	}
}

// UpdateConfig updates the monitoring configuration for a target and restarts its loop
func (p *Poller) UpdateConfig(targetID string, enabled bool, interval string) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	cfg, exists := p.configs[targetID]
	if !exists {
		return fmt.Errorf("target %s not registered in poller", targetID)
	}

	// Cancel existing loop if running
	if cancel, ok := p.cancelFuncs[targetID]; ok {
		cancel()
		delete(p.cancelFuncs, targetID)
	}

	cfg.Enabled = enabled
	if interval != "" {
		cfg.Interval = interval
	}
	p.configs[targetID] = cfg

	if !cfg.Enabled {
		return nil
	}

	duration, err := time.ParseDuration(cfg.Interval)
	if err != nil || duration < time.Second {
		duration = 30 * time.Second // default
	}

	retentionDays := cfg.RetentionDays
	if retentionDays <= 0 {
		retentionDays = 7
	}

	ctx, cancel := context.WithCancel(context.Background())
	p.cancelFuncs[targetID] = cancel

	p.wg.Add(1)
	go p.pollLoop(ctx, targetID, duration, retentionDays)

	return nil
}

// Stop gracefully halts all polling loops
func (p *Poller) Stop() {
	p.mu.Lock()
	for _, cancel := range p.cancelFuncs {
		cancel()
	}
	p.mu.Unlock()
	
	p.wg.Wait()
}

func (p *Poller) pollLoop(ctx context.Context, targetID string, interval time.Duration, retentionDays int) {
	defer p.wg.Done()
	
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	
	// Perform an initial cleanup
	_ = p.storage.Cleanup(targetID, retentionDays)

	// Clean up once a day
	cleanupTicker := time.NewTicker(24 * time.Hour)
	defer cleanupTicker.Stop()

	// Initial ping
	p.pingTarget(targetID)

	for {
		select {
		case <-ctx.Done():
			return
		case <-cleanupTicker.C:
			_ = p.storage.Cleanup(targetID, retentionDays)
		case <-ticker.C:
			p.pingTarget(targetID)
		}
	}
}

func (p *Poller) pingTarget(targetID string) {
	p.mu.Lock()
	pinger, exists := p.targets[targetID]
	p.mu.Unlock()

	if !exists {
		return
	}

	start := time.Now()
	
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err := pinger.Ping(ctx)
	latency := time.Since(start).Seconds() * 1000.0

	rec := MetricRecord{
		Timestamp: time.Now().UTC().Format(time.RFC3339),
		TargetID:  targetID,
		IsUp:      err == nil,
		LatencyMs: float64(latency),
	}

	if err != nil {
		rec.Error = err.Error()
	}

	if err := p.storage.Write(rec); err != nil {
		log.Printf("[Poller] failed to write metrics for %s: %v", targetID, err)
	}
}
