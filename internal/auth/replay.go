package auth

import (
	"fmt"
	"sync"
	"time"

	"rl-probe/internal/domain"
)

// ReplayProtection manages timestamp and nonce validation
type ReplayProtection struct {
	maxSkewSeconds int64
	seenNonces     map[string]int64
	mu             sync.Mutex
}

// NewReplayProtection creates a new ReplayProtection instance
func NewReplayProtection(maxSkewSeconds int64) *ReplayProtection {
	return &ReplayProtection{
		maxSkewSeconds: maxSkewSeconds,
		seenNonces:     make(map[string]int64),
	}
}

// Validate checks if the timestamp is within the allowed window and the nonce hasn't been used.
func (rp *ReplayProtection) Validate(timestamp int64, nonce string) error {
	now := time.Now().Unix()
	
	// Check if timestamp is too old
	if timestamp < now-rp.maxSkewSeconds {
		return domain.NewError(domain.ErrAuthenticationFailed, "timestamp is too old", nil)
	}
	
	// Check if timestamp is too far in the future
	if timestamp > now+rp.maxSkewSeconds {
		return domain.NewError(domain.ErrAuthenticationFailed, "timestamp is in the future", nil)
	}

	rp.mu.Lock()
	defer rp.mu.Unlock()

	// Clean up old nonces to prevent memory leak (simple approach for V1)
	// This could be optimized to run periodically rather than on every check
	for n, ts := range rp.seenNonces {
		if ts < now-rp.maxSkewSeconds {
			delete(rp.seenNonces, n)
		}
	}

	if _, exists := rp.seenNonces[nonce]; exists {
		return domain.NewError(domain.ErrAuthenticationFailed, fmt.Sprintf("nonce %s has already been used", nonce), nil)
	}

	rp.seenNonces[nonce] = timestamp

	return nil
}
