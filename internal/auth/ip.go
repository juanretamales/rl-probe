package auth

import (
	"fmt"
	"net"
)

// IPFilter manages a list of allowed CIDRs and validates IPs against them.
type IPFilter struct {
	allowedNetworks []*net.IPNet
}

// NewIPFilter creates a new IPFilter based on a list of CIDR strings.
func NewIPFilter(allowlist []string) (*IPFilter, error) {
	networks := make([]*net.IPNet, 0, len(allowlist))

	for _, cidr := range allowlist {
		_, network, err := net.ParseCIDR(cidr)
		if err != nil {
			return nil, fmt.Errorf("invalid CIDR %s: %w", cidr, err)
		}
		networks = append(networks, network)
	}

	return &IPFilter{allowedNetworks: networks}, nil
}

// IsAllowed returns true if the provided IP string is within any of the allowed CIDRs.
func (f *IPFilter) IsAllowed(ipStr string) bool {
	ip := net.ParseIP(ipStr)
	if ip == nil {
		return false
	}

	for _, network := range f.allowedNetworks {
		if network.Contains(ip) {
			return true
		}
	}

	return false
}
