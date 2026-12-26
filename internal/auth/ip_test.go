package auth_test

import (
	"testing"

	"rl-probe/internal/auth"
)

func TestIPAllowlist_Valid(t *testing.T) {
	allowlist := []string{
		"10.20.30.15/32",
		"192.168.1.0/24",
	}

	filter, err := auth.NewIPFilter(allowlist)
	if err != nil {
		t.Fatalf("failed to create filter: %v", err)
	}

	validIPs := []string{
		"10.20.30.15",
		"192.168.1.100",
		"192.168.1.254",
	}

	for _, ip := range validIPs {
		if !filter.IsAllowed(ip) {
			t.Errorf("expected IP %s to be allowed", ip)
		}
	}
}

func TestIPAllowlist_Invalid(t *testing.T) {
	allowlist := []string{
		"10.20.30.15/32",
		"192.168.1.0/24",
	}

	filter, err := auth.NewIPFilter(allowlist)
	if err != nil {
		t.Fatalf("failed to create filter: %v", err)
	}

	invalidIPs := []string{
		"10.20.30.16",
		"192.168.2.100",
		"8.8.8.8",
		"invalid-ip",
	}

	for _, ip := range invalidIPs {
		if filter.IsAllowed(ip) {
			t.Errorf("expected IP %s to be denied", ip)
		}
	}
}

func TestIPAllowlist_InvalidCIDR(t *testing.T) {
	allowlist := []string{
		"10.20.30.15/invalid",
	}

	_, err := auth.NewIPFilter(allowlist)
	if err == nil {
		t.Fatal("expected error when creating filter with invalid CIDR")
	}
}
