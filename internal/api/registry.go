package api

import (
	"rl-probe/internal/connectors"
)

// ConnectorRegistry manages active database connections
type ConnectorRegistry interface {
	GetConnector(targetID string) (connectors.Connector, error)
}

// SimpleRegistry is a basic map-based registry
type SimpleRegistry struct {
	connectors map[string]connectors.Connector
}

func NewSimpleRegistry() *SimpleRegistry {
	return &SimpleRegistry{
		connectors: make(map[string]connectors.Connector),
	}
}

func (r *SimpleRegistry) Register(targetID string, c connectors.Connector) {
	r.connectors[targetID] = c
}

func (r *SimpleRegistry) GetConnector(targetID string) (connectors.Connector, error) {
	c, ok := r.connectors[targetID]
	if !ok {
		return nil, nil // or an error
	}
	return c, nil
}
