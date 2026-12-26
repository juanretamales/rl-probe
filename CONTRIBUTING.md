# Contributing to RL Probe

RL Probe is designed to be extensible. If you want to add support for a new data source (e.g., MySQL, Oracle, Snowflake), you just need to implement the `Connector` interface.

## Adding a New Connector

1. **Create the Package:**
   Create a new directory under `internal/connectors/` for your engine.
   ```bash
   mkdir internal/connectors/mysql
   ```

2. **Implement the Interface:**
   Your connector must satisfy the `connectors.Connector` interface defined in `internal/connectors/connector.go`.

   ```go
   package mysql

   import (
       "context"
       "rl-probe/internal/connectors"
       "rl-probe/internal/domain"
   )

   type Connector struct {
       // internal state, db connection, etc.
   }

   func NewConnector(...) *Connector {
       return &Connector{...}
   }

   func (c *Connector) Connect(ctx context.Context) error { ... }
   func (c *Connector) Ping(ctx context.Context) error { ... }
   func (c *Connector) Close() error { ... }
   func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) { ... }
   func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) { ... }
   ```

3. **Error Mapping (Crucial):**
   Never leak raw database errors. You **must** catch driver-specific errors and wrap them in `domain.ProbeError` using `domain.NewError`.
   - Use `domain.ErrConnectivityError` for connection drops.
   - Use `domain.ErrQueryError` for SQL syntax or execution errors.

4. **Scope Filtering:**
   Your implementation of `DiscoverStructures` MUST respect the `effectiveScope`. If the scope limits queries to specific schemas or databases, your SQL queries must include `WHERE schema_name IN (...)` filters based on that scope. Do not retrieve everything and filter in-memory if the database can filter it, but ensuring the data never leaves the DB if not authorized is the priority.

5. **Register in Factory:**
   Open `internal/connectors/factory.go` and add your connector to the switch statement in `Create()`:
   ```go
   case "mysql":
       // initialize mysql connection
       return mysql.NewConnector(db), nil
   ```

6. **Write Unit Tests (TDD):**
   Provide mocks testing the mapping and the scope limits using `go-sqlmock` or similar libraries. DML/DDL execution must be prevented.

Thank you for contributing to the secure data ecosystem!
