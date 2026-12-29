package config

import (
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	DatabaseConnectTimeout         = 5 * time.Second
	DatabaseStatementTimeout       = 10 * time.Second
	DatabaseLockTimeout            = 5 * time.Second
	DatabaseIdleInTxSessionTimeout = 15 * time.Second
)

// NewPGXPoolConfig parses databaseURL and enforces bounded connect and server-side
// statement/lock timeouts so a stalled database never pins API handlers indefinitely.
func NewPGXPoolConfig(databaseURL string) (*pgxpool.Config, error) {
	cfg, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		return nil, fmt.Errorf("parse DATABASE_URL: %w", err)
	}
	cfg.ConnConfig.ConnectTimeout = DatabaseConnectTimeout
	if cfg.ConnConfig.RuntimeParams == nil {
		cfg.ConnConfig.RuntimeParams = make(map[string]string)
	}
	cfg.ConnConfig.RuntimeParams["statement_timeout"] = DatabaseStatementTimeout.String()
	cfg.ConnConfig.RuntimeParams["lock_timeout"] = DatabaseLockTimeout.String()
	cfg.ConnConfig.RuntimeParams["idle_in_transaction_session_timeout"] = DatabaseIdleInTxSessionTimeout.String()
	return cfg, nil
}
