// Package migrations installs the additive tables used by incremental indexing.
package migrations

import (
	"context"
	"database/sql"
	_ "embed"
	"strings"
)

//go:embed 001_incremental.sql
var base string

//go:embed 002_parent_split.sql
var splits string

func Ensure(ctx context.Context, db *sql.DB) error {
	for _, stmt := range strings.Split(base+"\n"+splits, ";") {
		if strings.TrimSpace(stmt) != "" {
			if _, err := db.ExecContext(ctx, stmt); err != nil {
				return err
			}
		}
	}
	return nil
}
