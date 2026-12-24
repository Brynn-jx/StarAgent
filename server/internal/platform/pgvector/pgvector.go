// Package pgvector stores immutable, content-addressed chunk vectors.
package pgvector

import (
	"context"
	"database/sql"
	"encoding/json"
	"github.com/lib/pq"
	"staragent/server/internal/document"
)

type Store struct{ db *sql.DB }

func New(ctx context.Context, dsn string) (*Store, error) {
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, err
	}
	_, err = db.ExecContext(ctx, `CREATE EXTENSION IF NOT EXISTS vector;
 CREATE TABLE IF NOT EXISTS staragent_assets (
 asset_id text PRIMARY KEY, kb bigint NOT NULL, doc bigint NOT NULL, space text NOT NULL, embedding vector NOT NULL
 );
 CREATE INDEX IF NOT EXISTS staragent_scope ON staragent_assets(kb,space);
 CREATE INDEX IF NOT EXISTS staragent_doc ON staragent_assets(doc)`)
	if err != nil {
		db.Close()
		return nil, err
	}
	return &Store{db}, nil
}
func (s *Store) Close() error { return s.db.Close() }
func (s *Store) Name() string { return "pgvector:v1" }
func (s *Store) Put(ctx context.Context, kb, doc int64, space string, assets []document.Asset) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, a := range assets {
		v, err := json.Marshal(a.Vector)
		if err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, "INSERT INTO staragent_assets(asset_id,kb,doc,space,embedding) VALUES ($1,$2,$3,$4,$5::vector) ON CONFLICT DO NOTHING", a.ID, kb, doc, space, string(v)); err != nil {
			return err
		}
	}
	return tx.Commit()
}
func (s *Store) Find(ctx context.Context, kb int64, _ string, v []float32, space string, n int) ([]string, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, `SELECT asset_id FROM staragent_assets WHERE kb=$1 AND space=$2
 ORDER BY embedding <=> $3::vector,asset_id LIMIT $4`, kb, space, string(b), n)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	ids := []string{}
	for rows.Next() {
		var key string
		if err = rows.Scan(&key); err != nil {
			return nil, err
		}
		ids = append(ids, key)
	}
	return ids, rows.Err()
}
func (s *Store) Prune(ctx context.Context, id int64, keep []string) error {
	_, err := s.db.ExecContext(ctx, "DELETE FROM staragent_assets WHERE doc=$1 AND NOT(asset_id=ANY($2::text[]))", id, pq.Array(append([]string{}, keep...)))
	return err
}
