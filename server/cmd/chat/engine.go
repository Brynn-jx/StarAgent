package main

import (
	"context"
	"fmt"
	"os"
	"staragent/server/internal/document"
	"staragent/server/internal/modelclient"
	"staragent/server/internal/platform/elasticsearch"
	"staragent/server/internal/platform/pgvector"
	"strconv"
)

// External projections are opt-in. Unconfigured development installations use
// the published MySQL text manifest, without sending document data off-host.
func configureEngine(ctx context.Context, s *document.Service) (func(), error) {
	closeDB := func() {}
	if addr := os.Getenv("STARAGENT_ES_URL"); addr != "" {
		store, err := elasticsearch.New(ctx, addr, os.Getenv("STARAGENT_ES_API_KEY"))
		if err != nil {
			return nil, err
		}
		s.Engine.Targets = append(s.Engine.Targets, store)
	}
	url, dsn := os.Getenv("STARAGENT_EMBED_URL"), os.Getenv("STARAGENT_PG_DSN")
	if url != "" || dsn != "" {
		dim, _ := strconv.Atoi(os.Getenv("STARAGENT_EMBED_DIM"))
		model := os.Getenv("STARAGENT_EMBED_MODEL")
		if url == "" || dsn == "" || model == "" || dim < 1 {
			return nil, fmt.Errorf("请同时配置 STARAGENT_EMBED_URL、STARAGENT_EMBED_DIM、STARAGENT_EMBED_MODEL 和 STARAGENT_PG_DSN")
		}
		store, err := pgvector.New(ctx, dsn)
		if err != nil {
			return nil, err
		}
		closeDB = func() { store.Close() }
		s.Engine.Model = &modelclient.Embeddings{URL: url, Token: os.Getenv("STARAGENT_EMBED_KEY"), Model: model, Version: os.Getenv("STARAGENT_EMBED_VERSION"), Dimensions: dim}
		s.Engine.Targets = append(s.Engine.Targets, store)
	}
	return closeDB, nil
}
