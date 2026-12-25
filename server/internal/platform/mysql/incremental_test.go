package mysql_test

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"strconv"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"staragent/server/internal/document"
	"staragent/server/internal/knowledge"
	"staragent/server/internal/platform/elasticsearch"
	"staragent/server/internal/platform/id"
	"staragent/server/internal/platform/kafka"
	"staragent/server/internal/platform/mysql"
	"staragent/server/internal/platform/pgvector"
	"staragent/server/migrations"
)

type testModel struct{ fail bool }

func (*testModel) Namespace() string { return "test-model" }
func (m *testModel) Embed(ctx context.Context, inputs []string) ([][]float32, error) {
	if m.fail {
		return nil, fmt.Errorf("model unavailable")
	}
	vectors := make([][]float32, len(inputs))
	for i := range inputs {
		vectors[i] = []float32{1, 2}
	}
	return vectors, nil
}

// Run only against disposable databases initialized with the base schema.
func TestReleaseLifecycle(t *testing.T) {
	dsn := os.Getenv("STARAGENT_TEST_MYSQL")
	if dsn == "" {
		t.Skip("requires a disposable MySQL database")
	}
	ctx := t.Context()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	db, err := sql.Open("mysql", dsn)
	check(err)
	defer db.Close()
	check(migrations.Ensure(ctx, db))
	ids, err := id.NewGenerator(2, 2)
	check(err)
	next := func() int64 { v, e := ids.Next(); check(e); return v }
	doc, kb := next(), next()
	_, err = db.Exec("INSERT INTO nexus_agent_knowledge_base(id,base_name) VALUES(?,'test')", kb)
	check(err)
	store := mysql.NewDocumentStore(db, ids)
	catalog := knowledge.NewCatalog(mysql.NewKnowledgeStore(db))
	svc := document.New(ids, catalog, nil, store, nil, nil, false)
	model := &testModel{}
	svc.Engine.Model = model
	if url := os.Getenv("STARAGENT_TEST_ES"); url != "" {
		es, e := elasticsearch.New(ctx, url, "")
		check(e)
		svc.Engine.Targets = append(svc.Engine.Targets, es)
	}
	if dsn := os.Getenv("STARAGENT_TEST_PG"); dsn != "" {
		pg, e := pgvector.New(ctx, dsn)
		check(e)
		defer pg.Close()
		svc.Engine.Targets = append(svc.Engine.Targets, pg)
	}
	var plan, parse int64
	upload := func(rev int64, changed string) {
		parse, plan = next(), next()
		file := document.Document{ID: doc, Name: "policy", OriginalFileName: "policy.txt", FileType: 4, FileHash: changed, Replace: rev > 0, BaseRevision: rev, KnowledgeBaseID: kb, KnowledgeBaseName: "test", ObjectName: changed, ParseStatus: 2, StrategyStatus: 1, IndexStatus: 1}
		task := document.Task{ID: parse, DocumentID: doc, TaskType: 1, TaskStatus: 1, CurrentStage: 1}
		check(store.SaveDocumentTaskLog(ctx, file, task))
		if rev > 0 {
			task.ID = next()
			if store.SaveDocumentTaskLog(ctx, file, task) == nil {
				t.Fatal("concurrent update accepted")
			}
		}
		state, err := store.UploadState(ctx, doc, kb)
		check(err)
		if state.Revision != rev+1 || state.Hash != changed {
			t.Fatal(state)
		}
		check(store.ReplaceParseBlocks(ctx, doc, parse, []document.ParseBlock{
			{BlockNo: 1, SectionPath: "intro", BlockType: "TEXT", Text: "constant", PageRange: strconv.FormatInt(rev+1, 10)},
			{BlockNo: 2, SectionPath: "rules", BlockType: "TEXT", Text: changed},
		}))
		check(store.MarkDocumentParsed(ctx, doc, parse, "file", 12, 12))
		check(store.SaveRecommendedPlan(ctx, document.StrategyPlan{ParseTaskID: parse, ID: plan, DocumentID: doc, Steps: []document.StrategyStep{
			{StepNo: 1, PipelineType: "PARENT", StrategyType: 1, StrategyRole: 1, ExecuteStatus: 1, SourceType: 1},
			{StepNo: 1, PipelineType: "CHILD", StrategyType: 2, StrategyRole: 1, ExecuteStatus: 1, SourceType: 1},
		}}))
		check(store.MarkTaskSucceeded(ctx, parse, 3, time.Now()))
		check(store.ConfirmExistingPlan(ctx, document.ConfirmPlanWrite{DocumentID: doc, PlanID: plan}))
	}
	build := func() int64 {
		task := next()
		check(store.CreateIndexBuild(ctx, document.IndexBuildWrite{TaskID: task, DocumentID: doc, PlanID: plan, SourceParseTaskID: parse}))
		msg := kafka.IndexBuildMessage{DocumentID: doc, TaskID: task, PlanID: plan}
		check(svc.HandleIndexBuild(ctx, msg))
		check(svc.HandleIndexBuild(ctx, msg))
		status, err := store.FindIndexTask(ctx, task)
		check(err)
		if !model.fail && status.TaskStatus != 3 {
			t.Fatal(status)
		}
		if model.fail && status.TaskStatus != 4 {
			t.Fatal(status)
		}
		return task
	}
	verify := func(active int64, want string) {
		t.Helper()
		hits, err := svc.Search(ctx, kb, want, 10)
		check(err)
		found := false
		for _, h := range hits {
			if h.TaskID != strconv.FormatInt(active, 10) {
				t.Fatal("inactive hit", h)
			}
			if h.Text == want {
				found = true
			}
		}
		if !found {
			t.Fatalf("missing %s: %+v", want, hits)
		}
	}
	upload(0, "legacy")
	first := build()
	verify(first, "legacy")
	upload(1, "updated")
	verify(first, "legacy")
	model.fail = true
	build()
	model.fail = false
	verify(first, "legacy")
	second := build()
	verify(second, "updated")
	// T1 and T2 each have two rows but share the unchanged vector.
	var references, unique, currentSources int
	check(db.QueryRow(`SELECT COUNT(*),COUNT(DISTINCT vector_id) FROM nexus_agent_document_chunk WHERE document_id=? AND task_id IN (?,?)`, doc, first, second).Scan(&references, &unique))
	if references != 4 || unique != 3 {
		t.Fatalf("references=%d unique=%d", references, unique)
	}
	check(db.QueryRow(`SELECT COUNT(*) FROM nexus_agent_document_chunk c JOIN nexus_agent_document_block b ON b.document_id=c.document_id
 AND b.task_id=? AND b.block_no=1 WHERE c.task_id=? AND c.chunk_text='constant' AND c.page_range='2'
 AND c.source_block_ids LIKE CONCAT('%', b.id, '%')`, parse, second).Scan(&currentSources))
	if currentSources != 1 {
		t.Fatal("reused chunk did not bind to current parse task")
	}
	for _, target := range svc.Engine.Targets {
		if target.Name() == "pgvector:v1" {
			keys, e := target.Find(ctx, kb, "", []float32{1, 2}, svc.Engine.Namespace(), 10)
			check(e)
			if len(keys) != 3 {
				t.Fatalf("pgvector stored %d assets, want 3", len(keys))
			}
		}
	}

	check(store.CleanIndexes(ctx, svc.Engine.Targets))
	verify(second, "updated")
	info, err := svc.QueryDocumentDetail(ctx, doc)
	check(err)
	if len(info.Releases) != 2 || info.Releases[0].ParentCount != 2 || info.Releases[0].ParentsReused != 1 || info.Releases[0].Embedded != 1 || info.Releases[0].Reused != 1 || info.Releases[0].Removed != 1 {
		t.Fatalf("diff %+v", info.Releases)
	}
	check(store.Activate(ctx, doc, first, second, svc.Engine.Namespace()))
	verify(first, "legacy")
	if store.Activate(ctx, doc, second, second, svc.Engine.Namespace()) == nil {
		t.Fatal("stale activation accepted")
	}
	for i := 0; i < 5; i++ {
		build()
	}
	info, err = svc.QueryDocumentDetail(ctx, doc)
	check(err)
	latest, err := strconv.ParseInt(info.LastIndexTaskID, 10, 64)
	check(err)
	check(store.Activate(ctx, doc, first, latest, svc.Engine.Namespace()))
	check(store.CleanIndexes(ctx, svc.Engine.Targets))
	verify(first, "legacy")
	info, err = svc.QueryDocumentDetail(ctx, doc)
	check(err)
	if len(info.Releases) != 6 || info.Releases[0].ParentsReused != 2 || info.Releases[0].Embedded != 0 {
		t.Fatal(info.Releases)
	}
	check(store.DeleteDocument(ctx, doc))
	hits, err := svc.Search(ctx, kb, "legacy", 10)
	check(err)
	if len(hits) != 0 {
		t.Fatal("deleted document returned")
	}
	check(store.CleanIndexes(ctx, svc.Engine.Targets))
	var n int
	check(db.QueryRow("SELECT count(*) FROM nexus_agent_chunk_asset WHERE document_id=?", doc).Scan(&n))
	if n != 0 {
		t.Fatal("deleted assets not cleaned")
	}
	check(db.QueryRow("SELECT count(*) FROM nexus_agent_parent_split WHERE document_id=?", doc).Scan(&n))
	if n != 0 {
		t.Fatal("deleted split metadata not cleaned")
	}
	for _, target := range svc.Engine.Targets {
		keys, e := target.Find(ctx, kb, "legacy", []float32{1, 2}, svc.Engine.Namespace(), 10)
		check(e)
		if len(keys) > 0 {
			t.Fatal("projection not cleaned")
		}
	}
}
