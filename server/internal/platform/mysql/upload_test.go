package mysql_test

import (
	"context"
	"database/sql"
	"os"
	"strconv"
	"testing"

	"staragent/server/internal/document"
	"staragent/server/internal/knowledge"
	"staragent/server/internal/platform/id"
	"staragent/server/internal/platform/kafka"
	"staragent/server/internal/platform/mysql"
	"staragent/server/internal/platform/objectstore"
	"staragent/server/internal/ragtools"
	"staragent/server/migrations"
)

type memoryIO struct {
	uploads int
	parse   kafka.ParseRouteMessage
	build   kafka.IndexBuildMessage
}

func (m *memoryIO) SendParseRoute(ctx context.Context, v kafka.ParseRouteMessage) error {
	m.parse = v
	return nil
}
func (m *memoryIO) SendIndexBuild(ctx context.Context, v kafka.IndexBuildMessage) error {
	m.build = v
	return nil
}
func (m *memoryIO) UploadOriginal(ctx context.Context, id int64, name, mime string, data []byte) (objectstore.StoredObject, error) {
	m.uploads++
	return objectstore.StoredObject{BucketName: "local", ObjectName: string(data)}, nil
}
func (*memoryIO) RemoveOriginal(context.Context, objectstore.StoredObject) error { return nil }
func (*memoryIO) UploadParsedText(ctx context.Context, id int64, text string) (string, error) {
	return strconv.FormatInt(id, 10), nil
}
func (*memoryIO) DownloadOriginal(ctx context.Context, key string) ([]byte, error) {
	return []byte(key), nil
}
func (*memoryIO) Parse(ctx context.Context, req ragtools.ParseRequest) (ragtools.ParseResult, error) {
	return ragtools.ParseResult{ParsedText: req.ContentBase64, Blocks: []ragtools.ParseBlock{
		{BlockNo: 1, BlockType: "TEXT", Text: req.ContentBase64},
	}}, nil
}
func TestUploadAutoPublish(t *testing.T) {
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
	ids, err := id.NewGenerator(3, 2)
	check(err)
	kb, err := ids.Next()
	check(err)
	_, err = db.Exec("INSERT INTO nexus_agent_knowledge_base(id,base_name) VALUES(?,'test')", kb)
	check(err)
	store := mysql.NewDocumentStore(db, ids)
	io := new(memoryIO)
	svc := document.New(ids, knowledge.NewCatalog(mysql.NewKnowledgeStore(db)), io, store, io, io, false).WithIndex(io, nil)
	meta := document.UploadMeta{KnowledgeBaseID: strconv.FormatInt(kb, 10)}
	file := document.File{Name: "test.txt", Bytes: []byte("first")}
	first, err := svc.Upload(ctx, file, meta)
	check(err)
	check(svc.HandleParseRoute(ctx, io.parse))
	doc := io.parse.DocumentID
	state, err := store.FindIndexDocument(ctx, doc)
	check(err)
	check(store.ConfirmExistingPlan(ctx, document.ConfirmPlanWrite{DocumentID: doc, PlanID: state.CurrentPlanID}))
	_, err = svc.BuildIndex(ctx, doc, state.CurrentPlanID, 0)
	check(err)
	check(svc.HandleIndexBuild(ctx, io.build))
	original := io.build
	meta.DocumentID, meta.BaseRevision, meta.AutoBuild = first.DocumentID, &first.Revision, true
	meta.MetadataJSON = `{"team":"search"}`
	same, err := svc.Upload(ctx, file, meta)
	check(err)
	var team string
	check(db.QueryRow("SELECT JSON_UNQUOTE(JSON_EXTRACT(metadata_json,'$.team')) FROM nexus_agent_document WHERE id=?", doc).Scan(&team))
	if team != "search" {
		t.Fatal("metadata update ignored")
	}
	if !same.Unchanged || io.uploads != 1 {
		t.Fatal("identical file was uploaded")
	}
	file.Bytes = []byte("second")
	second, err := svc.Upload(ctx, file, meta)
	check(err)
	if second.Revision != 2 || second.DocumentID != first.DocumentID {
		t.Fatal(second)
	}
	check(svc.HandleParseRoute(ctx, io.parse))
	if io.build == original {
		t.Fatal("auto-build was not queued")
	}
	check(svc.HandleIndexBuild(ctx, io.build))
	check(svc.HandleIndexBuild(ctx, original))
	info, err := svc.QueryDocumentDetail(ctx, doc)
	check(err)
	if len(info.Releases) != 2 || !info.Releases[0].Active || info.Releases[0].Revision != 2 {
		t.Fatalf("unexpected releases %+v", info.Releases)
	}
	file.Bytes = []byte("stale")
	if _, err = svc.Upload(ctx, file, meta); err == nil || io.uploads != 2 {
		t.Fatal("stale update accepted")
	}
	page, err := svc.Page(ctx, "test.txt", 1, 10)
	check(err)
	if len(page.Records) == 0 || page.Records[0].DocumentID != first.DocumentID {
		t.Fatal(page)
	}
	check(store.DeleteDocument(ctx, doc))
}
