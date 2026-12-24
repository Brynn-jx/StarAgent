// Command chat is the HTTP entrypoint for the StarAgent backend.
package main

import (
	"context"
	"database/sql"
	"log"
	"net/http"
	"os"
	"path/filepath"

	_ "github.com/go-sql-driver/mysql"
	"gopkg.in/yaml.v3"

	"staragent/server/internal/auth"
	"staragent/server/internal/document"
	httpauth "staragent/server/internal/httpapi/auth"
	"staragent/server/internal/httpapi/manage"
	"staragent/server/internal/knowledge"
	"staragent/server/internal/modelclient"
	"staragent/server/internal/platform/id"
	"staragent/server/internal/platform/kafka"
	appmysql "staragent/server/internal/platform/mysql"
	"staragent/server/internal/platform/objectstore"
	"staragent/server/internal/ragtools"
	"staragent/server/migrations"
)

func main() {
	if err := serve(); err != nil {
		log.Fatal(err)
	}
}

type fileConfig struct {
	Server struct {
		Addr string `yaml:"addr"`
	} `yaml:"server"`
	MySQL struct {
		DSN string `yaml:"dsn"`
	} `yaml:"mysql"`
	Kafka       kafka.Config       `yaml:"kafka"`
	ObjectStore objectstore.Config `yaml:"objectstore"`
	RagTools    ragtools.Config    `yaml:"ragtools"`
	Model       modelclient.Config `yaml:"model"`
	AdminAuth   auth.Config        `yaml:"adminAuth"`
}

// serve 监听 127.0.0.1:9083，并注册 POST /admin/auth/login。
func serve() error {
	data, err := os.ReadFile(filepath.Join("config", "config.yaml"))
	if err != nil {
		return err
	}
	var cfg fileConfig
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return err
	}
	db, err := sql.Open("mysql", cfg.MySQL.DSN)
	if err != nil {
		return err
	}
	defer db.Close()
	if err := db.Ping(); err != nil {
		return err
	}
	if err = migrations.Ensure(context.Background(), db); err != nil {
		return err
	}
	ids, err := id.NewGenerator(1, 1)
	if err != nil {
		return err
	}
	objects, err := objectstore.New(cfg.ObjectStore)
	if err != nil {
		return err
	}
	catalog := knowledge.NewCatalog(appmysql.NewKnowledgeStore(db))
	records := appmysql.NewDocumentStore(db, ids)
	parser, err := ragtools.New(cfg.RagTools)
	if err != nil {
		return err
	}
	queue, err := kafka.New(cfg.Kafka)
	if err != nil {
		return err
	}
	defer queue.Close()
	indexCfg := cfg.Kafka.IndexConfig()
	indexQueue, err := kafka.New(indexCfg)
	if err != nil {
		return err
	}
	defer indexQueue.Close()
	consumer, err := kafka.NewConsumer(cfg.Kafka)
	if err != nil {
		return err
	}
	indexConsumer, err := kafka.NewConsumer(indexCfg)
	if err != nil {
		return err
	}
	models := modelclient.New(cfg.Model)
	uploadService := document.New(ids, catalog, objects, records, queue, parser, models.Available()).WithIndex(indexQueue, models)
	closeEngine, err := configureEngine(context.Background(), uploadService)
	if err != nil {
		return err
	}
	defer closeEngine()
	go records.Maintain(context.Background(), uploadService)
	go func() {
		if err := consumer.Run(context.Background(), uploadService.HandleParseRoute); err != nil {
			log.Printf("解析消费者退出: %v", err)
		}
	}()
	go func() {
		if err := indexConsumer.RunIndex(context.Background(), uploadService.HandleIndexBuild); err != nil {
			log.Printf("索引构建消费者退出: %v", err)
		}
	}()
	admin := auth.New(cfg.AdminAuth)
	http.HandleFunc("/admin/auth/login", httpauth.Login(admin))
	mux := http.NewServeMux()
	http.Handle("/manage/", admin.RequireAdmin(mux))
	mux.HandleFunc("POST /manage/document/index/activate", manage.Activate(uploadService))
	mux.HandleFunc("POST /manage/document/page/query", manage.DocumentPage(uploadService))
	mux.HandleFunc("POST /manage/document/delete", manage.DeleteDocument(uploadService))
	mux.HandleFunc("POST /manage/knowledge/search", manage.Search(uploadService))
	mux.HandleFunc("POST /manage/document/upload", manage.Upload(uploadService))
	mux.HandleFunc("POST /manage/document/detail/query", manage.QueryDocumentDetail(uploadService))
	mux.HandleFunc("POST /manage/document/parse-route/progress/query", manage.QueryParseProgress(uploadService))
	mux.HandleFunc("POST /manage/document/task/log/query", manage.QueryTaskLogs(uploadService))
	mux.HandleFunc("POST /manage/document/strategy/plan/query", manage.QueryStrategyPlan(uploadService))
	mux.HandleFunc("POST /manage/document/strategy/confirm", manage.ConfirmStrategy(uploadService))
	mux.HandleFunc("POST /manage/document/strategy/recommend", manage.Rerecommend(uploadService))
	mux.HandleFunc("POST /manage/document/parse/retry", manage.Reparse(uploadService))
	mux.HandleFunc("POST /manage/document/index/build", manage.BuildIndex(uploadService))
	mux.HandleFunc("POST /manage/document/index/build/progress/query", manage.QueryIndexBuildProgress(uploadService))
	mux.HandleFunc("POST /manage/document/chunk/query", manage.QueryDocumentChunks(uploadService))
	mux.HandleFunc("POST /manage/document/chunk/detail/query", manage.QueryDocumentChunkDetail(uploadService))
	mux.HandleFunc("POST /manage/knowledge/base/list", manage.ListKnowledgeBases(catalog))
	return http.ListenAndServe(cfg.Server.Addr, nil)
}
