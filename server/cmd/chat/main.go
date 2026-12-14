// Command chat is the HTTP entrypoint for the StarAgent backend.
package main

import (
	"database/sql"
	"log"
	"net/http"
	"os"
	"path/filepath"


	"gopkg.in/yaml.v3"
	_ "github.com/go-sql-driver/mysql"


	"staragent/server/internal/auth"
	"staragent/server/internal/document"
	"staragent/server/internal/knowledge"
	httpauth "staragent/server/internal/httpapi/auth"
	"staragent/server/internal/httpapi/manage"
	"staragent/server/internal/platform/id"
	"staragent/server/internal/platform/kafka"
	appmysql "staragent/server/internal/platform/mysql"
	"staragent/server/internal/platform/objectstore"
	"staragent/server/internal/platform/kafka"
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
	Kafka kafka.Config `yaml:"kafka"`
	ObjectStore objectstore.Config `yaml:"objectstore"`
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
	queue, err := kafka.New(cfg.Kafka)
	if err != nil {
		return err
	}
	defer queue.Close()
	uploadService := document.New(ids, catalog, objects, records, queue)
	http.HandleFunc("/admin/auth/login", httpauth.Login(auth.New(cfg.AdminAuth)))
	http.HandleFunc("/manage/document/upload", manage.Upload(uploadService))
	http.HandleFunc("/manage/knowledge/base/list", manage.ListKnowledgeBases(catalog))
	return http.ListenAndServe(cfg.Server.Addr, nil)
}
