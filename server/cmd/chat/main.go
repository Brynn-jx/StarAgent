// Command chat is the HTTP entrypoint for the StarAgent backend.
package main

import (
	"log"
	"net/http"
	"path/filepath"
	

	"staragent/server/internal/auth"
	httpauth "staragent/server/internal/httpapi/auth"

)


func main() {
	if err := serve(); err != nil {
		log.Fatal(err)
	}
}

// serve 监听 127.0.0.1:9083，并注册 POST /admin/auth/login。
func serve() error {
	cfg, err := auth.LoadConfig(filepath.Join("config", "config.yaml"))
	if err != nil {
		return err
	}
	service := auth.New(cfg)
	http.HandleFunc("/admin/auth/login", httpauth.Login(service))
	return http.ListenAndServe("127.0.0.1:9083", nil)
}
