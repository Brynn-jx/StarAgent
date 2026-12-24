package auth

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestRequireAdmin(t *testing.T) {
	cfg := Config{Username: "admin", Password: "test", TokenSecret: "local-test-only", TokenExpireMinutes: 5}
	svc := New(cfg)
	login, err := svc.Login("admin", "test")
	if err != nil {
		t.Fatal(err)
	}
	handler := svc.RequireAdmin(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(204) }))
	cfg.TokenExpireMinutes = -1
	expired, err := New(cfg).Login("admin", "test")
	if err != nil {
		t.Fatal(err)
	}
	for header, want := range map[string]int{"": 401, "Bearer " + login.Token: 204, "Bearer " + expired.Token: 401, "Bearer " + login.Token + "x": 401} {
		req := httptest.NewRequest(http.MethodPost, "/manage/document/delete", nil)
		req.Header.Set("Authorization", header)
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		if w.Code != want {
			t.Fatalf("status %d want %d", w.Code, want)
		}
	}
}
