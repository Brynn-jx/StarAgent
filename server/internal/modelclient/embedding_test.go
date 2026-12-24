package modelclient

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestEmbeddingIndices(t *testing.T) {
	for _, test := range []struct {
		data  string
		valid bool
	}{
		{`[{"index":1,"embedding":[3,4]},{"index":0,"embedding":[1,2]}]`, true},
		{`[{"index":0,"embedding":[1,2]},{"index":0,"embedding":[3,4]}]`, false},
		{`[{"index":0,"embedding":[1]},{"index":1,"embedding":[3,4]}]`, false},
		{`[]`, false},
	} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			fmt.Fprintf(w, `{"data":%s}`, test.data)
		}))
		m := &Embeddings{URL: server.URL, Model: "model", Dimensions: 2}
		v, err := m.Embed(t.Context(), []string{"one", "two"})
		server.Close()
		if test.valid && (err != nil || v[0][0] != 1 || v[1][0] != 3) {
			t.Fatal(err, v)
		}
		if !test.valid && err == nil {
			t.Fatal("accepted invalid response")
		}
	}
}
