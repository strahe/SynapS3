package testutil

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/ipfs/go-cid"
	"github.com/strahe/synaps3/internal/testwait"
)

const (
	publicPath = "/proxy/public/"
	legacyPath = "/proxy/piece/"
)

type RetrievalCase struct {
	Name       string
	path       string
	legacyOnly bool
	Redirect   string
	NotFound   bool
	Corrupt    bool
}

func RetrievalCases() []RetrievalCase {
	return []RetrievalCase{
		{Name: "public", path: publicPath},
		{Name: "saved legacy URL", path: legacyPath, legacyOnly: true},
		{Name: "public URL on legacy provider", path: publicPath, legacyOnly: true, NotFound: true},
		{Name: "redirect preserves prefix", path: legacyPath, Redirect: publicPath},
		{Name: "redirect drops prefix", path: legacyPath, Redirect: "/public/", NotFound: true},
		{Name: "wrong bytes", path: publicPath, Corrupt: true},
	}
}

// Serve checks the entire GET sequence, including a redirect or a missing route.
func (tc RetrievalCase) Serve(t *testing.T, pieceCID cid.Cid, payload []byte) (*httptest.Server, string) {
	t.Helper()
	id := pieceCID.String()
	paths := []string{tc.path + id}
	if tc.Redirect != "" {
		paths = append(paths, tc.Redirect+id)
	}
	if tc.Corrupt {
		payload = bytes.Clone(payload)
		payload[len(payload)-1] ^= 1
	}
	var requests atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		i := int(requests.Add(1)) - 1
		if i >= len(paths) || r.Method != http.MethodGet || r.RequestURI != paths[i] {
			t.Errorf("request %d = %s %s, want GET sequence %v", i+1, r.Method, r.RequestURI, paths)
			http.NotFound(w, r)
			return
		}
		switch {
		case r.URL.Path == legacyPath+id && tc.Redirect != "":
			http.Redirect(w, r, tc.Redirect+id, http.StatusMovedPermanently)
		case r.URL.Path == legacyPath+id && tc.legacyOnly, r.URL.Path == publicPath+id && !tc.legacyOnly:
			_, _ = w.Write(payload)
		default:
			http.NotFound(w, r)
		}
	}))
	server.Client().Timeout = testwait.Timeout
	t.Cleanup(func() {
		server.Close()
		if got := int(requests.Load()); got != len(paths) {
			t.Errorf("received %d requests, want GET sequence %v", got, paths)
		}
	})
	return server, server.URL + paths[0]
}
