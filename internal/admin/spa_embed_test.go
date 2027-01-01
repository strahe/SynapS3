//go:build !dev

package admin

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"testing"
)

func TestEmbeddedDashboard(t *testing.T) {
	mux := http.NewServeMux()
	registerDashboard(mux)
	handler := withSecurityHeaders(mux)
	get := func(path, encoding string) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.Header.Set("Accept-Encoding", encoding)
		res := httptest.NewRecorder()
		handler.ServeHTTP(res, req)
		if res.Code != http.StatusOK {
			t.Fatalf("GET %s (%s): %d", path, encoding, res.Code)
		}
		return res
	}

	index := get("/", "gzip")
	if index.Header().Get("Cache-Control") != "no-cache" || index.Header().Get("ETag") == "" {
		t.Fatalf("entry must revalidate: %v", index.Header())
	}
	entry := regexp.MustCompile(`<script\b[^>]*\bsrc="(/assets/[^"]+\.js)"`).FindStringSubmatch(index.Body.String())
	if entry == nil {
		t.Fatal("missing dashboard entry script")
	}
	script := entry[1]
	original, err := os.ReadFile("../../ui/dist" + script)
	if err != nil {
		t.Fatal(err)
	}
	plain := get(script, "identity")
	packed := get(script, "gzip")
	for _, res := range []*httptest.ResponseRecorder{plain, packed} {
		if res.Header().Get("Cache-Control") != "public, max-age=31536000, immutable" || res.Header().Get("Vary") != "Accept-Encoding" {
			t.Errorf("unexpected cache headers for %s: %v", script, res.Header())
		}
	}
	if plain.Header().Get("Content-Encoding") != "" || !bytes.Equal(plain.Body.Bytes(), original) {
		t.Errorf("identity response differs from %s", script)
	}
	if packed.Header().Get("Content-Encoding") != "gzip" || packed.Body.Len() >= len(original) {
		t.Fatalf("expected a smaller gzip representation of %s", script)
	}
	decoded, err := decompressAsset(packed.Body.Bytes())
	if err != nil || !bytes.Equal(decoded, original) {
		t.Fatalf("decoded response differs from %s: %v", script, err)
	}
}
