package admin

import (
	"bytes"
	"compress/gzip"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"testing/fstest"
)

func TestSPAFileServer(t *testing.T) {
	const (
		script = "/assets/app-abc_4-Xz.js"
		index  = "<html>dashboard</html>"
		css    = "/assets/base-01234567.css"
		cache  = "public, max-age=31536000, immutable"
	)
	source := strings.Repeat("console.log('dashboard');\n", 40)
	var buffer bytes.Buffer
	zw := gzip.NewWriter(&buffer)
	if _, err := io.WriteString(zw, source); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	packed := buffer.String()
	handler := withSecurityHeaders(spaFileServer(fstest.MapFS{
		"index.html":                  {Data: []byte(index)},
		"favicon.svg":                 {Data: []byte("<svg/>")},
		"assets/unversioned.js":       {Data: []byte("void 0")},
		script[1:] + ".gz":            {Data: buffer.Bytes()},
		css[1:] + ".gz":               {Data: buffer.Bytes()},
		"assets/inter-c0FFee00.woff2": {Data: []byte("font")},
	}))
	request := func(method, url string, headers ...string) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, url, nil)
		for i := 0; i < len(headers); i += 2 {
			req.Header.Add(headers[i], headers[i+1])
		}
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		return rec
	}

	t.Run("encoding negotiation", func(t *testing.T) {
		for _, tt := range []struct {
			accept string
			want   string
		}{
			{"", source},
			{"identity", source},
			{"br", source},
			{"gzip", packed},
			{"br, GZip; q=0.8", packed},
			{"gzip;q=0, *;q=1", source},
			{"gzip;q=0.2, identity;q=0.5", source},
			{"*", packed},
			{"gzip;q=0.7, *;q=0", packed},
			{"gzip;q=bogus", source},
		} {
			res := request(http.MethodGet, script, "Accept-Encoding", tt.accept)
			h := res.Header()
			if res.Code != 200 || res.Body.String() != tt.want || (h.Get("Content-Encoding") == "gzip") != (tt.want == packed) ||
				h.Get("Cache-Control") != cache || h.Get("Vary") != "Accept-Encoding" || !strings.Contains(h.Get("Content-Type"), "javascript") {
				t.Errorf("Accept-Encoding %q: status %d, headers %v, body length %d", tt.accept, res.Code, h, res.Body.Len())
			}
		}
		res := request(http.MethodGet, css, "Accept-Encoding", "br", "Accept-Encoding", "gzip")
		if res.Body.String() != packed || !strings.HasPrefix(res.Header().Get("Content-Type"), "text/css") {
			t.Errorf("CSS with multiple encoding fields: %v", res.Header())
		}
		for _, item := range []struct{ url, encoding string }{
			{script, "gzip;q=0, identity;q=0"}, {script, "*;q=0"}, {"/favicon.svg", "gzip, identity;q=0"},
		} {
			if res := request(http.MethodGet, item.url, "Accept-Encoding", item.encoding); res.Code != 406 || res.Header().Get("Cache-Control") == cache {
				t.Errorf("unexpected response for %s with %q: %d %v", item.url, item.encoding, res.Code, res.Header())
			}
		}
	})

	t.Run("representation validators and ranges", func(t *testing.T) {
		gzTag := request(http.MethodGet, script, "Accept-Encoding", "gzip").Header().Get("ETag")
		plainTag := request(http.MethodGet, script).Header().Get("ETag")
		if gzTag == "" || plainTag == "" || gzTag == plainTag {
			t.Fatal("expected distinct validators")
		}
		multi := request(http.MethodGet, script, "Accept-Encoding", "gzip", "Range", "bytes=0-1,4-5")
		if multi.Code != 200 || multi.Body.String() != packed || multi.Header().Get("Content-Encoding") != "gzip" {
			t.Errorf("gzip multipart fallback: %d %v", multi.Code, multi.Header())
		}
		for _, enc := range []string{"gzip", "identity"} {
			data, tag, other := source, plainTag, gzTag
			if enc == "gzip" {
				data, tag, other = packed, gzTag, plainTag
			}
			head := request(http.MethodHead, script, "Accept-Encoding", enc)
			if head.Code != 200 || head.Body.Len() != 0 || head.Header().Get("Content-Length") != strconv.Itoa(len(data)) || head.Header().Get("ETag") != tag {
				t.Errorf("%s HEAD: %d %v", enc, head.Code, head.Header())
			}
			hit := request(http.MethodGet, script, "Accept-Encoding", enc, "If-None-Match", tag)
			if hit.Code != 304 || hit.Body.Len() != 0 || hit.Header().Get("Vary") != "Accept-Encoding" || hit.Header().Get("Cache-Control") != cache {
				t.Errorf("%s revalidation: %d %v", enc, hit.Code, hit.Header())
			}
			miss := request(http.MethodGet, script, "Accept-Encoding", enc, "If-None-Match", other)
			if miss.Code != 200 || miss.Body.String() != data {
				t.Errorf("other representation matched %s", enc)
			}
			stale := request(http.MethodGet, script, "Accept-Encoding", enc, "If-Match", other)
			if stale.Code != 412 || stale.Header().Get("Content-Length") != "" || stale.Header().Get("Content-Encoding") != "" || stale.Header().Get("Cache-Control") == cache {
				t.Errorf("stale precondition: %d %v", stale.Code, stale.Header())
			}
			part := request(http.MethodGet, script, "Accept-Encoding", enc, "Range", "bytes=1-4", "If-Range", tag)
			if part.Code != 206 || part.Body.String() != data[1:5] || part.Header().Get("Content-Range") != "bytes 1-4/"+strconv.Itoa(len(data)) {
				t.Errorf("%s range: %d %v", enc, part.Code, part.Header())
			}
			invalid := request(http.MethodGet, script, "Accept-Encoding", enc, "Range", "bytes=99999-")
			if invalid.Code != 416 || invalid.Header().Get("Content-Encoding") != "" || invalid.Header().Get("Cache-Control") == cache {
				t.Errorf("invalid range: %d %v", invalid.Code, invalid.Header())
			}
		}
	})

	t.Run("asset and route boundaries", func(t *testing.T) {
		entryTag := request(http.MethodGet, "/").Header().Get("ETag")
		if entryTag == "" {
			t.Fatal("missing HTML validator")
		}
		for _, query := range []string{"", "?view=recent&name=a%2Fb"} {
			res := request(http.MethodGet, "/index.html"+query)
			if res.Code != http.StatusMovedPermanently || res.Header().Get("Location") != "/"+query {
				t.Errorf("index redirect: %d %v", res.Code, res.Header())
			}
		}
		for _, path := range []string{"/", "/buckets/media-backup?tab=trash", "/buckets/my.photos", "/buckets/archive.gz", "/settings"} {
			res := request(http.MethodGet, path)
			if res.Code != 200 || res.Body.String() != index || res.Header().Get("Cache-Control") != "no-cache" {
				t.Errorf("unexpected HTML at %s: %d %v", path, res.Code, res.Header())
			}
			if request(http.MethodGet, path, "If-None-Match", entryTag).Code != 304 {
				t.Errorf("not revalidated: %s", path)
			}
		}
		for _, path := range []string{"/assets", "/assets/", "/assets/missing", "/assets/gone-12345678.js", script + ".gz", "/.embed/index.html", "/missing.css", "/api", "/api/unknown"} {
			res := request(http.MethodGet, path, "Accept-Encoding", "gzip")
			if res.Code != 404 || res.Header().Get("Cache-Control") == cache || res.Body.String() == index {
				t.Errorf("missing file %s: %d %v", path, res.Code, res.Header())
			}
		}
		for _, path := range []string{"/favicon.svg", "/assets/unversioned.js", "/assets/inter-c0FFee00.woff2"} {
			res := request(http.MethodGet, path, "Accept-Encoding", "gzip")
			if res.Code != 200 || res.Header().Get("Content-Encoding") != "" || (res.Header().Get("Cache-Control") == cache) != strings.HasSuffix(path, ".woff2") {
				t.Errorf("unexpected uncompressed file %s: %d %v", path, res.Code, res.Header())
			}
		}
		for _, path := range []string{"/api", "/api/v1/unknown", "/admin/missing", "/metrics", "/healthz"} {
			if h := request(http.MethodGet, path).Header().Get("Cache-Control"); h != "no-store" {
				t.Errorf("%s cache control = %q", path, h)
			}
		}
	})
}
