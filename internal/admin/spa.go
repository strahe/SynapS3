package admin

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"fmt"
	"io"
	"io/fs"
	"mime"
	"net/http"
	"net/url"
	"path"
	"regexp"
	"strconv"
	"strings"
	"time"
)

var hashedAsset = regexp.MustCompile(`^assets/[^/]+-[A-Za-z0-9_-]{8}\.[A-Za-z0-9]+$`)

func spaFileServer(fsys fs.FS) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		name := strings.TrimPrefix(r.URL.Path, "/")
		switch {
		case name == "index.html":
			target := url.URL{Path: "/", RawQuery: r.URL.RawQuery}
			http.Redirect(w, r, target.RequestURI(), http.StatusMovedPermanently)
			return
		case strings.HasPrefix(name, "buckets/") && !strings.Contains(name[len("buckets/"):], "/"):
			name = "index.html"
		case name == "api", strings.HasPrefix(name, "api/"), name == "assets", strings.HasSuffix(name, ".gz"):
			http.NotFound(w, r)
			return
		case !strings.HasPrefix(name, "assets/") && path.Ext(name) == "":
			name = "index.html"
		}

		data, err := fs.ReadFile(fsys, name)
		compressed := false
		if err != nil && (strings.HasSuffix(name, ".js") || strings.HasSuffix(name, ".css")) {
			data, err = fs.ReadFile(fsys, name+".gz")
			compressed = err == nil
		}
		if err != nil {
			http.NotFound(w, r)
			return
		}

		w.Header().Add("Vary", "Accept-Encoding")
		sendGzip, acceptable := selectEncoding(r.Header.Values("Accept-Encoding"), compressed)
		if !acceptable {
			http.Error(w, "No acceptable encoding", http.StatusNotAcceptable)
			return
		}
		// ServeContent wraps multiple ranges in an uncompressed multipart body.
		if sendGzip && strings.Contains(r.Header.Get("Range"), ",") {
			r = r.Clone(r.Context())
			r.Header.Del("Range")
		}
		if compressed && !sendGzip {
			data, err = decompressAsset(data)
			if err != nil {
				http.Error(w, "Could not load resource", http.StatusInternalServerError)
				return
			}
		}

		w.Header().Set("ETag", fmt.Sprintf(`"%x"`, sha256.Sum256(data)))
		res := assetResponse{ResponseWriter: w, gzip: sendGzip, immutable: hashedAsset.MatchString(name)}
		http.ServeContent(res, r, name, time.Time{}, bytes.NewReader(data))
	})
}

type assetResponse struct {
	http.ResponseWriter
	gzip      bool
	immutable bool
}

// Let ServeContent calculate lengths and evaluate preconditions before
// applying the representation headers to successful responses.
func (w assetResponse) WriteHeader(code int) {
	body := code == http.StatusOK || code == http.StatusPartialContent
	if body && w.gzip {
		w.Header().Set("Content-Encoding", "gzip")
	}
	if (body || code == http.StatusNotModified) && w.Header().Get("Cache-Control") == "" {
		if w.immutable {
			w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
		} else {
			w.Header().Set("Cache-Control", "no-cache")
		}
	}
	w.ResponseWriter.WriteHeader(code)
}

func decompressAsset(data []byte) ([]byte, error) {
	reader, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	defer func() { _ = reader.Close() }()
	return io.ReadAll(reader)
}

// Explicit coding preferences take precedence over the wildcard. Identity
// remains available unless the client excludes it (RFC 9110, section 12.5.3).
func selectEncoding(values []string, compressed bool) (sendGzip, acceptable bool) {
	gz, identity, wildcard := -1.0, -1.0, -1.0
	for _, value := range values {
		for item := range strings.SplitSeq(value, ",") {
			coding, params, err := mime.ParseMediaType(strings.TrimSpace(item))
			if err != nil {
				continue
			}
			q := 1.0
			if weight, ok := params["q"]; ok {
				q, err = strconv.ParseFloat(weight, 64)
				if err != nil || !(q >= 0 && q <= 1) {
					q = 0
				}
			}
			switch coding {
			case "gzip":
				gz = q
			case "identity":
				identity = q
			case "*":
				wildcard = q
			}
		}
	}
	if gz < 0 {
		gz = wildcard
	}
	if compressed && gz > 0 && gz >= identity {
		return true, true
	}
	return false, identity > 0 || (identity < 0 && wildcard != 0)
}
