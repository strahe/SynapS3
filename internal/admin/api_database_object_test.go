package admin

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/observability"
)

func TestAPIReportsObjectHeldInTheDatabase(t *testing.T) {
	srv, repos := newBucketAPITestServer(t)
	bucket := &model.Bucket{Name: "database-object-bucket", Status: model.BucketStatusActive, DefaultCopies: 2, MinimumDurableCopies: 2}
	if err := repos.Buckets.Create(t.Context(), bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}
	version := &model.ObjectVersion{
		VersionID: model.NewVersionID(), BucketID: bucket.ID, Key: "small.txt",
		Size: 5, ETag: "etag-small", ContentType: "text/plain", InlineData: []byte("small"),
	}
	if _, err := repos.Objects.CreateVersionAndSetCurrent(t.Context(), version); err != nil {
		t.Fatalf("create version: %v", err)
	}
	ts := httptest.NewServer(newBucketAPIMux(srv))
	defer ts.Close()
	get := func(path string, into any) {
		t.Helper()
		resp, err := http.Get(ts.URL + "/api/v1/buckets/" + bucket.Name + path)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s status = %d, want %d", path, resp.StatusCode, http.StatusOK)
		}
		if err := json.NewDecoder(resp.Body).Decode(into); err != nil {
			t.Fatalf("decode %s: %v", path, err)
		}
	}
	wantLocation := objectLocation{Database: true}

	var objects objectListResponse
	get("/objects", &objects)
	if len(objects.Objects) != 1 {
		t.Fatalf("objects = %#v, want one", objects.Objects)
	}
	if got := objects.Objects[0]; got.State != string(model.ObjectStateDatabase) || got.Status != objectAdminStatusSuccess || got.Location != wantLocation || got.Size != 5 {
		t.Fatalf("object = state:%s status:%s location:%+v size:%d", got.State, got.Status, got.Location, got.Size)
	}

	var versions objectVersionListResponse
	get("/objects/versions?key="+url.QueryEscape(version.Key), &versions)
	if len(versions.Versions) != 1 {
		t.Fatalf("versions = %#v, want one", versions.Versions)
	}
	if got := versions.Versions[0]; got.State != string(model.ObjectStateDatabase) || got.Status != objectAdminStatusSuccess || got.Location != wantLocation {
		t.Fatalf("version = state:%s status:%s location:%+v", got.State, got.Status, got.Location)
	}

	var provenance objectProvenanceResponse
	get("/objects/provenance?version_id="+url.QueryEscape(version.VersionID), &provenance)
	if provenance.State != string(model.ObjectStateDatabase) || provenance.Status != objectAdminStatusSuccess {
		t.Fatalf("provenance = state:%s status:%s", provenance.State, provenance.Status)
	}
	if provenance.RequestedCopies != 0 || provenance.SuccessCopies != 0 || len(provenance.Copies) != 0 || provenance.PieceCID != nil {
		t.Fatalf("provenance replicas = requested:%d success:%d copies:%d piece:%v, want none",
			provenance.RequestedCopies, provenance.SuccessCopies, len(provenance.Copies), provenance.PieceCID)
	}
	if health := provenance.CopyHealth; health.Status != string(observability.StatusAvailable) || health.UnhealthyObjects != 0 || len(health.ReasonCodes) != 0 {
		t.Fatalf("provenance replica health = %+v, want nothing to report", health)
	}
}
