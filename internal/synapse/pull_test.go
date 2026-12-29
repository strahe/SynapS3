package synapse

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/strahe/synapse-go/pdp"
	"github.com/strahe/synapse-go/piece"
	"github.com/strahe/synapse-go/storage"
)

func TestReplayAcceptedPullStatus(t *testing.T) {
	t.Parallel()
	info, err := piece.CalculateFromBytes(make([]byte, 127))
	if err != nil {
		t.Fatal(err)
	}
	other, err := piece.CalculateFromBytes(make([]byte, 128))
	if err != nil {
		t.Fatal(err)
	}
	failed := fmt.Sprintf(`{"pieceCid":%q,"status":"failed"}`, info.CIDv2)
	for _, tc := range []struct {
		name    string
		body    string
		want    storage.PullStatus
		wantErr error
	}{
		{"pending", `{"status":"pending","pieces":[]}`, storage.PullStatusPending, nil},
		{"failed", `{"status":"failed","pieces":[` + failed + `]}`, storage.PullStatusFailed, nil},
		{"missing", `{"status":"failed","pieces":[]}`, "", pdp.ErrInvalidStatus},
		{"duplicate", `{"status":"failed","pieces":[` + failed + `,` + failed + `]}`, "", pdp.ErrInvalidStatus},
		{"wrong piece", fmt.Sprintf(`{"status":"complete","pieces":[{"pieceCid":%q,"status":"complete"}]}`, other.CIDv2), "", pdp.ErrInvalidStatus},
		{"conflict", `{"status":"complete","pieces":[` + failed + `]}`, "", pdp.ErrInvalidStatus},
	} {
		t.Run(tc.name, func(t *testing.T) {
			target := providerReply(t, http.StatusOK, tc.body)
			status, err := target.ReplayAcceptedPull(t.Context(), info.CIDv2, "https://source.example/piece", []byte{1})
			if status != tc.want || !errors.Is(err, tc.wantErr) {
				t.Fatalf("replay = %q, %v, want %q, %v", status, err, tc.want, tc.wantErr)
			}
		})
	}
}

func TestReplayAcceptedPullRejectsRestrictedDataSet(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Error("unexpected public replay for a restricted data set")
	}))
	defer server.Close()
	target := testDataSetTarget(t, server.URL, server.Client())
	ref, _ := target.DataSetRef()
	restricted, err := storage.NewDataSetContext(target.GetProviderInfo(), testPDPClient(t, server.URL), nil, ref,
		storage.WithRecordKeeper(target.ContextIdentity().RecordKeeper), storage.WithReadMode(storage.ReadRestricted))
	if err != nil {
		t.Fatal(err)
	}
	target = newDataSetTargetAdapter(restricted, nil)
	target.providerHTTP = server.Client()
	info, err := piece.CalculateFromBytes(make([]byte, 127))
	if err != nil {
		t.Fatal(err)
	}
	status, err := target.ReplayAcceptedPull(t.Context(), info.CIDv2, "https://source.example/piece", []byte{1})
	if status != "" || !errors.Is(err, storage.ErrAuthorization) {
		t.Fatalf("restricted replay = %q, %v", status, err)
	}
}

func TestReplayAcceptedPullDoesNotRetry(t *testing.T) {
	t.Parallel()
	info, err := piece.CalculateFromBytes(make([]byte, 127))
	if err != nil {
		t.Fatal(err)
	}
	for _, code := range []int{http.StatusTooManyRequests, http.StatusServiceUnavailable} {
		t.Run(http.StatusText(code), func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				calls.Add(1)
				w.WriteHeader(code)
			}))
			defer server.Close()
			target := testDataSetTarget(t, server.URL, server.Client())
			status, err := target.ReplayAcceptedPull(t.Context(), info.CIDv2, "https://source.example/piece", []byte{1})
			httpErr, ok := errors.AsType[*pdp.HTTPError](err)
			if status != "" || !ok || httpErr.StatusCode != code || calls.Load() != 1 {
				t.Fatalf("replay = %q, %v, calls = %d", status, err, calls.Load())
			}
			if code == http.StatusTooManyRequests && !errors.Is(err, pdp.ErrPullQueueFull) {
				t.Fatalf("queue rejection = %v", err)
			}
		})
	}
}
