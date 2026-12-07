package synapse

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/strahe/synaps3/internal/testwait"
	"github.com/strahe/synapse-go/pdp"
	"github.com/strahe/synapse-go/piece"
)

const (
	testCreateDataSetTxHash = "0x1234567890abcdef1234567890abcdef1234567890abcdef1234567890abcdef"
)

func TestPDPStatusCheckerFindsProviderParkedPiece(t *testing.T) {
	info, err := piece.Calculate(strings.NewReader(strings.Repeat("p", 128)))
	if err != nil {
		t.Fatalf("calculate piece identity: %v", err)
	}
	tests := []struct {
		name       string
		statusCode int
		body       string
		want       ParkedPieceState
	}{
		{name: "parked", statusCode: http.StatusOK, body: fmt.Sprintf(`{"pieceCid":%q}`, info.CIDv2), want: ParkedPieceReady},
		{name: "processing", statusCode: http.StatusAccepted, want: ParkedPieceProcessing},
		{name: "missing", statusCode: http.StatusNotFound, want: ParkedPieceMissing},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/provider/api/pdp/piece" || r.URL.Query().Get("pieceCid") != info.CIDv2.String() {
					t.Fatalf("parked-piece request = %s?%s", r.URL.Path, r.URL.RawQuery)
				}
				w.WriteHeader(tt.statusCode)
				_, _ = fmt.Fprint(w, tt.body)
			}))
			defer server.Close()

			checker := NewPDPStatusChecker(PDPStatusCheckerOptions{Timeout: time.Second, AllowPrivateNetworks: true})
			got, err := checker.FindParkedPiece(t.Context(), server.URL+"/provider/api", info.CIDv2)
			if err != nil || got != tt.want {
				t.Fatalf("FindParkedPiece = %q, %v; want %q", got, err, tt.want)
			}
		})
	}
}

func TestPDPStatusCheckerRejectsMismatchedParkedPiece(t *testing.T) {
	want, err := piece.Calculate(strings.NewReader(strings.Repeat("w", 128)))
	if err != nil {
		t.Fatalf("calculate wanted piece identity: %v", err)
	}
	other, err := piece.Calculate(strings.NewReader(strings.Repeat("o", 128)))
	if err != nil {
		t.Fatalf("calculate other piece identity: %v", err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprintf(w, `{"pieceCid":%q}`, other.CIDv2)
	}))
	defer server.Close()

	checker := NewPDPStatusChecker(PDPStatusCheckerOptions{Timeout: time.Second, AllowPrivateNetworks: true})
	if _, err := checker.FindParkedPiece(t.Context(), server.URL, want.CIDv2); !errors.Is(err, pdp.ErrInvalidStatus) {
		t.Fatalf("mismatched parked-piece error = %v", err)
	}
}

func TestPDPStatusCheckerChecksDataSetCreationStatusOnce(t *testing.T) {
	var requests int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		if r.URL.Path != "/pdp/data-sets/created/"+testCreateDataSetTxHash {
			t.Fatalf("path = %q, want creation status path", r.URL.Path)
		}
		_, _ = fmt.Fprintf(w, `{"createMessageHash":%q,"service":"svc","txStatus":"pending","dataSetCreated":false,"ok":null}`, testCreateDataSetTxHash)
	}))
	defer server.Close()

	checker := NewPDPStatusChecker(PDPStatusCheckerOptions{Timeout: time.Second, AllowPrivateNetworks: true})
	got := checker.CheckDataSetCreationStatus(t.Context(), DataSetCreationStatusInput{
		StatusURL:     server.URL + "/pdp/data-sets/created/" + testCreateDataSetTxHash,
		TransactionID: testCreateDataSetTxHash,
	})

	if got.State != PDPStatusPending || got.TxStatus != "pending" || got.StatusURL == "" || got.Error != "" {
		t.Fatalf("status = %#v, want pending without error", got)
	}
	if requests != 1 {
		t.Fatalf("requests = %d, want single status request", requests)
	}
}

func TestPDPStatusCheckerClassifiesSDKRejectedCreationStatuses(t *testing.T) {
	tests := []struct {
		name     string
		response string
	}{
		{name: "rejected", response: fmt.Sprintf(`{"createMessageHash":%q,"service":"svc","txStatus":"rejected","dataSetCreated":false,"ok":false}`, testCreateDataSetTxHash)},
		{name: "failed", response: fmt.Sprintf(`{"createMessageHash":%q,"service":"svc","txStatus":"failed","dataSetCreated":false,"ok":false}`, testCreateDataSetTxHash)},
		{name: "reorged", response: fmt.Sprintf(`{"createMessageHash":%q,"service":"svc","txStatus":"reorged","dataSetCreated":true,"ok":true,"dataSetId":42}`, testCreateDataSetTxHash)},
		{name: "confirmed rejected", response: fmt.Sprintf(`{"createMessageHash":%q,"service":"svc","txStatus":"confirmed","dataSetCreated":false,"ok":false}`, testCreateDataSetTxHash)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = fmt.Fprint(w, tt.response)
			}))
			defer server.Close()

			checker := NewPDPStatusChecker(PDPStatusCheckerOptions{Timeout: time.Second, AllowPrivateNetworks: true})
			got := checker.CheckDataSetCreationStatus(t.Context(), DataSetCreationStatusInput{
				StatusURL:     server.URL + "/pdp/data-sets/created/" + testCreateDataSetTxHash,
				TransactionID: testCreateDataSetTxHash,
			})

			if got.State != PDPStatusRejected || !strings.Contains(got.Error, "tx_status="+fmt.Sprintf("%q", got.TxStatus)) || !strings.Contains(got.Error, testCreateDataSetTxHash) {
				t.Fatalf("status = %#v, want rejected with provider status", got)
			}
		})
	}
}

func TestPDPStatusCheckerClassifiesTimeoutUnavailable(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(testwait.Timeout):
			t.Error("status check did not give up on a slow provider")
		}
		_, _ = fmt.Fprintf(w, `{"createMessageHash":%q,"service":"svc","txStatus":"pending","dataSetCreated":false,"ok":null}`, testCreateDataSetTxHash)
	}))
	defer server.Close()

	checker := NewPDPStatusChecker(PDPStatusCheckerOptions{Timeout: 5 * time.Millisecond, AllowPrivateNetworks: true})
	got := checker.CheckDataSetCreationStatus(t.Context(), DataSetCreationStatusInput{
		StatusURL:     server.URL + "/pdp/data-sets/created/" + testCreateDataSetTxHash,
		TransactionID: testCreateDataSetTxHash,
	})

	if got.State != PDPStatusUnavailable || got.Error == "" {
		t.Fatalf("status = %#v, want unavailable with error", got)
	}
}

func TestPDPStatusCheckerClassifiesMalformedResponseUnavailable(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprint(w, `{not-json`)
	}))
	defer server.Close()

	checker := NewPDPStatusChecker(PDPStatusCheckerOptions{Timeout: time.Second, AllowPrivateNetworks: true})
	got := checker.CheckDataSetCreationStatus(t.Context(), DataSetCreationStatusInput{
		StatusURL:     server.URL + "/pdp/data-sets/created/" + testCreateDataSetTxHash,
		TransactionID: testCreateDataSetTxHash,
	})

	if got.State != PDPStatusUnavailable || got.Error == "" {
		t.Fatalf("status = %#v, want unavailable malformed response", got)
	}
}

func TestPDPStatusCheckerClassifiesDataSetCreationIdentityMismatch(t *testing.T) {
	tests := []struct {
		name              string
		response          string
		transactionID     string
		expectedDataSetID string
	}{
		{
			name:          "transaction mismatch",
			response:      `{"createMessageHash":"0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","service":"svc","txStatus":"confirmed","dataSetCreated":true,"ok":true,"dataSetId":42}`,
			transactionID: testCreateDataSetTxHash,
		},
		{
			name:          "missing data set id",
			response:      fmt.Sprintf(`{"createMessageHash":%q,"service":"svc","txStatus":"confirmed","dataSetCreated":true,"ok":true}`, testCreateDataSetTxHash),
			transactionID: testCreateDataSetTxHash,
		},
		{
			name:          "zero data set id",
			response:      fmt.Sprintf(`{"createMessageHash":%q,"service":"svc","txStatus":"confirmed","dataSetCreated":true,"ok":true,"dataSetId":0}`, testCreateDataSetTxHash),
			transactionID: testCreateDataSetTxHash,
		},
		{
			name:              "expected data set mismatch",
			response:          fmt.Sprintf(`{"createMessageHash":%q,"service":"svc","txStatus":"confirmed","dataSetCreated":true,"ok":true,"dataSetId":42}`, testCreateDataSetTxHash),
			transactionID:     testCreateDataSetTxHash,
			expectedDataSetID: "99",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = fmt.Fprint(w, tt.response)
			}))
			defer server.Close()

			checker := NewPDPStatusChecker(PDPStatusCheckerOptions{Timeout: time.Second, AllowPrivateNetworks: true})
			got := checker.CheckDataSetCreationStatus(t.Context(), DataSetCreationStatusInput{
				StatusURL:         server.URL + "/pdp/data-sets/created/" + tt.transactionID,
				TransactionID:     tt.transactionID,
				ExpectedDataSetID: tt.expectedDataSetID,
			})

			if got.State != PDPStatusMismatch || got.Error == "" {
				t.Fatalf("status = %#v, want mismatch with identity error", got)
			}
		})
	}
}

func TestPDPStatusCheckerBlocksPrivateStatusURLByDefault(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprintf(w, `{"createMessageHash":%q,"service":"svc","txStatus":"pending","dataSetCreated":false,"ok":null}`, testCreateDataSetTxHash)
	}))
	defer server.Close()

	checker := NewPDPStatusChecker(PDPStatusCheckerOptions{Timeout: time.Second})
	got := checker.CheckDataSetCreationStatus(t.Context(), DataSetCreationStatusInput{
		StatusURL:     server.URL + "/pdp/data-sets/created/" + testCreateDataSetTxHash,
		TransactionID: testCreateDataSetTxHash,
	})

	if got.State != PDPStatusUnavailable || !strings.Contains(got.Error, "private network") {
		t.Fatalf("status = %#v, want private network unavailable", got)
	}
}

func TestPDPStatusCheckerAllowsPrivateStatusURLWhenConfigured(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprintf(w, `{"createMessageHash":%q,"service":"svc","txStatus":"pending","dataSetCreated":false,"ok":null}`, testCreateDataSetTxHash)
	}))
	defer server.Close()

	checker := NewPDPStatusChecker(PDPStatusCheckerOptions{Timeout: time.Second, AllowPrivateNetworks: true})
	got := checker.CheckDataSetCreationStatus(t.Context(), DataSetCreationStatusInput{
		StatusURL:     server.URL + "/pdp/data-sets/created/" + testCreateDataSetTxHash,
		TransactionID: testCreateDataSetTxHash,
	})

	if got.State != PDPStatusPending || got.Error != "" {
		t.Fatalf("status = %#v, want pending status through allowed private URL", got)
	}
}

func TestPDPStatusCheckerDoesNotUseEnvironmentProxy(t *testing.T) {
	var proxyRequests int
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		proxyRequests++
		_, _ = fmt.Fprintf(w, `{"createMessageHash":%q,"service":"svc","txStatus":"pending","dataSetCreated":false,"ok":null}`, testCreateDataSetTxHash)
	}))
	defer proxy.Close()
	t.Setenv("HTTP_PROXY", proxy.URL)
	t.Setenv("http_proxy", proxy.URL)

	checker := NewPDPStatusChecker(PDPStatusCheckerOptions{Timeout: 50 * time.Millisecond, AllowPrivateNetworks: true})
	got := checker.CheckDataSetCreationStatus(t.Context(), DataSetCreationStatusInput{
		StatusURL:     "http://proxy-only.invalid/pdp/data-sets/created/" + testCreateDataSetTxHash,
		TransactionID: testCreateDataSetTxHash,
	})

	if proxyRequests != 0 {
		t.Fatalf("proxy requests = %d, want none", proxyRequests)
	}
	if got.State != PDPStatusUnavailable {
		t.Fatalf("status = %#v, want unavailable without environment proxy", got)
	}
}

func TestPDPStatusCheckerDoesNotFollowRedirects(t *testing.T) {
	var redirected int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/redirected" {
			redirected++
			_, _ = fmt.Fprintf(w, `{"createMessageHash":%q,"service":"svc","txStatus":"pending","dataSetCreated":false,"ok":null}`, testCreateDataSetTxHash)
			return
		}
		http.Redirect(w, r, "/redirected", http.StatusFound)
	}))
	defer server.Close()

	checker := NewPDPStatusChecker(PDPStatusCheckerOptions{Timeout: time.Second, AllowPrivateNetworks: true})
	got := checker.CheckDataSetCreationStatus(t.Context(), DataSetCreationStatusInput{
		StatusURL:     server.URL + "/pdp/data-sets/created/" + testCreateDataSetTxHash,
		TransactionID: testCreateDataSetTxHash,
	})

	if redirected != 0 {
		t.Fatalf("redirected requests = %d, want none", redirected)
	}
	if got.State != PDPStatusUnavailable {
		t.Fatalf("status = %#v, want unavailable without following redirects", got)
	}
}

func TestPDPStatusCheckerBlocksIPv6SpecialUseAddresses(t *testing.T) {
	tests := []string{
		"100::1",
		"2001::1",
		"2001:2::1",
		"2001:db8::1",
		"2002::1",
		"64:ff9b::1",
	}

	for _, value := range tests {
		t.Run(value, func(t *testing.T) {
			checker := NewPDPStatusChecker(PDPStatusCheckerOptions{Timeout: time.Second})
			got := checker.CheckDataSetCreationStatus(t.Context(), DataSetCreationStatusInput{
				StatusURL:     "http://[" + value + "]:80/pdp/data-sets/created/" + testCreateDataSetTxHash,
				TransactionID: testCreateDataSetTxHash,
			})

			if got.State != PDPStatusUnavailable || !strings.Contains(got.Error, "private network") {
				t.Fatalf("status = %#v, want private network unavailable", got)
			}
		})
	}
}
