//go:build systemtest

package system_test

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"testing"
	"time"

	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/strahe/synaps3/internal/systemtest"
	"github.com/strahe/synaps3/internal/testwait"
	"github.com/strahe/synaps3/tests/testutil/e2e"
)

const (
	// ingressDeclaredLength is the body length the flood requests announce.
	ingressDeclaredLength = 40 << 30
	// ingressFloodLimit is where a flood gives up on the server closing.
	ingressFloodLimit = 64 << 20
)

func TestSystemS3IngressStopsReadingRejectedBodies(t *testing.T) {
	harness := startIngressHarness(t, systemtest.HarnessOptions{})
	admin := e2e.NewAdminClient(t, harness.AdminURL)
	admin.Login(t, t.Context(), systemtest.AdminUsername, systemtest.AdminPassword)
	client := e2e.NewUnixSocketS3Client(harness.S3SocketPath(), systemtest.OwnerAccess, systemtest.OwnerSecret)
	bucket := "ingress-rejected"
	if _, err := client.CreateBucket(t.Context(), &awss3.CreateBucketInput{Bucket: &bucket}); err != nil {
		t.Fatal(err)
	}
	waitForBucketReady(t, admin, bucket)

	t.Run("undecodable path without credentials", func(t *testing.T) {
		head := fmt.Sprintf("PUT /%%zz HTTP/1.1\r\nHost: synaps3.system.test\r\nContent-Length: %d\r\n\r\n", ingressDeclaredLength)
		status, body := floodRequest(t, harness.S3SocketPath(), head)
		if status != http.StatusBadRequest {
			t.Fatalf("response = %d %s, want 400", status, body)
		}
	})

	t.Run("multipart form without credentials", func(t *testing.T) {
		tempDir := t.TempDir()
		t.Setenv("TMPDIR", tempDir)
		head := fmt.Sprintf("POST /%s HTTP/1.1\r\nHost: synaps3.system.test\r\n"+
			"Content-Type: multipart/form-data; boundary=ingress\r\nContent-Length: %d\r\n\r\n"+
			"--ingress\r\nContent-Disposition: form-data; name=\"file\"; filename=\"flood.bin\"\r\n"+
			"Content-Type: application/octet-stream\r\n\r\n", bucket, ingressDeclaredLength)
		status, body := floodRequest(t, harness.S3SocketPath(), head)
		if status < 400 || status >= 500 {
			t.Fatalf("response = %d %s, want a client error", status, body)
		}
		entries, err := os.ReadDir(tempDir)
		if err != nil || len(entries) != 0 {
			t.Fatalf("temporary directory holds %d entries, error %v; want none", len(entries), err)
		}
	})

	t.Run("unsigned chunked upload with an endless trailer", func(t *testing.T) {
		key := "endless-trailer.bin"
		payload := bytes.Repeat([]byte("t"), 1024)
		request, err := http.NewRequestWithContext(t.Context(), http.MethodPut, "http://synaps3.system.test/"+bucket+"/"+key, nil)
		if err != nil {
			t.Fatal(err)
		}
		request.ContentLength = ingressDeclaredLength
		request.Header.Set("Content-Encoding", "aws-chunked")
		request.Header.Set("X-Amz-Decoded-Content-Length", fmt.Sprint(len(payload)))
		request.Header.Set("X-Amz-Trailer", "x-amz-checksum-crc32")
		matrixSignRequest(t, request, "STREAMING-UNSIGNED-PAYLOAD-TRAILER")
		var head bytes.Buffer
		fmt.Fprintf(&head, "PUT %s HTTP/1.1\r\nHost: %s\r\nContent-Length: %d\r\n", request.URL.RequestURI(), request.URL.Host, request.ContentLength)
		if err := request.Header.Write(&head); err != nil {
			t.Fatal(err)
		}
		fmt.Fprintf(&head, "\r\n%x\r\n%s\r\n0\r\nx-amz-checksum-crc32:", len(payload), payload)

		status, body := floodRequest(t, harness.S3SocketPath(), head.String())
		if status != http.StatusBadRequest {
			t.Fatalf("response = %d %s, want 400", status, body)
		}
		versions, err := client.ListObjectVersions(t.Context(), &awss3.ListObjectVersionsInput{Bucket: &bucket, Prefix: &key})
		if err != nil || len(versions.Versions) != 0 {
			t.Fatalf("rejected upload left versions: %#v, %v", versions, err)
		}
	})
}

func TestSystemS3IngressClosesStalledConnections(t *testing.T) {
	const timeout = time.Second
	harness := startIngressHarness(t, systemtest.HarnessOptions{ServerReadStallTimeout: timeout, ServerWriteStallTimeout: timeout})
	ctx := t.Context()
	admin := e2e.NewAdminClient(t, harness.AdminURL)
	admin.Login(t, ctx, systemtest.AdminUsername, systemtest.AdminPassword)
	client := e2e.NewUnixSocketS3Client(harness.S3SocketPath(), systemtest.OwnerAccess, systemtest.OwnerSecret)
	bucket := "ingress-stalled"
	if _, err := client.CreateBucket(ctx, &awss3.CreateBucketInput{Bucket: &bucket}); err != nil {
		t.Fatal(err)
	}
	waitForBucketReady(t, admin, bucket)

	t.Run("request header", func(t *testing.T) {
		connection := dialS3(t, harness)
		if _, err := io.WriteString(connection, "GET / HTTP/1.1\r\nHost: synaps3.system.test\r\n"); err != nil {
			t.Fatal(err)
		}
		requireClosedByServer(t, connection)
	})

	t.Run("upload", func(t *testing.T) {
		const size = 64 << 20
		key := "stalled-upload.bin"
		request, err := http.NewRequestWithContext(ctx, http.MethodPut, "http://synaps3.system.test/"+bucket+"/"+key, nil)
		if err != nil {
			t.Fatal(err)
		}
		request.ContentLength = size
		matrixSignRequest(t, request, "UNSIGNED-PAYLOAD")
		connection := dialS3(t, harness)
		if _, err := fmt.Fprintf(connection, "PUT %s HTTP/1.1\r\nHost: %s\r\nContent-Length: %d\r\n", request.URL.RequestURI(), request.URL.Host, request.ContentLength); err != nil {
			t.Fatal(err)
		}
		if err := request.Header.Write(connection); err != nil {
			t.Fatal(err)
		}
		if _, err := io.WriteString(connection, "\r\n"); err != nil {
			t.Fatal(err)
		}
		chunk := make([]byte, 64<<10)
		for sent := 0; harness.CacheCapacity().ReservedBytes == 0; sent += len(chunk) {
			if sent+len(chunk) >= size {
				t.Fatal("upload reserved no cache space before its body ran out")
			}
			if _, err := connection.Write(chunk); err != nil {
				t.Fatal(err)
			}
		}

		requireClosedByServer(t, connection)
		e2e.Eventually(t, ctx, testwait.Timeout, "stalled upload to release its cache reservation", func(context.Context) (int64, bool, error) {
			reserved := harness.CacheCapacity().ReservedBytes
			return reserved, reserved == 0, nil
		})
		versions, err := client.ListObjectVersions(ctx, &awss3.ListObjectVersionsInput{Bucket: &bucket, Prefix: &key})
		if err != nil || len(versions.Versions) != 0 {
			t.Fatalf("stalled upload left versions: %#v, %v", versions, err)
		}
	})

	t.Run("download", func(t *testing.T) {
		key := "stalled-download.bin"
		body := bytes.Repeat([]byte("stalled download\n"), 1<<20)
		if _, err := client.PutObject(ctx, &awss3.PutObjectInput{Bucket: &bucket, Key: &key, Body: bytes.NewReader(body)}); err != nil {
			t.Fatal(err)
		}
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://synaps3.system.test/"+bucket+"/"+key, nil)
		if err != nil {
			t.Fatal(err)
		}
		matrixSignRequest(t, request, "UNSIGNED-PAYLOAD")
		connection := dialS3(t, harness)
		if err := request.Write(connection); err != nil {
			t.Fatal(err)
		}
		response, err := http.ReadResponse(bufio.NewReader(connection), request)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = response.Body.Close() }()
		if response.StatusCode != http.StatusOK || response.ContentLength != int64(len(body)) {
			t.Fatalf("GET = %d with Content-Length %d, want 200 with %d", response.StatusCode, response.ContentLength, len(body))
		}

		// Reading would let the server go on writing, so its close is seen
		// from the write side.
		e2e.Eventually(t, ctx, testwait.Timeout, "server to close the unread download", func(context.Context) (string, bool, error) {
			_, err := connection.Write([]byte(" "))
			if timedOut(err) {
				t.Fatalf("server left the unread download open: %v", err)
			}
			return fmt.Sprint(err), err != nil, nil
		})
		received, err := io.Copy(io.Discard, response.Body)
		if received >= int64(len(body)) || timedOut(err) {
			t.Fatalf("received %d of %d bytes of the download, error %v; want a response the server cut off", received, len(body), err)
		}
	})
}

func startIngressHarness(t *testing.T, options systemtest.HarnessOptions) *systemtest.Harness {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
	harness, err := newSystemHarness(t, logger, options)
	if err != nil {
		t.Fatalf("NewHarness: %v", err)
	}
	t.Cleanup(func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := harness.Close(closeCtx); err != nil {
			t.Errorf("Close harness: %v", err)
		}
	})
	return harness
}

func dialS3(t *testing.T, harness *systemtest.Harness) net.Conn {
	t.Helper()
	connection, err := net.DialTimeout("unix", harness.S3SocketPath(), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = connection.Close() })
	if err := connection.SetDeadline(time.Now().Add(testwait.Timeout)); err != nil {
		t.Fatal(err)
	}
	return connection
}

// floodRequest sends head and then body bytes for as long as the server takes
// them. It returns the server's response, and fails the test unless the server
// closes the connection before ingressFloodLimit bytes are sent.
func floodRequest(t *testing.T, socket, head string) (int, []byte) {
	t.Helper()
	connection, err := net.DialTimeout("unix", socket, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = connection.Close() }()
	if err := connection.SetDeadline(time.Now().Add(testwait.Timeout)); err != nil {
		t.Fatal(err)
	}

	type flood struct {
		sent int
		err  error
	}
	flooded := make(chan flood, 1)
	go func() {
		sent, err := io.WriteString(connection, head)
		chunk := make([]byte, 64<<10)
		for err == nil && sent < ingressFloodLimit {
			var n int
			n, err = connection.Write(chunk)
			sent += n
		}
		flooded <- flood{sent, err}
	}()

	response, err := http.ReadResponse(bufio.NewReader(connection), nil)
	if err != nil {
		t.Fatalf("reading the response to a flooded request: %v", err)
	}
	body, err := io.ReadAll(response.Body)
	_ = response.Body.Close()
	if err != nil {
		t.Fatal(err)
	}

	result := <-flooded
	if result.err == nil || timedOut(result.err) {
		t.Fatalf("server took %d body bytes without closing the connection (write error: %v)", result.sent, result.err)
	}
	return response.StatusCode, body
}

// timedOut reports whether err is an expired connection deadline.
func timedOut(err error) bool {
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}

func requireClosedByServer(t *testing.T, connection net.Conn) {
	t.Helper()
	if _, err := io.Copy(io.Discard, connection); err != nil {
		t.Fatalf("server left the stalled connection open: %v", err)
	}
}
