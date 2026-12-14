//go:build systemtest && s3compat

package system_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/strahe/synaps3/internal/systemtest"
	"github.com/strahe/synaps3/internal/testwait"
	"github.com/strahe/synaps3/tests/testutil/e2e"
)

func TestS3Clients(t *testing.T) { testS3Clients(t, false) }

// The same clients against a bucket that encrypts its objects.
func TestS3ClientsEncrypted(t *testing.T) { testS3Clients(t, true) }

func testS3Clients(t *testing.T, encrypted bool) {
	for _, name := range []string{"aws", "rclone", "mc"} {
		if _, err := exec.LookPath(name); err != nil {
			t.Fatalf("required S3 client %s is unavailable: %v", name, err)
		}
	}

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	harness, err := newSystemHarness(t, logger, systemtest.HarnessOptions{EncryptNewBuckets: encrypted})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := harness.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	endpoint := startS3LoopbackProxy(t, harness.S3SocketPath())
	client := e2e.NewUnixSocketS3Client(harness.S3SocketPath(), systemtest.OwnerAccess, systemtest.OwnerSecret)
	bucket := aws.String("s3-clients")
	if _, err := client.CreateBucket(t.Context(), &s3.CreateBucketInput{Bucket: bucket}); err != nil {
		t.Fatal(err)
	}
	e2e.Eventually(t, t.Context(), testwait.Timeout, "bucket provisioning", func(ctx context.Context) (*s3.PutObjectOutput, bool, error) {
		out, err := client.PutObject(ctx, &s3.PutObjectInput{Bucket: bucket, Key: aws.String("readiness.bin"), Body: bytes.NewReader(bytes.Repeat([]byte("ready"), 26))})
		return out, err == nil, err
	})

	temp := t.TempDir()
	files := []struct {
		name string
		data []byte
	}{
		{"large", bytes.Repeat([]byte("SynapS3 offline CLI compatibility\n"), 8192)},
		{"small", []byte("small object\n")},
		{"empty", nil},
	}
	for _, file := range files {
		if err := os.WriteFile(filepath.Join(temp, file.name+".bin"), file.data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	configFile := filepath.Join(temp, "aws-config")
	if err := os.WriteFile(configFile, []byte("[default]\nregion = us-east-1\ns3 =\n    addressing_style = path\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	commonEnv := []string{
		"HTTP_PROXY=", "HTTPS_PROXY=", "ALL_PROXY=",
		"http_proxy=", "https_proxy=", "all_proxy=",
		"NO_PROXY=127.0.0.1,localhost", "no_proxy=127.0.0.1,localhost",
		"AWS_ACCESS_KEY_ID=" + systemtest.OwnerAccess,
		"AWS_SECRET_ACCESS_KEY=" + systemtest.OwnerSecret,
		"AWS_DEFAULT_REGION=us-east-1",
		"AWS_PROFILE=default",
		"AWS_EC2_METADATA_DISABLED=true",
		"AWS_MAX_ATTEMPTS=2",
		"AWS_CONFIG_FILE=" + configFile,
		"AWS_SHARED_CREDENTIALS_FILE=" + filepath.Join(temp, "no-credentials"),
		"RCLONE_CONFIG=" + filepath.Join(temp, "no-rclone-config"),
		"RCLONE_CONFIG_MATRIX_TYPE=s3",
		"RCLONE_CONFIG_MATRIX_PROVIDER=Other",
		"RCLONE_CONFIG_MATRIX_ACCESS_KEY_ID=" + systemtest.OwnerAccess,
		"RCLONE_CONFIG_MATRIX_SECRET_ACCESS_KEY=" + systemtest.OwnerSecret,
		"RCLONE_CONFIG_MATRIX_ENDPOINT=" + endpoint,
		"RCLONE_CONFIG_MATRIX_REGION=us-east-1",
		"RCLONE_CONFIG_MATRIX_FORCE_PATH_STYLE=true",
		"MC_CONFIG_DIR=" + filepath.Join(temp, "mc"),
		"MC_HOST_matrix=" + strings.Replace(endpoint, "http://", "http://"+systemtest.OwnerAccess+":"+systemtest.OwnerSecret+"@", 1),
	}
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()

	// copy returns the command that copies from to to; one of them is a local
	// path and the other names an object in the bucket.
	for _, tc := range []struct {
		name   string
		remote string
		copy   func(from, to string) []string
	}{
		{
			"AWS_CLI", "s3://s3-clients/",
			func(from, to string) []string {
				return []string{"aws", "--endpoint-url", endpoint, "s3", "cp", "--only-show-errors", from, to}
			},
		},
		{
			"rclone", "matrix:s3-clients/",
			func(from, to string) []string {
				return []string{"rclone", "copyto", from, to, "--retries", "1", "--low-level-retries", "1"}
			},
		},
		{
			"mc", "matrix/s3-clients/",
			func(from, to string) []string { return []string{"mc", "--quiet", "cp", from, to} },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, file := range files {
				t.Run(file.name, func(t *testing.T) {
					object := tc.remote + tc.name + "-" + file.name + ".bin"
					if err := runS3Client(ctx, commonEnv, tc.copy(filepath.Join(temp, file.name+".bin"), object)...); err != nil {
						t.Fatalf("upload: %v", err)
					}
					output := filepath.Join(temp, tc.name+"-"+file.name+"-output.bin")
					if err := runS3Client(ctx, commonEnv, tc.copy(object, output)...); err != nil {
						t.Fatalf("download: %v", err)
					}
					got, err := os.ReadFile(output)
					if err != nil {
						t.Fatal(err)
					}
					if !bytes.Equal(got, file.data) {
						t.Fatalf("downloaded %d bytes differ from the %d uploaded", len(got), len(file.data))
					}
				})
			}
		})
	}

	t.Run("rclone directory markers", func(t *testing.T) {
		tree := filepath.Join(temp, "tree")
		if err := os.MkdirAll(filepath.Join(tree, "empty-dir"), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(tree, "file.txt"), []byte("small object\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := runS3Client(ctx, commonEnv, "rclone", "sync", tree, "matrix:s3-clients/tree",
			"--s3-directory-markers", "--create-empty-src-dirs", "--retries", "1", "--low-level-retries", "1"); err != nil {
			t.Fatalf("sync: %v", err)
		}
		head, err := client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: bucket, Key: aws.String("tree/empty-dir/")})
		if err != nil {
			t.Fatalf("HeadObject for the directory marker: %v", err)
		}
		if aws.ToInt64(head.ContentLength) != 0 {
			t.Fatalf("directory marker length = %d, want an empty object", aws.ToInt64(head.ContentLength))
		}
	})
}

func runS3Client(ctx context.Context, extraEnv []string, args ...string) error {
	cmd := exec.CommandContext(ctx, args[0], args[1:]...)
	cmd.Env = append(os.Environ(), extraEnv...)
	output, err := cmd.CombinedOutput()
	if err != nil {
		message := strings.ReplaceAll(string(output), systemtest.OwnerSecret, "[redacted]")
		message = strings.ReplaceAll(message, systemtest.OwnerAccess, "[redacted]")
		return fmt.Errorf("%s failed: %w: %s", args[0], err, message)
	}
	return nil
}

func startS3LoopbackProxy(t *testing.T, socket string) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		for {
			incoming, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				defer func() { _ = incoming.Close() }()
				upstream, err := net.Dial("unix", socket)
				if err != nil {
					return
				}
				defer func() { _ = upstream.Close() }()
				copyDone := make(chan struct{})
				go func() {
					defer close(copyDone)
					_, _ = io.Copy(upstream, incoming)
					if unix, ok := upstream.(*net.UnixConn); ok {
						_ = unix.CloseWrite()
					}
				}()
				_, _ = io.Copy(incoming, upstream)
				<-copyDone
			}()
		}
	}()
	return "http://" + listener.Addr().String()
}
