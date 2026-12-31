//go:build systemtest && s3compat

package system_test

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"slices"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/strahe/synaps3/tests/testutil/e2e"
)

func testMatrixSmallObjects(t *testing.T, client *s3.Client, bucket string) {
	ctx := t.Context()
	for _, size := range []int{0, 1, 126, 127} {
		content := bytes.Repeat([]byte("s"), size)
		checksum := sha256.Sum256(content)
		t.Run(fmt.Sprintf("%d bytes", size), func(t *testing.T) {
			key := fmt.Sprintf("small/%d.bin", size)
			matrixPutObject(t, client, bucket, key, content)
			e2e.AssertS3Object(t, ctx, client, bucket, key, content, checksum)
			head, err := client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: &bucket, Key: &key})
			if err != nil {
				t.Fatalf("HeadObject: %v", err)
			}
			if aws.ToInt64(head.ContentLength) != int64(size) {
				t.Fatalf("HeadObject length = %d, want %d", aws.ToInt64(head.ContentLength), size)
			}

			copyKey := key + ".copy"
			if _, err := client.CopyObject(ctx, &s3.CopyObjectInput{
				Bucket: &bucket, Key: &copyKey, CopySource: aws.String(bucket + "/" + key),
			}); err != nil {
				t.Fatalf("CopyObject: %v", err)
			}
			e2e.AssertS3Object(t, ctx, client, bucket, copyKey, content, checksum)

			multipartKey := key + ".multipart"
			upload, err := client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: &bucket, Key: &multipartKey})
			if err != nil {
				t.Fatalf("CreateMultipartUpload: %v", err)
			}
			part, err := client.UploadPart(ctx, &s3.UploadPartInput{
				Bucket: &bucket, Key: &multipartKey, UploadId: upload.UploadId, PartNumber: aws.Int32(1), Body: bytes.NewReader(content),
			})
			if err != nil {
				t.Fatalf("UploadPart: %v", err)
			}
			if _, err := client.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{
				Bucket: &bucket, Key: &multipartKey, UploadId: upload.UploadId,
				MultipartUpload: &types.CompletedMultipartUpload{Parts: []types.CompletedPart{{PartNumber: aws.Int32(1), ETag: part.ETag}}},
			}); err != nil {
				t.Fatalf("CompleteMultipartUpload: %v", err)
			}
			e2e.AssertS3Object(t, ctx, client, bucket, multipartKey, content, checksum)
		})
	}

	t.Run("directory marker", func(t *testing.T) {
		marker := "markers/dir/"
		matrixPutObject(t, client, bucket, marker, nil)
		head, err := client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: &bucket, Key: &marker})
		if err != nil {
			t.Fatalf("HeadObject: %v", err)
		}
		if aws.ToInt64(head.ContentLength) != 0 {
			t.Fatalf("HeadObject length = %d, want an empty object", aws.ToInt64(head.ContentLength))
		}
		list, err := client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: &bucket, Prefix: aws.String("markers/"), Delimiter: aws.String("/")})
		if err != nil {
			t.Fatalf("ListObjectsV2: %v", err)
		}
		if !slices.ContainsFunc(list.CommonPrefixes, func(prefix types.CommonPrefix) bool { return aws.ToString(prefix.Prefix) == marker }) {
			t.Fatalf("ListObjectsV2 common prefixes = %+v, want %s", list.CommonPrefixes, marker)
		}
	})
}
