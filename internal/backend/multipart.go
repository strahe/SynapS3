package backend

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/google/uuid"
	"github.com/strahe/synaps3/internal/cache"
	"github.com/strahe/synaps3/internal/db/repository"
	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/objectcrypt"
	"github.com/strahe/synaps3/internal/objectlimits"
	"github.com/strahe/synaps3/internal/objectreader"
	"github.com/strahe/synaps3/internal/observability"
	versitybackend "github.com/versity/versitygw/backend"
	"github.com/versity/versitygw/s3err"
	"github.com/versity/versitygw/s3response"
)

// multipartRollbackTimeout bounds releasing an upload after a failed
// completion, which runs even when the request was canceled.
const multipartRollbackTimeout = 10 * time.Second

func (b *SynapseBackend) CreateMultipartUpload(ctx context.Context, input s3response.CreateMultipartUploadInput) (s3response.InitiateMultipartUploadResult, error) {
	ctx = snapshotRequestContext(ctx)

	bucketName := derefStr(input.Bucket)
	keyName := derefStr(input.Key)
	if err := validateObjectKey(keyName); err != nil {
		return s3response.InitiateMultipartUploadResult{}, err
	}
	if versitybackend.HasSSEC(input.SSECustomerAlgorithm, input.SSECustomerKey, input.SSECustomerKeyMD5) {
		return s3response.InitiateMultipartUploadResult{}, s3err.GetAPIError(s3err.ErrNotImplemented)
	}

	bucket, err := b.requireWritableBucket(ctx, bucketName)
	if err != nil {
		return s3response.InitiateMultipartUploadResult{}, err
	}

	uploadID := uuid.New().String()

	meta := make(map[string]string)
	if input.Metadata != nil {
		meta = input.Metadata
	}

	upload := &model.MultipartUpload{
		BucketID:    bucket.ID,
		Key:         keyName,
		UploadID:    uploadID,
		ContentType: stringOrDefault(input.ContentType, "application/octet-stream"),
		Metadata:    meta,
		SystemMetadata: model.ObjectSystemMetadata{
			CacheControl:       derefStr(input.CacheControl),
			ContentDisposition: derefStr(input.ContentDisposition),
			ContentEncoding:    derefStr(input.ContentEncoding),
			ContentLanguage:    derefStr(input.ContentLanguage),
			Expires:            derefStr(input.Expires),
		},
		Status: model.MultipartStatusInitiated,
	}
	if err := b.repos.Multiparts.Create(ctx, upload); err != nil {
		return s3response.InitiateMultipartUploadResult{}, fmt.Errorf("creating multipart upload: %w", err)
	}

	b.logger.Info("multipart upload initiated", "bucket", bucketName, "key", keyName, "uploadID", uploadID)
	return s3response.InitiateMultipartUploadResult{
		Bucket:   bucketName,
		Key:      keyName,
		UploadId: uploadID,
	}, nil
}

func (b *SynapseBackend) UploadPart(ctx context.Context, input *s3.UploadPartInput) (*s3.UploadPartOutput, error) {
	ctx = snapshotRequestContext(ctx)

	if input == nil {
		return nil, invalidArgument("Bucket")
	}
	if input.Bucket == nil || input.Key == nil || input.UploadId == nil || input.PartNumber == nil {
		return nil, missingRequiredArgument(
			requiredArg("Bucket", input.Bucket == nil),
			requiredArg("Key", input.Key == nil),
			requiredArg("UploadId", input.UploadId == nil),
			requiredArg("PartNumber", input.PartNumber == nil),
		)
	}
	if versitybackend.HasSSEC(input.SSECustomerAlgorithm, input.SSECustomerKey, input.SSECustomerKeyMD5) {
		return nil, s3err.GetAPIError(s3err.ErrNotImplemented)
	}

	upload, bucket, err := b.getActiveUpload(ctx, *input.UploadId, *input.Bucket)
	if err != nil {
		return nil, err
	}
	if upload.Key != *input.Key {
		return nil, s3err.GetAPIError(s3err.ErrNoSuchUpload)
	}
	limit := objectlimits.MaxObjectSize(bucket.Encrypted())

	partNum := int(*input.PartNumber)
	if partNum < 1 || partNum > 10000 {
		return nil, s3err.GetInvalidArgumentErr(s3err.InvalidArgPartNumber, fmt.Sprint(*input.PartNumber))
	}

	// A part is reserved at its declared length, so an oversized one is rejected
	// before it can be mistaken for a full cache.
	if input.ContentLength != nil && *input.ContentLength > limit {
		return nil, objectSizeAPIError(objectlimits.TooLarge(*input.ContentLength, limit))
	}

	body, err := withWriteChecksum(input.Body, writeChecksums{
		CRC32: input.ChecksumCRC32, CRC32C: input.ChecksumCRC32C,
		SHA1: input.ChecksumSHA1, SHA256: input.ChecksumSHA256,
		CRC64NVME: input.ChecksumCRC64NVME, SHA512: input.ChecksumSHA512,
		MD5: input.ChecksumMD5, XXHASH64: input.ChecksumXXHASH64,
		XXHASH3: input.ChecksumXXHASH3, XXHASH128: input.ChecksumXXHASH128,
	})
	if err != nil {
		return nil, contentWriteError(err)
	}

	staged, err := b.cache.PutPartStaged(ctx, *input.UploadId, partNum, objectlimits.LimitFOCUploadReader(b.transferCounters.WrapReader(observability.ClientUpload, body), limit), declaredWriteSize(input.ContentLength))
	if err != nil {
		if errors.Is(err, objectlimits.ErrTooLarge) {
			return nil, objectSizeAPIError(err)
		}
		return nil, contentWriteError(fmt.Errorf("caching part: %w", err))
	}

	defer func() { _ = staged.Rollback() }()
	cacheInfo, err := b.publishPart(ctx, *input.Bucket, *input.Key, *input.UploadId, partNum, staged)
	if err != nil {
		return nil, err
	}

	etag := fmt.Sprintf(`"%s"`, cacheInfo.ETag)
	return &s3.UploadPartOutput{
		ETag: &etag,
	}, nil
}

func (b *SynapseBackend) UploadPartCopy(ctx context.Context, input *s3.UploadPartCopyInput) (s3response.CopyPartResult, error) {
	ctx = snapshotRequestContext(ctx)

	if input == nil {
		return s3response.CopyPartResult{}, invalidArgument("Bucket")
	}
	if input.Bucket == nil || input.Key == nil || input.UploadId == nil ||
		input.PartNumber == nil || input.CopySource == nil {
		return s3response.CopyPartResult{}, missingRequiredArgument(
			requiredArg("Bucket", input.Bucket == nil),
			requiredArg("Key", input.Key == nil),
			requiredArg("UploadId", input.UploadId == nil),
			requiredArg("PartNumber", input.PartNumber == nil),
			requiredArg(copySourceArgumentName, input.CopySource == nil),
		)
	}
	if versitybackend.HasSSEC(input.SSECustomerAlgorithm, input.SSECustomerKey, input.SSECustomerKeyMD5,
		input.CopySourceSSECustomerAlgorithm, input.CopySourceSSECustomerKey, input.CopySourceSSECustomerKeyMD5) {
		return s3response.CopyPartResult{}, s3err.GetAPIError(s3err.ErrNotImplemented)
	}

	upload, bucket, err := b.getActiveUpload(ctx, *input.UploadId, *input.Bucket)
	if err != nil {
		return s3response.CopyPartResult{}, err
	}
	if upload.Key != *input.Key {
		return s3response.CopyPartResult{}, s3err.GetAPIError(s3err.ErrNoSuchUpload)
	}

	partNum := int(*input.PartNumber)
	if partNum < 1 || partNum > 10000 {
		return s3response.CopyPartResult{}, s3err.GetInvalidArgumentErr(s3err.InvalidArgPartNumber, fmt.Sprint(*input.PartNumber))
	}
	if input.CopySourceRange != nil && *input.CopySourceRange != "" {
		return s3response.CopyPartResult{}, s3err.GetAPIError(s3err.ErrNotImplemented)
	}

	// Parse and validate source object
	srcBucketName, srcKey, srcVersionID, err := parseCopySource(*input.CopySource)
	if err != nil {
		return s3response.CopyPartResult{}, s3err.GetInvalidArgumentErr(s3err.InvalidArgCopySourceObject, *input.CopySource)
	}

	limit := objectlimits.MaxObjectSize(bucket.Encrypted())
	check := func(version *model.ObjectVersion) error {
		if err := evaluateReadConditions(version.ETag, version.CreatedAt, versitybackend.PreConditions{
			IfMatch: input.CopySourceIfMatch, IfNoneMatch: input.CopySourceIfNoneMatch,
			IfModSince: input.CopySourceIfModifiedSince, IfUnmodeSince: input.CopySourceIfUnmodifiedSince,
		}, true); err != nil {
			return err
		}
		if version.Size > limit {
			return objectSizeAPIError(objectlimits.TooLarge(version.Size, limit))
		}
		return nil
	}
	var srcResult *objectreader.Result
	if srcVersionID != "" {
		srcResult, err = b.objectReader.OpenVersion(ctx, srcBucketName, srcKey, srcVersionID, objectreader.S3Visibility, check)
	} else {
		srcResult, err = b.objectReader.Open(ctx, srcBucketName, srcKey, objectreader.S3Visibility, check)
	}
	if err != nil {
		return s3response.CopyPartResult{}, b.objectReaderError(err)
	}
	defer func() { _ = srcResult.Body.Close() }()

	staged, err := b.cache.PutPartStaged(ctx, *input.UploadId, partNum, objectlimits.LimitFOCUploadReader(srcResult.Body, limit), srcResult.Size)
	if err != nil {
		if errors.Is(err, objectlimits.ErrTooLarge) {
			return s3response.CopyPartResult{}, objectSizeAPIError(err)
		}
		return s3response.CopyPartResult{}, contentWriteError(fmt.Errorf("caching copied part: %w", err))
	}

	defer func() { _ = staged.Rollback() }()
	// Release the source's read permit before publishPart takes the upload permit.
	if err := srcResult.Body.Close(); err != nil {
		return s3response.CopyPartResult{}, err
	}
	cacheInfo, err := b.publishPart(ctx, *input.Bucket, *input.Key, *input.UploadId, partNum, staged)
	if err != nil {
		return s3response.CopyPartResult{}, err
	}

	etag := fmt.Sprintf(`"%s"`, cacheInfo.ETag)
	now := time.Now()
	return s3response.CopyPartResult{
		ETag:                &etag,
		LastModified:        now,
		CopySourceVersionId: srcResult.VersionID,
	}, nil
}

func (b *SynapseBackend) publishPart(ctx context.Context, bucket, key, uploadID string, partNumber int, staged *cache.StagedObject) (*cache.ObjectInfo, error) {
	release, err := b.cacheGate.HoldUpload(ctx, uploadID)
	if err != nil {
		return nil, err
	}
	defer release()
	upload, _, err := b.getActiveUpload(ctx, uploadID, bucket)
	if err != nil {
		return nil, err
	}
	if upload.Key != key {
		return nil, s3err.GetAPIError(s3err.ErrNoSuchUpload)
	}
	if err := staged.Commit(); err != nil {
		return nil, contentWriteError(err)
	}
	info := staged.Info
	if err := b.repos.Multiparts.CreatePart(ctx, &model.MultipartPart{
		UploadID: uploadID, PartNumber: partNumber, Size: info.Size, ETag: info.ETag, Checksum: &info.Checksum,
	}); err != nil {
		return nil, fmt.Errorf("recording part: %w", err)
	}
	return info, nil
}

func (b *SynapseBackend) CompleteMultipartUpload(ctx context.Context, input *s3.CompleteMultipartUploadInput) (s3response.CompleteMultipartUploadResult, string, error) {
	ctx = snapshotRequestContext(ctx)

	if input == nil {
		return s3response.CompleteMultipartUploadResult{}, "", invalidArgument("Bucket")
	}
	if input.Bucket == nil || input.Key == nil || input.UploadId == nil {
		return s3response.CompleteMultipartUploadResult{}, "", missingRequiredArgument(
			requiredArg("Bucket", input.Bucket == nil),
			requiredArg("Key", input.Key == nil),
			requiredArg("UploadId", input.UploadId == nil),
		)
	}
	if input.MultipartUpload == nil || len(input.MultipartUpload.Parts) == 0 {
		return s3response.CompleteMultipartUploadResult{}, "", s3err.GetAPIError(s3err.ErrMalformedXML)
	}
	if versitybackend.HasSSEC(input.SSECustomerAlgorithm, input.SSECustomerKey, input.SSECustomerKeyMD5) {
		return s3response.CompleteMultipartUploadResult{}, "", s3err.GetAPIError(s3err.ErrNotImplemented)
	}

	bucketName := *input.Bucket
	keyName := *input.Key
	uploadID := *input.UploadId

	release, err := b.cacheGate.HoldUpload(ctx, uploadID)
	if err != nil {
		return s3response.CompleteMultipartUploadResult{}, "", err
	}
	defer release()

	upload, bucket, err := b.getActiveUpload(ctx, uploadID, bucketName)
	if err != nil {
		return s3response.CompleteMultipartUploadResult{}, "", err
	}
	if upload.Key != keyName {
		return s3response.CompleteMultipartUploadResult{}, "", s3err.GetAPIError(s3err.ErrNoSuchUpload)
	}
	if err := validateObjectKey(upload.Key); err != nil {
		return s3response.CompleteMultipartUploadResult{}, "", err
	}

	// CAS: initiated → completing
	if err := b.repos.Multiparts.SetStatus(ctx, uploadID, model.MultipartStatusInitiated, model.MultipartStatusCompleting); err != nil {
		return s3response.CompleteMultipartUploadResult{}, "", s3err.GetAPIError(s3err.ErrNoSuchUpload)
	}

	// Rollback CAS on any failure before the tx commits the final status. The
	// request context may already be canceled, for example during shutdown, and
	// the upload must not be left completing.
	completed := false
	defer func() {
		if completed {
			return
		}
		rollbackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), multipartRollbackTimeout)
		defer cancel()
		if err := b.repos.Multiparts.SetStatus(rollbackCtx, uploadID, model.MultipartStatusCompleting, model.MultipartStatusInitiated); err != nil {
			b.logger.Warn("releasing multipart upload after a failed completion", "uploadID", uploadID, "error", err)
		}
	}()

	// Validate part list: ascending order, all parts exist
	partNumbers := make([]int, len(input.MultipartUpload.Parts))
	for i, p := range input.MultipartUpload.Parts {
		if p.PartNumber == nil {
			return s3response.CompleteMultipartUploadResult{}, "", s3err.GetAPIError(s3err.ErrInvalidPart)
		}
		partNumbers[i] = int(*p.PartNumber)
		if i > 0 && partNumbers[i] <= partNumbers[i-1] {
			return s3response.CompleteMultipartUploadResult{}, "", s3err.GetAPIError(s3err.ErrInvalidPartOrder)
		}
	}

	dbParts, err := b.repos.Multiparts.GetPartsByNumbers(ctx, uploadID, partNumbers)
	if err != nil {
		return s3response.CompleteMultipartUploadResult{}, "", fmt.Errorf("querying parts: %w", err)
	}
	if len(dbParts) != len(partNumbers) {
		return s3response.CompleteMultipartUploadResult{}, "", s3err.GetAPIError(s3err.ErrInvalidPart)
	}

	// Validate ETags match
	dbPartMap := make(map[int]*model.MultipartPart, len(dbParts))
	for i := range dbParts {
		dbPartMap[dbParts[i].PartNumber] = &dbParts[i]
	}
	for _, p := range input.MultipartUpload.Parts {
		dbPart := dbPartMap[int(*p.PartNumber)]
		if p.ETag != nil {
			inputETag := strings.Trim(*p.ETag, `"`)
			if inputETag != dbPart.ETag {
				return s3response.CompleteMultipartUploadResult{}, "", s3err.GetAPIError(s3err.ErrInvalidPart)
			}
		}
	}
	limit := objectlimits.MaxObjectSize(bucket.Encrypted())
	totalSize := int64(0)
	for _, pn := range partNumbers {
		size := dbPartMap[pn].Size
		if size > limit || totalSize > limit-size {
			return s3response.CompleteMultipartUploadResult{}, "", objectSizeAPIError(objectlimits.TooLarge(limit+1, limit))
		}
		totalSize += size
	}

	versionID := model.NewVersionID()

	// An object held in the database is not encrypted.
	var seal *sealing
	var form cache.StoredForm
	if key := objectcrypt.KeyOf(bucket); key != nil && totalSize >= objectlimits.MinFOCUploadSize {
		seal = &sealing{crypt: b.crypt, key: *key}
		form = seal.form
	}
	// Assemble into a staged file; the destination is content-addressed and
	// only nameable once the staged checksum resolves a content row.
	file, assembledETags, err := b.cache.AssemblePartsStaged(ctx, bucketName, stagingCacheKey(versionID), uploadID, partNumbers, form)
	if err != nil {
		return s3response.CompleteMultipartUploadResult{}, "", contentWriteError(fmt.Errorf("assembling parts: %w", err))
	}
	defer func() { _ = file.Rollback() }()
	staged := &stagedWrite{file: file, size: file.Info.Size}
	if seal != nil {
		staged = seal.staged(file)
	}

	if staged.size != totalSize || len(assembledETags) != len(partNumbers) {
		return s3response.CompleteMultipartUploadResult{}, "", s3err.GetAPIError(s3err.ErrInvalidPart)
	}
	for i, pn := range partNumbers {
		if assembledETags[i] != dbPartMap[pn].ETag {
			return s3response.CompleteMultipartUploadResult{}, "", s3err.GetAPIError(s3err.ErrInvalidPart)
		}
	}

	// Compute S3 multipart ETag from DB-recorded ETags (source of truth, not re-derived from files)
	orderedETags := make([]string, len(partNumbers))
	for i, pn := range partNumbers {
		orderedETags[i] = dbPartMap[pn].ETag
	}
	s3ETag, err := computeMultipartETag(orderedETags)
	if err != nil {
		return s3response.CompleteMultipartUploadResult{}, "", fmt.Errorf("computing multipart ETag: %w", err)
	}

	version := &model.ObjectVersion{
		VersionID:         versionID,
		BucketID:          upload.BucketID,
		Key:               keyName,
		Size:              staged.size,
		ETag:              s3ETag,
		ContentType:       upload.ContentType,
		Metadata:          upload.Metadata,
		SystemMetadata:    upload.SystemMetadata,
		MultipartUploadID: &uploadID,
	}
	// Atomic: create object version + enqueue any needed task + finalize upload status
	finish := func(txRepos *repository.Repositories) error {
		// The transaction may run again, and creating a version fills it in.
		attempt := *version
		objectID, err := txRepos.Objects.CreateVersionAndSetCurrent(ctx, &attempt, writeObjectCondition(input.IfMatch, input.IfNoneMatch))
		if err != nil {
			return fmt.Errorf("creating assembled object version: %w", err)
		}
		if attempt.ContentID != nil {
			if err := b.enqueuePostWriteTask(ctx, txRepos, objectID, versionID, attempt.ContentID); err != nil {
				return err
			}
		}

		if err := txRepos.Multiparts.SetStatus(ctx, uploadID, model.MultipartStatusCompleting, model.MultipartStatusCompleted); err != nil {
			return err
		}
		// Object attributes list the upload's parts, so parts left out of the
		// object must not remain listed.
		return txRepos.Multiparts.DeletePartsExcept(ctx, uploadID, partNumbers)
	}

	if staged.size < objectlimits.MinFOCUploadSize {
		// Too small for Filecoin: the assembled bytes go into the version and the
		// staged file is discarded.
		data, err := readStaged(file)
		if err != nil {
			return s3response.CompleteMultipartUploadResult{}, "", contentWriteError(fmt.Errorf("reading assembled parts: %w", err))
		}
		holdInDatabase(version, data)
		version.ETag = s3ETag
		if err := b.repos.WithTx(ctx, finish); err != nil {
			return s3response.CompleteMultipartUploadResult{}, "", contentWriteError(err)
		}
	} else {
		content, err := b.ensureContentForBytes(ctx, b.repos, bucket, staged)
		if err != nil {
			return s3response.CompleteMultipartUploadResult{}, "", err
		}
		version.ContentID = &content.ID
		cacheKey := model.ContentCacheKey(content.ID)
		cacheCommitted := false
		err = b.cacheGate.Commit(ctx, cacheKey, func() error {
			if err := file.CommitAs(bucketName, cacheKey); err != nil {
				return fmt.Errorf("committing assembled cache file: %w", err)
			}
			cacheCommitted = true
			return b.repos.WithTx(ctx, finish)
		})
		if err != nil {
			b.abandonFailedWriteContent(ctx, bucketName, content.ID, cacheCommitted, "orphaned content cache file after multipart complete tx failure")
			return s3response.CompleteMultipartUploadResult{}, "", contentWriteError(err)
		}
	}
	completed = true

	// Clean up multipart parts from cache (best-effort)
	_ = b.cache.DeleteUpload(ctx, uploadID)

	etag := fmt.Sprintf(`"%s"`, s3ETag)
	b.logger.Info("multipart upload completed", "bucket", bucketName, "key", keyName, "uploadID", uploadID, "parts", len(partNumbers), "versionID", versionID)

	return s3response.CompleteMultipartUploadResult{
		Bucket: &bucketName,
		Key:    &keyName,
		ETag:   &etag,
	}, versionID, nil
}

// ReleaseInterruptedMultipartCompletions lets uploads that a stopped process
// left completing be completed or aborted again. It must run before the S3
// server accepts requests, while no completion can be in flight.
func (b *SynapseBackend) ReleaseInterruptedMultipartCompletions(ctx context.Context) (int64, error) {
	ctx = snapshotRequestContext(ctx)

	return b.repos.Multiparts.ReleaseInterruptedCompletions(ctx)
}

func (b *SynapseBackend) AbortMultipartUpload(ctx context.Context, input *s3.AbortMultipartUploadInput) error {
	ctx = snapshotRequestContext(ctx)

	if input == nil {
		return invalidArgument("Bucket")
	}
	if input.Bucket == nil || input.Key == nil || input.UploadId == nil {
		return missingRequiredArgument(
			requiredArg("Bucket", input.Bucket == nil),
			requiredArg("Key", input.Key == nil),
			requiredArg("UploadId", input.UploadId == nil),
		)
	}

	release, err := b.cacheGate.HoldUpload(ctx, *input.UploadId)
	if err != nil {
		return err
	}
	defer release()

	upload, _, err := b.getActiveUpload(ctx, *input.UploadId, *input.Bucket)
	if err != nil {
		return err
	}
	if upload.Key != *input.Key {
		return s3err.GetAPIError(s3err.ErrNoSuchUpload)
	}

	// CAS: initiated → aborted
	if err := b.repos.Multiparts.SetStatus(ctx, *input.UploadId, model.MultipartStatusInitiated, model.MultipartStatusAborted); err != nil {
		return s3err.GetAPIError(s3err.ErrNoSuchUpload)
	}

	// Clean up parts from cache and DB (best-effort for cache)
	_ = b.cache.DeleteUpload(ctx, *input.UploadId)
	_ = b.repos.Multiparts.DeleteParts(ctx, *input.UploadId)

	b.logger.Info("multipart upload aborted", "bucket", *input.Bucket, "key", *input.Key, "uploadID", *input.UploadId)
	return nil
}

func (b *SynapseBackend) ListMultipartUploads(ctx context.Context, input *s3.ListMultipartUploadsInput) (s3response.ListMultipartUploadsResult, error) {
	ctx = snapshotRequestContext(ctx)

	if input == nil {
		return s3response.ListMultipartUploadsResult{}, invalidArgument("Bucket")
	}
	if input.Bucket == nil {
		return s3response.ListMultipartUploadsResult{}, invalidArgument("Bucket")
	}

	bucket, err := b.getBucket(ctx, *input.Bucket)
	if err != nil {
		return s3response.ListMultipartUploadsResult{}, err
	}

	maxUploads := 1000
	if input.MaxUploads != nil {
		maxUploads = int(*input.MaxUploads)
	}

	prefix := derefStr(input.Prefix)
	keyMarker := derefStr(input.KeyMarker)
	uploadIDMarker := derefStr(input.UploadIdMarker)

	uploads, err := b.repos.Multiparts.ListByBucket(ctx, bucket.ID, prefix, keyMarker, uploadIDMarker, maxUploads+1)
	if err != nil {
		return s3response.ListMultipartUploadsResult{}, fmt.Errorf("listing multipart uploads: %w", err)
	}

	result := s3response.ListMultipartUploadsResult{
		Bucket:     *input.Bucket,
		Prefix:     prefix,
		KeyMarker:  keyMarker,
		MaxUploads: maxUploads,
	}

	if len(uploads) > maxUploads {
		uploads = uploads[:maxUploads]
		result.IsTruncated = true
		result.NextKeyMarker = uploads[len(uploads)-1].Key
		result.NextUploadIDMarker = uploads[len(uploads)-1].UploadID
	}

	for _, u := range uploads {
		result.Uploads = append(result.Uploads, s3response.Upload{
			Key:       u.Key,
			UploadID:  u.UploadID,
			Initiated: u.CreatedAt,
		})
	}

	return result, nil
}

func (b *SynapseBackend) ListParts(ctx context.Context, input *s3.ListPartsInput) (s3response.ListPartsResult, error) {
	ctx = snapshotRequestContext(ctx)

	if input == nil {
		return s3response.ListPartsResult{}, invalidArgument("Bucket")
	}
	if input.Bucket == nil || input.Key == nil || input.UploadId == nil {
		return s3response.ListPartsResult{}, missingRequiredArgument(
			requiredArg("Bucket", input.Bucket == nil),
			requiredArg("Key", input.Key == nil),
			requiredArg("UploadId", input.UploadId == nil),
		)
	}
	if versitybackend.HasSSEC(input.SSECustomerAlgorithm, input.SSECustomerKey, input.SSECustomerKeyMD5) {
		return s3response.ListPartsResult{}, s3err.GetAPIError(s3err.ErrNotImplemented)
	}

	upload, _, err := b.getActiveUpload(ctx, *input.UploadId, *input.Bucket)
	if err != nil {
		return s3response.ListPartsResult{}, err
	}
	if upload.Key != *input.Key {
		return s3response.ListPartsResult{}, s3err.GetAPIError(s3err.ErrNoSuchUpload)
	}

	maxParts := 1000
	if input.MaxParts != nil {
		maxParts = int(*input.MaxParts)
	}

	partMarker := 0
	if input.PartNumberMarker != nil {
		if v := *input.PartNumberMarker; v != "" {
			// PartNumberMarker is a string in the AWS SDK; parse to int
			_, _ = fmt.Sscanf(v, "%d", &partMarker)
		}
	}

	parts, err := b.repos.Multiparts.GetParts(ctx, *input.UploadId, partMarker, maxParts+1)
	if err != nil {
		return s3response.ListPartsResult{}, fmt.Errorf("listing parts: %w", err)
	}

	result := s3response.ListPartsResult{
		Bucket:           *input.Bucket,
		Key:              *input.Key,
		UploadID:         *input.UploadId,
		MaxParts:         maxParts,
		PartNumberMarker: partMarker,
	}

	if len(parts) > maxParts {
		if maxParts > 0 {
			parts = parts[:maxParts]
			result.NextPartNumberMarker = parts[len(parts)-1].PartNumber
		} else {
			parts = nil
		}
		result.IsTruncated = true
	}

	for _, p := range parts {
		etag := fmt.Sprintf(`"%s"`, p.ETag)
		result.Parts = append(result.Parts, s3response.Part{
			PartNumber:   p.PartNumber,
			LastModified: p.CreatedAt,
			ETag:         etag,
			Size:         p.Size,
		})
	}

	return result, nil
}

// getActiveUpload retrieves a multipart upload that is in "initiated" status
// and belongs to the given bucket.
func (b *SynapseBackend) getActiveUpload(ctx context.Context, uploadID, bucketName string) (*model.MultipartUpload, *model.Bucket, error) {
	bucket, err := b.getBucket(ctx, bucketName)
	if err != nil {
		return nil, nil, err
	}

	upload, err := b.repos.Multiparts.GetByUploadID(ctx, uploadID)
	if err != nil {
		return nil, nil, fmt.Errorf("querying multipart upload: %w", err)
	}
	if upload == nil || upload.BucketID != bucket.ID || upload.Status != model.MultipartStatusInitiated {
		return nil, nil, s3err.GetAPIError(s3err.ErrNoSuchUpload)
	}
	return upload, bucket, nil
}

// computeMultipartETag produces the S3 multipart ETag:
// MD5(concat(part-MD5-as-binary-digests))-N
func computeMultipartETag(partETags []string) (string, error) {
	h := md5.New()
	for _, etag := range partETags {
		raw, err := hex.DecodeString(etag)
		if err != nil {
			return "", fmt.Errorf("invalid part ETag %q: %w", etag, err)
		}
		h.Write(raw)
	}
	return fmt.Sprintf("%s-%d", hex.EncodeToString(h.Sum(nil)), len(partETags)), nil
}
