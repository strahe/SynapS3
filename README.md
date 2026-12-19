# SynapS3

[![CI](https://github.com/strahe/SynapS3/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/strahe/SynapS3/actions/workflows/ci.yml)
[![Package](https://img.shields.io/badge/package-GHCR-blue?logo=github)](https://github.com/strahe/SynapS3/pkgs/container/synaps3)
[![Go Version](https://img.shields.io/github/go-mod/go-version/strahe/SynapS3?filename=go.mod)](go.mod)

SynapS3 is an open-source, self-hosted S3-compatible gateway for Filecoin storage.

## Documentation

- [Documentation](https://synaps3.strahe.com/en/)
- [中文文档](https://synaps3.strahe.com/zh/)

## Highlights

- S3-compatible bucket, object, versioning, and multipart APIs.
- Cache-first reads and writes, with Filecoin upload handled in the background.
- Optional per-bucket encryption with keys derived from the wallet.
- Dashboard, Admin API, and CLI for buckets, objects, wallet, tasks, storage providers, settings, and health.
- Single-node deployment with Docker Compose or a source build.

Coming soon: replica repair for storage provider outages.

## Dashboard

![SynapS3 dashboard](docs/assets/readme-dashboard.png)

## Architecture

![SynapS3 architecture](docs/public/architecture-overview.svg)

A write returns success after the object is stored in the local cache and its metadata is committed. Reads use the local cache first, then a committed Filecoin replica. Objects smaller than 127 bytes are stored in the database instead.

Anyone can download the data stored on Filecoin. For encrypted buckets, those downloads contain only ciphertext. See [Data Visibility](https://synaps3.strahe.com/en/concepts/data-visibility.html).

## Core S3 Compatibility

Clients must use path-style addressing. Objects can be at most 1,065,353,216 bytes, or 1,064,304,640 bytes in an encrypted bucket.

| Area | Operation | Status | Notes |
| --- | --- | --- | --- |
| Bucket | `CreateBucket` | ✅ | |
| Bucket | `HeadBucket` | ✅ | |
| Bucket | `ListBuckets` | ✅ | |
| Bucket | `DeleteBucket` | ❌ | Returns `501 NotImplemented`. |
| Bucket | `GetBucketVersioning` | ✅ | Buckets are always versioning-enabled. |
| Bucket | `PutBucketVersioning` | ⚠️ | Accepts `Enabled`; rejects `Suspended`. |
| Bucket ACL | `GetBucketAcl` | ✅ | |
| Bucket ACL | `PutBucketAcl` | ✅ | Grants are enforced; see [Access Control](https://synaps3.strahe.com/en/reference/s3-compatibility.html#access-control). |
| Object ACL | `GetObjectAcl`, `PutObjectAcl` | ❌ | |
| Bucket policy | `GetBucketPolicy`, `PutBucketPolicy`, `DeleteBucketPolicy` | ❌ | Policies are not stored or enforced. |
| Bucket tagging | `GetBucketTagging`, `PutBucketTagging`, `DeleteBucketTagging` | ❌ | |
| Object tagging | `GetObjectTagging`, `PutObjectTagging`, `DeleteObjectTagging` | ❌ | |
| Ownership controls | `GetBucketOwnershipControls` | ⚠️ | Reports `BucketOwnerPreferred`. |
| Ownership controls | `PutBucketOwnershipControls` | ⚠️ | Accepts only `BucketOwnerPreferred`. |
| Ownership controls | `DeleteBucketOwnershipControls` | ⚠️ | The bucket keeps `BucketOwnerPreferred`. |
| Object | `PutObject` | ✅ | |
| Object | `PostObject` | ✅ | |
| Object | `GetObject` | ✅ | Supports a single byte range. A range read of an object on Filecoin that is not cached downloads the whole object from the storage provider. |
| Object | `HeadObject` | ✅ | Returns custom metadata of the requested version. |
| Object | `DeleteObject` | ✅ | See [Versioning and Deletion](https://synaps3.strahe.com/en/reference/s3-compatibility.html#versioning-and-deletion). |
| Object | `DeleteObjects` | ✅ | 1 to 1,000 keys. Reports failures per key; `Quiet=true` omits successful keys. |
| Object | `CopyObject` | ✅ | A source of at least 127 bytes must be in the cache or have a committed replica. |
| Object | `ListObjects` | ✅ | Marker pagination. |
| Object | `ListObjectsV2` | ✅ | Continuation-token pagination. |
| Object | `ListObjectVersions` | ✅ | Lists versions and delete markers. |
| Object | `GetObjectAttributes` | ⚠️ | Returns `ObjectParts` for multipart objects without `TotalPartsCount`. |
| Multipart | `CreateMultipartUpload` | ✅ | |
| Multipart | `UploadPart` | ✅ | |
| Multipart | `UploadPartCopy` | ⚠️ | Whole-object copy only; a source range returns `NotImplemented`. |
| Multipart | `CompleteMultipartUpload` | ✅ | |
| Multipart | `AbortMultipartUpload` | ✅ | |
| Multipart | `ListMultipartUploads` | ✅ | |
| Multipart | `ListParts` | ✅ | |

The S3 server-side encryption headers are not supported; requests with customer-provided keys (SSE-C) return `501 NotImplemented`.

Details are in the [S3 Compatibility reference](https://synaps3.strahe.com/en/reference/s3-compatibility.html). Per-operation and client results appear under **S3 Compatibility** on the **Summary** page of [CI runs on main](https://github.com/strahe/SynapS3/actions/workflows/ci.yml?query=branch%3Amain).

## License

See [LICENSE](LICENSE).
