---
title: Data Visibility
description: Learn what anyone can read about your buckets and objects on Filecoin, and what an encrypted bucket protects.
---

# Data Visibility

Data stored on Filecoin is public. Anyone can list the data sets a wallet pays for and download their pieces from the storage providers, without S3 credentials. S3 users, roles, and bucket ACLs control access through SynapS3 only.

## What Is Public

| Data | Who can read it |
| --- | --- |
| Objects of at least 127 bytes in a bucket that is not encrypted | Anyone, from the bucket's storage providers, and from the CDN when CDN retrieval is on. |
| Objects of at least 127 bytes in an encrypted bucket | Anyone can download the encrypted data. Decrypting it needs the wallet's private key. |
| Bucket names, and whether each bucket is encrypted | Anyone. They are written to data set metadata on chain. |
| How many objects of at least 127 bytes a bucket stores, the size of each, when each was added or removed, and which storage providers hold them | Anyone. Encryption does not hide them. |
| The wallet address that pays for the bucket | Anyone. |
| Object keys, object metadata, and objects smaller than 127 bytes | Only SynapS3 and whoever can read its database. They are not sent to Filecoin. |

Deleting a version does not take back what was already downloaded. Its data stays available from a storage provider until that provider removes it, and a storage provider that does not support deletion keeps its copy.

## Encrypted Buckets

An encrypted bucket encrypts every object of at least 127 bytes before it is written to the local cache, so the object's cache file and its pieces at the storage providers hold only encrypted data. SynapS3 decrypts the object when it is read through the S3 API or the dashboard. S3 clients need no changes: sizes, ETags, and checksums are those of the original object.

Encryption is chosen when a bucket is created and cannot be changed later:

- In the dashboard, **Create bucket** has an **Encrypt objects** switch.
- The Admin API takes `encrypted` in `POST /api/v1/buckets`.
- The S3 `CreateBucket` operation, and an Admin API request without `encrypted`, use `s3.encrypt_new_buckets`, which is `false` by default.

The keys are derived from the wallet's private key (`filecoin.private_key`). SynapS3 stores no encryption key.

- Without the private key, the objects of encrypted buckets cannot be read. Keep a backup of it.
- Anyone who obtains the private key can decrypt the objects of every encrypted bucket.
- The key cannot be changed.

An encrypted bucket differs from one that is not encrypted in these ways:

- An object can be at most 1,064,304,640 bytes.
- Uploading bytes the bucket already holds stores them again and is paid for again. `CopyObject` within the bucket and restoring a version reuse the stored data.
- A version whose data was lost with the cache disk cannot be restored by uploading the same content again.
- Data fetched directly from a storage provider or the CDN, including through the retrieval URLs the dashboard shows, is encrypted.

An encrypted bucket does not protect:

- The data listed as public under [What Is Public](#what-is-public) other than object contents.
- Objects smaller than 127 bytes, which are stored in the database unencrypted.
- The parts of a multipart upload in progress, which are in the local cache unencrypted until the upload is completed or aborted.
- An object copied into a bucket that is not encrypted with `CopyObject` or `UploadPartCopy`. The copy is stored unencrypted and is public.

The S3 server-side encryption headers are not supported; see [S3 Compatibility](../reference/s3-compatibility.md#operation-matrix).

## Existing Buckets

A bucket that is not encrypted cannot be converted. To move its objects, create an encrypted bucket and copy into it, with an S3 client, every version you need to keep; an object larger than 1,064,304,640 bytes cannot be copied into an encrypted bucket. Then delete every version in the old bucket by version ID, or with **Permanently delete** in the dashboard; see [Versioning and Deletion](../reference/s3-compatibility.md#versioning-and-deletion). Data that was public may already have been downloaded.

## Client-Side Encryption

A client that encrypts before uploading, such as an rclone `crypt` remote or restic, keeps the keys away from SynapS3 and its wallet, and also covers objects smaller than 127 bytes. It works with both kinds of bucket.
