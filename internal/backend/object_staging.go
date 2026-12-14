package backend

import (
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"

	"github.com/strahe/synaps3/internal/cache"
	"github.com/strahe/synaps3/internal/db/repository"
	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/objectcrypt"
	"github.com/strahe/synaps3/internal/objectlimits"
)

// stagedWrite is an object staged in the cache in the form its bucket stores.
type stagedWrite struct {
	// file is the staged file. Its Info describes the stored bytes.
	file *cache.StagedObject
	// size, etag and checksum describe the object.
	size     int64
	etag     string
	checksum string
	// encryption is set when the stored bytes are the encrypted object.
	encryption *repository.ContentEncryption
}

// objectDigest hashes and counts an object as it is read.
type objectDigest struct {
	r      io.Reader
	md5    hash.Hash
	sha256 hash.Hash
	size   int64
}

func newObjectDigest(r io.Reader) *objectDigest {
	return &objectDigest{r: r, md5: md5.New(), sha256: sha256.New()}
}

func (d *objectDigest) Read(p []byte) (int, error) {
	n, err := d.r.Read(p)
	d.md5.Write(p[:n])
	d.sha256.Write(p[:n])
	d.size += int64(n)
	return n, err
}

func (d *objectDigest) etag() string     { return hex.EncodeToString(d.md5.Sum(nil)) }
func (d *objectDigest) checksum() string { return hex.EncodeToString(d.sha256.Sum(nil)) }

// sealing encrypts one object of an encrypted bucket and keeps what the
// content row records about it.
type sealing struct {
	crypt  *objectcrypt.Service
	key    objectcrypt.BucketKey
	object *objectDigest
	salt   string
}

func (s *sealing) form(object io.Reader, size int64) (io.ReadCloser, int64, error) {
	s.object = newObjectDigest(object)
	sealed, err := s.crypt.Seal(s.key, s.object, size)
	if err != nil {
		return nil, 0, err
	}
	s.salt = sealed.Salt
	return sealed.Body, sealed.StoredSize, nil
}

// staged describes the object once its stored form is staged in file.
func (s *sealing) staged(file *cache.StagedObject) *stagedWrite {
	checksum := s.object.checksum()
	return &stagedWrite{
		file:     file,
		size:     s.object.size,
		etag:     s.object.etag(),
		checksum: checksum,
		encryption: &repository.ContentEncryption{
			PieceSalt:         s.salt,
			PlaintextChecksum: checksum,
			PlaintextSize:     s.object.size,
		},
	}
}

// stageObject stages body as an object of bucket. size is the length of body,
// or negative when it is not known.
func (b *SynapseBackend) stageObject(ctx context.Context, bucket *model.Bucket, cacheKey string, body io.Reader, size int64) (*stagedWrite, error) {
	key := objectcrypt.KeyOf(bucket)
	if key == nil {
		reserve := size
		if size < 0 {
			reserve = objectlimits.MaxFOCUploadSize
		}
		file, err := b.cache.PutStaged(ctx, bucket.Name, cacheKey, body, reserve)
		if err != nil {
			return nil, err
		}
		return &stagedWrite{file: file, size: file.Info.Size, etag: file.Info.ETag, checksum: file.Info.Checksum}, nil
	}

	seal := &sealing{crypt: b.crypt, key: *key}
	stored, maxStored, err := seal.form(body, size)
	if err != nil {
		return nil, err
	}
	file, err := b.cache.PutStaged(ctx, bucket.Name, cacheKey, stored, maxStored)
	_ = stored.Close()
	if err != nil {
		return nil, err
	}
	return seal.staged(file), nil
}

// storedContentForCopy returns the content of the copy source when the copy
// can reuse its stored bytes: an encrypted object copied within its bucket.
func (b *SynapseBackend) storedContentForCopy(ctx context.Context, input copyObjectVersionInput) (*model.StorageContent, error) {
	if input.SourceBucket.ID != input.DestinationBucket.ID || !input.DestinationBucket.Encrypted() || input.SourceVersion.ContentID == nil {
		return nil, nil
	}
	content, err := b.repos.Contents.GetByID(ctx, *input.SourceVersion.ContentID)
	if err != nil {
		return nil, fmt.Errorf("querying copy source content: %w", err)
	}
	if content == nil || content.PieceSalt == nil {
		return nil, nil
	}
	return content, nil
}

// restageStoredContent stages the stored bytes of content again, so the copy
// names the same content, and checks that they still hold the object content
// records.
func (b *SynapseBackend) restageStoredContent(ctx context.Context, input copyObjectVersionInput, content *model.StorageContent, cacheKey string) (*stagedWrite, error) {
	stored, err := b.objectReader.OpenStoredVersionForCopy(
		ctx,
		input.SourceBucket.Name,
		input.SourceKey,
		input.SourceVersion.VersionID,
		input.SourceVisibility,
	)
	if err != nil {
		return nil, err
	}
	file, err := b.cache.PutStaged(ctx, input.DestinationBucket.Name, cacheKey, stored.Body, content.ContentSize)
	_ = stored.Body.Close()
	if err != nil {
		return nil, contentWriteError(fmt.Errorf("staging copy destination: %w", err))
	}
	staged, err := b.verifyRestagedContent(file, objectcrypt.KeyOf(input.DestinationBucket), content)
	if err != nil {
		_ = file.Rollback()
		return nil, fmt.Errorf("copy source content %d: %w", content.ID, err)
	}
	return staged, nil
}

func (b *SynapseBackend) verifyRestagedContent(file *cache.StagedObject, key *objectcrypt.BucketKey, content *model.StorageContent) (*stagedWrite, error) {
	if file.Info.Size != content.ContentSize || file.Info.Checksum != content.Checksum {
		return nil, errors.New("the stored bytes do not match their record")
	}
	stored, err := file.Open()
	if err != nil {
		return nil, err
	}
	plaintext, err := b.crypt.Open(*key, *content.PieceSalt, stored)
	if err != nil {
		_ = stored.Close()
		return nil, err
	}
	object := newObjectDigest(plaintext)
	_, err = io.Copy(io.Discard, object)
	if err := errors.Join(err, plaintext.Close()); err != nil {
		return nil, err
	}
	if object.size != *content.PlaintextSize || object.checksum() != *content.PlaintextChecksum {
		return nil, errors.New("the decrypted object does not match its record")
	}
	return &stagedWrite{
		file:     file,
		size:     object.size,
		etag:     object.etag(),
		checksum: object.checksum(),
		encryption: &repository.ContentEncryption{
			PieceSalt:         *content.PieceSalt,
			PlaintextChecksum: *content.PlaintextChecksum,
			PlaintextSize:     *content.PlaintextSize,
		},
	}, nil
}
