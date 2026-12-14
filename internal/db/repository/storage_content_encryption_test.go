package repository_test

import (
	"errors"
	"testing"

	"github.com/strahe/synaps3/internal/db/repository"
	"github.com/strahe/synaps3/internal/testutil"
)

func TestEncryptedContentGivesVersionsThePlaintextIdentity(t *testing.T) {
	db := testDB(t)
	repos := repository.NewRepositories(db)
	ctx := t.Context()
	bucket := seedBucket(t, db, "encrypted-content-bucket")
	stored := testutil.StorageChecksum("stored bytes")
	object := testutil.StorageChecksum("object")
	encryption := &repository.ContentEncryption{PieceSalt: "0x00112233445566778899aabbccddeeff", PlaintextChecksum: object, PlaintextSize: 100}

	content, err := repos.Contents.EnsureContent(ctx, repository.EnsureContentInput{
		BucketID: bucket.ID, ContentSize: 400, Checksum: stored, RequestedCopies: 1, Encryption: encryption,
	})
	if err != nil {
		t.Fatalf("EnsureContent: %v", err)
	}
	saved, err := repos.Contents.GetByID(ctx, content.ID)
	if err != nil {
		t.Fatalf("GetByID: %v", err)
	}
	if saved.Checksum != stored || saved.ContentSize != 400 ||
		saved.PieceSalt == nil || *saved.PieceSalt != encryption.PieceSalt ||
		saved.PlaintextChecksum == nil || *saved.PlaintextChecksum != object ||
		saved.PlaintextSize == nil || *saved.PlaintextSize != 100 {
		t.Fatalf("encrypted content = %+v", saved)
	}

	// The same stored bytes cannot be another object.
	for name, other := range map[string]*repository.ContentEncryption{
		"no encryption":     nil,
		"another plaintext": {PieceSalt: encryption.PieceSalt, PlaintextChecksum: stored, PlaintextSize: 100},
	} {
		if _, err := repos.Contents.EnsureContent(ctx, repository.EnsureContentInput{
			BucketID: bucket.ID, ContentSize: 400, Checksum: stored, RequestedCopies: 1, Encryption: other,
		}); !errors.Is(err, repository.ErrConflict) {
			t.Fatalf("EnsureContent of the same bytes with %s error = %v, want ErrConflict", name, err)
		}
	}

	version := newObjectVersion(bucket.ID, "secret.txt", "01J000000000000000000ENC01", 100)
	version.ContentID = &content.ID
	if _, err := repos.Objects.CreateVersionAndSetCurrent(ctx, version); err != nil {
		t.Fatalf("CreateVersionAndSetCurrent: %v", err)
	}
	read, err := repos.Objects.GetVersionByID(ctx, version.VersionID)
	if err != nil {
		t.Fatalf("GetVersionByID: %v", err)
	}
	if read.Checksum != object {
		t.Fatalf("version checksum = %s, want the object's %s", read.Checksum, object)
	}

	plain := newObjectVersion(bucket.ID, "plain.txt", "01J000000000000000000ENC02", 10)
	if _, err := createVersion(t, repos, plain); err != nil {
		t.Fatalf("createVersion: %v", err)
	}
	read, err = repos.Objects.GetVersionByID(ctx, plain.VersionID)
	if err != nil {
		t.Fatalf("GetVersionByID: %v", err)
	}
	if want := testutil.StorageChecksum("checksum-" + plain.VersionID); read.Checksum != want {
		t.Fatalf("checksum of a version that is not encrypted = %s, want the stored %s", read.Checksum, want)
	}
}
