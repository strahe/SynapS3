package objectcrypt_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"io"
	"maps"
	"os"
	"strings"
	"sync"
	"testing"
	"testing/iotest"

	"github.com/decred/dcrd/dcrec/secp256k1/v4"
	"github.com/decred/dcrd/dcrec/secp256k1/v4/ecdsa"
	"github.com/ethereum/go-ethereum/common"
	fee "github.com/filecoin-project/go-fee"
	"github.com/filecoin-project/go-fee/aesstream"
	keysmith "github.com/strahe/go-keysmith"

	"github.com/strahe/synaps3/internal/objectcrypt"
	"github.com/strahe/synaps3/internal/objectlimits"
)

// The first two Anvil development keys. They are public.
const (
	walletKey     = "ac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80"
	walletAddress = "0xf39Fd6e51aad88F6F4ce6aB8827279cffFb92266"
	otherKey      = "59c6995e998f97a5a0044966f0945389dc9e86dae88c7a8412f4603b6b78690d"
	chunkSize     = aesstream.DefaultChunkSize
)

func referenceSigner(t *testing.T, keyHex string) keysmith.Signer {
	t.Helper()
	raw, err := hex.DecodeString(keyHex)
	if err != nil {
		t.Fatal(err)
	}
	key := secp256k1.PrivKeyFromBytes(raw)
	return keysmith.SignerFunc(func(_ context.Context, req keysmith.SignRequest) ([]byte, error) {
		digest := req.Digest()
		return ecdsa.SignCompact(key, digest[:], false)[1:], nil
	})
}

func newService(t *testing.T) *objectcrypt.Service {
	t.Helper()
	service, err := objectcrypt.New(walletKey)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	return service
}

func newBucketKey(t *testing.T, service *objectcrypt.Service) objectcrypt.BucketKey {
	t.Helper()
	key, err := service.NewBucketKey()
	if err != nil {
		t.Fatalf("NewBucketKey() error = %v", err)
	}
	return key
}

func randomBytes(t *testing.T, n int) []byte {
	t.Helper()
	data := make([]byte, n)
	if _, err := rand.Read(data); err != nil {
		t.Fatal(err)
	}
	return data
}

func seal(t *testing.T, service *objectcrypt.Service, key objectcrypt.BucketKey, plaintext []byte, size int64) []byte {
	t.Helper()
	sealed, err := service.Seal(key, bytes.NewReader(plaintext), size)
	if err != nil {
		t.Fatalf("Seal() error = %v", err)
	}
	stored, err := io.ReadAll(sealed.Body)
	if err != nil {
		t.Fatalf("reading sealed body: %v", err)
	}
	if err := sealed.Body.Close(); err != nil {
		t.Fatalf("closing sealed body: %v", err)
	}
	if size >= 0 && int64(len(stored)) != sealed.StoredSize {
		t.Fatalf("stored %d bytes, StoredSize = %d", len(stored), sealed.StoredSize)
	}
	if int64(len(stored)) > sealed.StoredSize {
		t.Fatalf("stored %d bytes, above the bound %d", len(stored), sealed.StoredSize)
	}
	return stored
}

type closeRecorder struct {
	closed bool
}

func (c *closeRecorder) Close() error {
	c.closed = true
	return nil
}

func openStream(service *objectcrypt.Service, key objectcrypt.BucketKey, stored []byte) ([]byte, error) {
	closer := &closeRecorder{}
	body, err := service.Open(key, struct {
		io.Reader
		io.Closer
	}{bytes.NewReader(stored), closer}, int64(len(stored)))
	if err != nil {
		return nil, err
	}
	plaintext, err := io.ReadAll(body)
	err = errors.Join(err, body.Close())
	if !closer.closed {
		err = errors.Join(err, errors.New("closing the opened stream left the stored bytes open"))
	}
	return plaintext, err
}

func TestNewParsesTheWalletKey(t *testing.T) {
	for _, text := range []string{walletKey, "0x" + walletKey, "  0x" + walletKey + "\n"} {
		service, err := objectcrypt.New(text)
		if err != nil {
			t.Fatalf("New(%q) error = %v", text, err)
		}
		if service.Owner() != common.HexToAddress(walletAddress) {
			t.Fatalf("New(%q) owner = %s", text, service.Owner())
		}
	}
	for _, text := range []string{"", "not-a-key", walletKey[:62]} {
		if _, err := objectcrypt.New(text); err == nil {
			t.Fatalf("New(%q) succeeded", text)
		}
	}
}

func TestSealedObjectsReadBack(t *testing.T) {
	service := newService(t)
	key := newBucketKey(t, service)
	for _, size := range []int{127, chunkSize - 1, chunkSize, chunkSize + 1, 2*chunkSize + 5} {
		plaintext := randomBytes(t, size)
		for _, declared := range []int64{int64(size), -1} {
			stored := seal(t, service, key, plaintext, declared)
			if bytes.Contains(stored, plaintext[:127]) {
				t.Fatalf("size %d: stored bytes contain the plaintext", size)
			}

			got, err := openStream(service, key, stored)
			if err != nil || !bytes.Equal(got, plaintext) {
				t.Fatalf("size %d declared %d: Open() read %d bytes, error = %v", size, declared, len(got), err)
			}

			closer := &closeRecorder{}
			file, err := service.OpenFile(key, bytes.NewReader(stored), int64(len(stored)), closer)
			if err != nil {
				t.Fatalf("size %d: OpenFile() error = %v", size, err)
			}
			if file.Size() != int64(size) {
				t.Fatalf("size %d: File.Size() = %d", size, file.Size())
			}
			for _, offset := range []int{0, 1, size / 2, chunkSize - 1, chunkSize, size - 1} {
				if offset >= size {
					continue
				}
				if _, err := file.Seek(int64(offset), io.SeekStart); err != nil {
					t.Fatalf("Seek(%d) error = %v", offset, err)
				}
				tail, err := io.ReadAll(file)
				if err != nil || !bytes.Equal(tail, plaintext[offset:]) {
					t.Fatalf("size %d offset %d: read %d bytes, error = %v", size, offset, len(tail), err)
				}
			}
			if _, err := file.Seek(-1, io.SeekEnd); err != nil {
				t.Fatalf("Seek(-1, io.SeekEnd) error = %v", err)
			}
			if tail, err := io.ReadAll(file); err != nil || !bytes.Equal(tail, plaintext[size-1:]) {
				t.Fatalf("size %d: the last byte read as %x, error = %v", size, tail, err)
			}
			if _, err := file.Seek(-1, io.SeekStart); err == nil {
				t.Fatal("Seek() before the start succeeded")
			}
			if err := file.Close(); err != nil || !closer.closed {
				t.Fatalf("File.Close() error = %v, closed stored = %v", err, closer.closed)
			}
		}
	}
}

func TestEverySealUsesANewKey(t *testing.T) {
	service := newService(t)
	key := newBucketKey(t, service)
	plaintext := randomBytes(t, 1024)
	first := seal(t, service, key, plaintext, int64(len(plaintext)))
	second := seal(t, service, key, plaintext, int64(len(plaintext)))
	if pieceLabels(t, first).Salt == pieceLabels(t, second).Salt || bytes.Equal(first, second) {
		t.Fatal("two seals of the same plaintext share a salt or their bytes")
	}
}

// A reader that holds only the wallet key, the data set metadata and the
// stored bytes must be able to decrypt them.
func TestStoredBytesDecryptWithWalletKeyAlone(t *testing.T) {
	service := newService(t)
	key := newBucketKey(t, service)
	plaintext := randomBytes(t, chunkSize+300)
	stored := seal(t, service, key, plaintext, int64(len(plaintext)))
	metadata := objectcrypt.DataSetMetadata("photos", &key)

	id, hasID, err := keysmith.GroupKeyIDOf(metadata)
	if err != nil || !hasID {
		t.Fatalf("GroupKeyIDOf() = %v, %v", hasID, err)
	}
	commitment, hasCommitment, err := keysmith.CommitmentOf(metadata)
	if err != nil || !hasCommitment {
		t.Fatalf("CommitmentOf() = %v, %v", hasCommitment, err)
	}
	owner, err := keysmith.ParseAddress(walletAddress)
	if err != nil {
		t.Fatal(err)
	}
	group, err := keysmith.DeriveGroupKey(t.Context(), referenceSigner(t, walletKey), keysmith.GroupKeyRef{Owner: owner, GroupKeyID: id}, keysmith.WithCommitment(commitment))
	if err != nil {
		t.Fatalf("DeriveGroupKey() error = %v", err)
	}
	want := map[string]string{"bucket": "photos"}
	maps.Copy(want, group.DataSetMetadata())
	if !maps.Equal(metadata, want) {
		t.Fatalf("data set metadata = %v, want %v", metadata, want)
	}

	pieceKey, err := group.OpenPiece(pieceLabels(t, stored))
	if err != nil {
		t.Fatalf("OpenPiece() error = %v", err)
	}
	reader, err := fee.DecryptWithCEK(bytes.NewReader(stored), pieceKey)
	if err != nil {
		t.Fatalf("DecryptWithCEK() error = %v", err)
	}
	got, err := io.ReadAll(reader)
	if err != nil || !bytes.Equal(got, plaintext) {
		t.Fatalf("independent read returned %d bytes, error = %v", len(got), err)
	}
}

func pieceLabels(t *testing.T, stored []byte) keysmith.PieceLabels {
	t.Helper()
	metadata, err := fee.AppMetadata(bytes.NewReader(stored), int64(len(stored)))
	if err != nil {
		t.Fatal(err)
	}
	labels, err := keysmith.ParsePieceLabels(metadata)
	if err != nil {
		t.Fatal(err)
	}
	return labels
}

func TestOpenReplaysLongEnvelopeFromShortReads(t *testing.T) {
	service := newService(t)
	key := newBucketKey(t, service)
	id, err := keysmith.ParseGroupKeyID(key.GroupKeyID)
	if err != nil {
		t.Fatal(err)
	}
	group, err := keysmith.DeriveGroupKey(t.Context(), referenceSigner(t, walletKey), keysmith.GroupKeyRef{
		Owner: keysmith.Address(service.Owner()), GroupKeyID: id,
	})
	if err != nil {
		t.Fatal(err)
	}
	pieceKey, labels, err := group.NewPiece(keysmith.GroupPath{})
	if err != nil {
		t.Fatal(err)
	}
	metadata := labels.AppMetadata()
	metadata["description"] = strings.Repeat("x", 8192)
	plaintext := randomBytes(t, chunkSize)
	sealed, _, err := fee.EncryptWithCEK(bytes.NewReader(plaintext), pieceKey, nil, fee.WithAppMetadata(metadata))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sealed.Close() }()
	stored, err := io.ReadAll(sealed)
	if err != nil {
		t.Fatal(err)
	}
	src := bytes.NewReader(stored)
	body, err := service.Open(key, io.NopCloser(iotest.HalfReader(src)), int64(len(stored)))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = body.Close() }()
	if src.Len() == 0 {
		t.Fatal("Open consumed the entire object before the first read")
	}
	if got, err := io.ReadAll(body); err != nil || !bytes.Equal(got, plaintext) {
		t.Fatalf("read %d bytes, want %d, error = %v", len(got), len(plaintext), err)
	}
}

func TestOpenPreservesEnvelopeReadError(t *testing.T) {
	service := newService(t)
	key := newBucketKey(t, service)
	stored := seal(t, service, key, randomBytes(t, 127), 127)
	sourceErr := errors.New("download failed")
	closer := &closeRecorder{}
	src := struct {
		io.Reader
		io.Closer
	}{&failsWithLastBytes{data: stored, err: sourceErr}, closer}
	if _, err := service.Open(key, src, int64(len(stored))); !errors.Is(err, sourceErr) {
		t.Fatalf("Open() error = %v, want %v", err, sourceErr)
	}
	if closer.closed {
		t.Fatal("Open closed the caller's stream on failure")
	}
}

func TestDamagedStoredBytesFail(t *testing.T) {
	service := newService(t)
	key := newBucketKey(t, service)
	plaintext := randomBytes(t, 3*chunkSize)
	stored := seal(t, service, key, plaintext, int64(len(plaintext)))
	header := len(stored) - int(aesstream.EncryptedSize(int64(len(plaintext)), chunkSize))
	sealedChunk := chunkSize + aesstream.TagSize
	secondChunk := header + sealedChunk

	flipped := bytes.Clone(stored)
	flipped[secondChunk+10] ^= 1
	swapped := bytes.Clone(stored)
	copy(swapped[header:], stored[secondChunk:secondChunk+sealedChunk])
	copy(swapped[secondChunk:], stored[header:secondChunk])

	tests := []struct {
		name   string
		stored []byte
		// intact is how many leading plaintext bytes are still authentic.
		intact int
	}{
		{name: "one bit flipped in the second chunk", stored: flipped, intact: chunkSize},
		{name: "first two chunks swapped", stored: swapped, intact: 0},
		{name: "last chunk missing", stored: stored[:len(stored)-sealedChunk], intact: 2 * chunkSize},
		{name: "bytes appended", stored: append(bytes.Clone(stored), 0), intact: 3 * chunkSize},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := openStream(service, key, tt.stored)
			if err == nil {
				t.Fatal("Open() read damaged bytes without an error")
			}
			if len(got) > tt.intact || !bytes.Equal(got, plaintext[:len(got)]) {
				t.Fatalf("Open() released %d bytes, at most %d are authentic", len(got), tt.intact)
			}

			file, err := service.OpenFile(key, bytes.NewReader(tt.stored), int64(len(tt.stored)), &closeRecorder{})
			if err != nil {
				return
			}
			defer func() { _ = file.Close() }()
			got, err = io.ReadAll(file)
			if err == nil {
				t.Fatal("File read damaged bytes without an error")
			}
			if len(got) > tt.intact || !bytes.Equal(got, plaintext[:len(got)]) {
				t.Fatalf("File released %d bytes, at most %d are authentic", len(got), tt.intact)
			}
		})
	}
}

// failsWithLastBytes returns its error together with the last bytes, then
// reports a clean end.
type failsWithLastBytes struct {
	data []byte
	err  error
}

func (f *failsWithLastBytes) Read(p []byte) (int, error) {
	if len(f.data) == 0 {
		return 0, io.EOF
	}
	n := copy(p, f.data)
	f.data = f.data[n:]
	if len(f.data) == 0 {
		return n, f.err
	}
	return n, nil
}

func TestSealFailsWhenThePlaintextIsCutShort(t *testing.T) {
	service := newService(t)
	key := newBucketKey(t, service)
	plaintext := randomBytes(t, chunkSize+100)
	cutShort := func() io.Reader {
		return io.MultiReader(bytes.NewReader(plaintext), iotest.ErrReader(io.ErrUnexpectedEOF))
	}
	tests := []struct {
		name   string
		source io.Reader
		size   int64
	}{
		{name: "source fails with a bare unexpected EOF", source: cutShort(), size: -1},
		{name: "source fails with a bare unexpected EOF before the declared size", source: cutShort(), size: int64(len(plaintext)) + 50},
		// The cipher asks for one byte more than a chunk at a time.
		{name: "source fails as it returns the last bytes asked for", source: &failsWithLastBytes{data: plaintext[:chunkSize+1], err: errors.New("connection reset")}, size: -1},
		{name: "source fails as it returns the last declared bytes", source: &failsWithLastBytes{data: plaintext[:chunkSize+1], err: errors.New("connection reset")}, size: chunkSize + 1},
		{name: "source ends before the declared size", source: bytes.NewReader(plaintext), size: int64(len(plaintext)) + 50},
		{name: "source is longer than the declared size", source: bytes.NewReader(plaintext), size: int64(len(plaintext)) - 50},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sealed, err := service.Seal(key, tt.source, tt.size)
			if err != nil {
				t.Fatalf("Seal() error = %v", err)
			}
			defer func() { _ = sealed.Body.Close() }()
			if _, err := io.Copy(io.Discard, sealed.Body); err == nil {
				t.Fatal("the sealed body ended without an error")
			}
		})
	}
}

func TestAnotherKeyIsRefused(t *testing.T) {
	service := newService(t)
	key := newBucketKey(t, service)
	other, err := objectcrypt.New(otherKey)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := other.Seal(key, bytes.NewReader(nil), 0); !errors.Is(err, objectcrypt.ErrKeyMismatch) {
		t.Fatalf("Seal() with another wallet error = %v, want ErrKeyMismatch", err)
	}
	stored := seal(t, service, key, randomBytes(t, 128), 128)
	if _, err := openStream(service, newBucketKey(t, service), stored); !errors.Is(err, keysmith.ErrNotCovered) {
		t.Fatalf("Open() with another bucket error = %v, want ErrNotCovered", err)
	}
	if _, err := openStream(other, key, stored); !errors.Is(err, objectcrypt.ErrKeyMismatch) {
		t.Fatalf("Open() with another wallet error = %v, want ErrKeyMismatch", err)
	}

	// The group key is already derived here, so the commitment is the only check.
	mixed := objectcrypt.BucketKey{GroupKeyID: key.GroupKeyID, Commitment: newBucketKey(t, service).Commitment}
	if _, err := service.Seal(mixed, bytes.NewReader(nil), 0); !errors.Is(err, objectcrypt.ErrKeyMismatch) {
		t.Fatalf("Seal() with another bucket's commitment error = %v, want ErrKeyMismatch", err)
	}
}

func TestStoredBytesFitOnePiece(t *testing.T) {
	service := newService(t)
	key := newBucketKey(t, service)
	sealed, err := service.Seal(key, bytes.NewReader(nil), objectlimits.MaxEncryptedObjectSize)
	if err != nil {
		t.Fatalf("Seal() error = %v", err)
	}
	defer func() { _ = sealed.Body.Close() }()
	if sealed.StoredSize > objectlimits.MaxFOCUploadSize {
		t.Fatalf("largest object stores %d bytes, above the piece limit %d", sealed.StoredSize, objectlimits.MaxFOCUploadSize)
	}
	if _, err := service.Seal(key, bytes.NewReader(nil), objectlimits.MaxEncryptedObjectSize+1); !errors.Is(err, objectlimits.ErrTooLarge) {
		t.Fatalf("Seal() above the limit error = %v, want ErrTooLarge", err)
	}

	unsized, err := service.Seal(key, io.LimitReader(zeros{}, objectlimits.MaxEncryptedObjectSize+1), -1)
	if err != nil {
		t.Fatalf("Seal() error = %v", err)
	}
	defer func() { _ = unsized.Body.Close() }()
	stored, err := io.Copy(io.Discard, unsized.Body)
	if !errors.Is(err, objectlimits.ErrTooLarge) || stored > unsized.StoredSize {
		t.Fatalf("a plaintext above the limit stored %d bytes of at most %d, error = %v", stored, unsized.StoredSize, err)
	}
}

type zeros struct{}

func (zeros) Read(p []byte) (int, error) {
	clear(p)
	return len(p), nil
}

func TestServiceIsSafeForConcurrentUse(t *testing.T) {
	key := newBucketKey(t, newService(t))
	// A second service has to derive the group key again.
	service := newService(t)
	plaintext := randomBytes(t, 4096)
	var wg sync.WaitGroup
	failures := make(chan error, 8)
	for range 8 {
		wg.Go(func() {
			sealed, err := service.Seal(key, bytes.NewReader(plaintext), int64(len(plaintext)))
			if err != nil {
				failures <- err
				return
			}
			stored, err := io.ReadAll(sealed.Body)
			if err != nil {
				failures <- err
				return
			}
			got, err := openStream(service, key, stored)
			if err == nil && !bytes.Equal(got, plaintext) {
				err = errors.New("read back different bytes")
			}
			if err != nil {
				failures <- err
			}
		})
	}
	wg.Wait()
	close(failures)
	for err := range failures {
		t.Error(err)
	}
}

// The stored bytes were sealed with the wallet key above: one object of a
// single chunk with its length in the envelope, and one of two chunks without
// it. An object already stored must stay readable whatever versions of the key
// derivation and the envelope this module builds with.
func TestStoredObjectsDecrypt(t *testing.T) {
	for _, tt := range []struct {
		file, groupKeyID, commitment, salt, line string
		lines                                    int
	}{
		{"sealed-object.bin", "0xa216d74c62f14da71bc2e125f7887e51", "v2.b36a5b215af1f725db331f363abb06f3", "0x30de26224919abe0be7c78737a7567db", "SynapS3 sealed object fixture.\n", 10},
		{"sealed-stream.bin", "0x6b52673fad4fcd1c52a4c91094a0d3cd", "v2.b17a50dbe84dd6a5bdeedff4f84b1eb6", "0xd3824055e536ed6987c09e380286acbd", "SynapS3 sealed stream fixture.\n", 8458},
	} {
		t.Run(tt.file, func(t *testing.T) {
			stored, err := os.ReadFile("testdata/" + tt.file)
			if err != nil {
				t.Fatal(err)
			}
			service := newService(t)
			key := objectcrypt.BucketKey{GroupKeyID: tt.groupKeyID, Commitment: tt.commitment}
			if labels := pieceLabels(t, stored); labels.Salt.String() != tt.salt || labels.GroupKeyID.String() != tt.groupKeyID {
				t.Fatalf("unexpected piece labels: %+v", labels)
			}
			want := []byte(strings.Repeat(tt.line, tt.lines))

			plaintext, err := openStream(service, key, stored)
			if err != nil || !bytes.Equal(plaintext, want) {
				t.Fatalf("Open() read %d bytes, %v; want the %d of the object", len(plaintext), err, len(want))
			}
			file, err := service.OpenFile(key, bytes.NewReader(stored), int64(len(stored)), &closeRecorder{})
			if err != nil {
				t.Fatalf("OpenFile() error = %v", err)
			}
			defer func() { _ = file.Close() }()
			plaintext, err = io.ReadAll(file)
			if err != nil || !bytes.Equal(plaintext, want) || file.Size() != int64(len(want)) {
				t.Fatalf("OpenFile() read %d bytes of %d, %v; want the %d of the object", len(plaintext), file.Size(), err, len(want))
			}
		})
	}
}

// The envelope was written by the TypeScript implementation. It guards the
// envelope decoder against the CBOR library version this module builds with.
func TestTypeScriptEnvelopeDecrypts(t *testing.T) {
	blob, err := os.ReadFile("testdata/fee-app-metadata-ts.bin")
	if err != nil {
		t.Fatal(err)
	}
	cek, err := hex.DecodeString("f9408df0ea0fa9c4edebec4935edfcb164501477871454b2e16153e477e50272")
	if err != nil {
		t.Fatal(err)
	}
	reader, err := fee.DecryptWithCEK(bytes.NewReader(blob), cek)
	if err != nil {
		t.Fatalf("DecryptWithCEK() error = %v", err)
	}
	plaintext, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("reading the plaintext: %v", err)
	}
	if want := "FEE cross-impl vector: application metadata, sealed in TS.\n"; string(plaintext) != want {
		t.Fatalf("plaintext = %q", plaintext)
	}
}
