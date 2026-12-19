// Package objectcrypt encrypts and decrypts the objects of encrypted buckets.
//
// An object is stored as a Filecoin Encryption Envelope (FRC-0120). Its key is
// derived from the wallet key with go-keysmith: one group key per bucket and
// one piece key per encryption. No key is stored: a bucket keeps the id and
// commitment of its group key. The envelope carries the piece labels.
//
// Every Seal draws a new piece key, so sealing the same plaintext twice gives
// different bytes. Stored bytes are reused as they are and never sealed again.
package objectcrypt

import (
	"bytes"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"

	"github.com/ethereum/go-ethereum/common"
	ethcrypto "github.com/ethereum/go-ethereum/crypto"
	fee "github.com/filecoin-project/go-fee"
	"github.com/filecoin-project/go-fee/aesstream"
	keysmith "github.com/strahe/go-keysmith"
	"github.com/strahe/synapse-go/signer"

	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/objectlimits"
)

const (
	metadataBucket     = "bucket"
	metadataGroupKeyID = "foc/gkid"
	metadataCommitment = "foc/kc"
)

var (
	// ErrKeyMismatch means the wallet key does not derive the group key a
	// bucket records.
	ErrKeyMismatch = errors.New("objectcrypt: the wallet key does not derive this bucket's encryption key")
	// ErrPlaintextLength means a plaintext was not as long as Seal was told.
	ErrPlaintextLength = fee.ErrPlaintextLengthMismatch
)

// BucketKey names the group key of an encrypted bucket by the two values its
// bucket row stores.
type BucketKey struct {
	GroupKeyID string
	Commitment string
}

// KeyOf returns the group key of an encrypted bucket, and nil for a bucket
// that is not encrypted.
func KeyOf(bucket *model.Bucket) *BucketKey {
	if !bucket.Encrypted() {
		return nil
	}
	return &BucketKey{GroupKeyID: *bucket.EncryptionGroupKeyID, Commitment: *bucket.EncryptionCommitment}
}

// DataSetMetadata returns the metadata of a data set that holds the bucket's
// pieces. key is nil for a bucket that is not encrypted.
func DataSetMetadata(bucket string, key *BucketKey) map[string]string {
	metadata := map[string]string{metadataBucket: bucket}
	if key != nil {
		metadata[metadataGroupKeyID] = key.GroupKeyID
		metadata[metadataCommitment] = key.Commitment
	}
	return metadata
}

// Service derives keys from one wallet. It is safe for concurrent use.
type Service struct {
	signer keysmith.Signer
	owner  keysmith.Address

	mu     sync.Mutex
	groups map[keysmith.GroupKeyID]*keysmith.GroupKey
}

// New returns a Service for the wallet of a hex secp256k1 private key, with or
// without a 0x prefix.
func New(privateKey string) (*Service, error) {
	raw, err := hex.DecodeString(strings.TrimPrefix(strings.TrimSpace(privateKey), "0x"))
	if err != nil {
		return nil, errors.New("objectcrypt: the wallet private key is not hex")
	}
	defer clear(raw)
	key, err := ethcrypto.ToECDSA(raw)
	if err != nil {
		return nil, fmt.Errorf("objectcrypt: the wallet private key is invalid: %w", err)
	}
	wallet, err := signer.NewSecp256k1Signer(key)
	if err != nil {
		return nil, fmt.Errorf("objectcrypt: the wallet private key is invalid: %w", err)
	}
	return &Service{
		signer: wallet,
		owner:  keysmith.Address(wallet.EVMAddress()),
		groups: make(map[keysmith.GroupKeyID]*keysmith.GroupKey),
	}, nil
}

// Owner returns the wallet address the keys are derived for.
func (s *Service) Owner() common.Address {
	return common.Address(s.owner)
}

// NewBucketKey creates the group key of a new encrypted bucket.
func (s *Service) NewBucketKey() (BucketKey, error) {
	id := keysmith.NewGroupKeyID()
	group, err := keysmith.DeriveGroupKey(s.signer, keysmith.GroupKeyRef{Owner: s.owner, GroupKeyID: id})
	if err != nil {
		return BucketKey{}, fmt.Errorf("objectcrypt: deriving a new group key: %w", err)
	}
	return BucketKey{GroupKeyID: id.String(), Commitment: group.Commitment().String()}, nil
}

func (s *Service) groupKey(key BucketKey) (*keysmith.GroupKey, error) {
	id, err := keysmith.ParseGroupKeyID(key.GroupKeyID)
	if err != nil {
		return nil, fmt.Errorf("objectcrypt: bucket group key id: %w", err)
	}
	commitment, err := keysmith.ParseCommitment(key.Commitment)
	if err != nil {
		return nil, fmt.Errorf("objectcrypt: bucket key commitment: %w", err)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if group := s.groups[id]; group != nil {
		if group.Commitment() != commitment {
			return nil, ErrKeyMismatch
		}
		return group, nil
	}
	group, err := keysmith.DeriveGroupKey(s.signer, keysmith.GroupKeyRef{Owner: s.owner, GroupKeyID: id}, keysmith.WithCommitment(commitment))
	if errors.Is(err, keysmith.ErrCommitmentMismatch) {
		return nil, ErrKeyMismatch
	}
	if err != nil {
		return nil, fmt.Errorf("objectcrypt: deriving the bucket's group key: %w", err)
	}
	s.groups[id] = group
	return group, nil
}

func (s *Service) pieceKey(key BucketKey, stored io.ReaderAt, storedSize int64) (keysmith.PieceKey, error) {
	group, err := s.groupKey(key)
	if err != nil {
		return nil, err
	}
	metadata, err := fee.AppMetadata(stored, storedSize)
	if err != nil {
		return nil, fmt.Errorf("objectcrypt: reading piece metadata: %w", err)
	}
	labels, err := keysmith.ParsePieceLabels(metadata)
	if err != nil {
		return nil, fmt.Errorf("objectcrypt: parsing piece labels: %w", err)
	}
	pieceKey, err := group.OpenPiece(labels)
	if err != nil {
		return nil, fmt.Errorf("objectcrypt: deriving the piece key: %w", err)
	}
	return pieceKey, nil
}

// Sealed is one object being encrypted.
type Sealed struct {
	// Body yields the stored bytes: the envelope, then the ciphertext. Close
	// it when done; it does not close the plaintext.
	Body io.ReadCloser
	// StoredSize is the length of Body when the plaintext size was given, and
	// an upper bound otherwise.
	StoredSize int64
}

// Seal encrypts plaintext under a new piece key of the bucket. size is the
// plaintext length, or negative when it is not known. With a known size, Body
// fails unless plaintext yields exactly that many bytes. A plaintext above
// objectlimits.MaxEncryptedObjectSize fails with an objectlimits.SizeError.
func (s *Service) Seal(key BucketKey, plaintext io.Reader, size int64) (*Sealed, error) {
	if size > objectlimits.MaxEncryptedObjectSize {
		return nil, objectlimits.TooLarge(size, objectlimits.MaxEncryptedObjectSize)
	}
	group, err := s.groupKey(key)
	if err != nil {
		return nil, err
	}
	pieceKey, labels, err := group.NewPiece(keysmith.GroupPath{})
	if err != nil {
		return nil, fmt.Errorf("objectcrypt: deriving a new piece key: %w", err)
	}
	defer clear(pieceKey)

	options := []fee.EncryptOption{fee.WithAppMetadata(labels.AppMetadata())}
	if size >= 0 {
		options = append(options, fee.WithPlaintextLength(size))
	} else {
		plaintext = objectlimits.LimitFOCUploadReader(plaintext, objectlimits.MaxEncryptedObjectSize)
	}
	body, descriptor, err := fee.EncryptWithCEK(&plaintextSource{r: plaintext}, pieceKey, nil, options...)
	if err != nil {
		return nil, fmt.Errorf("objectcrypt: starting encryption: %w", err)
	}
	storedSize := objectlimits.MaxFOCUploadSize
	if size >= 0 {
		storedSize = descriptor.HeaderLen + aesstream.EncryptedSize(size, aesstream.DefaultChunkSize)
	}
	return &Sealed{Body: body, StoredSize: storedSize}, nil
}

// plaintextSource keeps a failed read from ending the encryption cleanly. The
// body cipher takes a bare io.ErrUnexpectedEOF from its source for the end of
// the plaintext, and drops an error that comes with the last bytes it asked
// for, so the error is wrapped and returned again by every later read.
type plaintextSource struct {
	r   io.Reader
	err error
}

func (p *plaintextSource) Read(b []byte) (int, error) {
	if p.err != nil {
		return 0, p.err
	}
	n, err := p.r.Read(b)
	if err != nil && err != io.EOF {
		p.err = fmt.Errorf("objectcrypt: reading plaintext: %w", err)
		return n, p.err
	}
	return n, err
}

// envelopePrefix buffers only the bytes AppMetadata probes, including any
// ciphertext it reads ahead. DecryptWithCEK reads the stream from byte zero.
type envelopePrefix struct {
	source io.Reader
	buf    bytes.Buffer
}

func (p *envelopePrefix) ReadAt(b []byte, off int64) (int, error) {
	if off < 0 || off > fee.MaxEnvelopeSize-int64(len(b)) {
		return 0, errors.New("objectcrypt: invalid envelope read")
	}
	if need := off + int64(len(b)) - int64(p.buf.Len()); need > 0 {
		if _, err := io.Copy(&p.buf, io.LimitReader(p.source, need)); err != nil {
			return 0, err
		}
	}
	return bytes.NewReader(p.buf.Bytes()).ReadAt(b, off)
}

// Open decrypts stored bytes read from their start. The returned reader
// yields a chunk only after it has authenticated, and closing it closes
// stored. On an error stored is left open.
func (s *Service) Open(key BucketKey, stored io.ReadCloser, storedSize int64) (io.ReadCloser, error) {
	prefix := envelopePrefix{source: stored}
	pieceKey, err := s.pieceKey(key, &prefix, storedSize)
	if err != nil {
		return nil, err
	}
	defer clear(pieceKey)
	plaintext, err := fee.DecryptWithCEK(io.MultiReader(&prefix.buf, stored), pieceKey)
	if err != nil {
		return nil, fmt.Errorf("objectcrypt: opening the envelope: %w", err)
	}
	return &openedStream{Reader: plaintext, stored: stored}, nil
}

type openedStream struct {
	io.Reader
	stored io.Closer
}

func (o *openedStream) Close() error {
	var err error
	if closer, ok := o.Reader.(io.Closer); ok {
		err = closer.Close()
	}
	return errors.Join(err, o.stored.Close())
}

// File reads the plaintext of stored bytes at any offset. It is not safe for
// concurrent use.
type File struct {
	stored     io.ReaderAt
	storedSize int64
	closer     io.Closer
	pieceKey   keysmith.PieceKey

	size   int64
	offset int64
	span   *fee.RangeReader
}

// OpenFile opens stored bytes of storedSize for reads at any plaintext offset.
// Closing the File closes closer. On an error closer is left open.
func (s *Service) OpenFile(key BucketKey, stored io.ReaderAt, storedSize int64, closer io.Closer) (*File, error) {
	size, err := fee.PlaintextSize(stored, storedSize)
	if err != nil {
		return nil, fmt.Errorf("objectcrypt: reading the envelope: %w", err)
	}
	pieceKey, err := s.pieceKey(key, stored, storedSize)
	if err != nil {
		return nil, err
	}
	return &File{stored: stored, storedSize: storedSize, closer: closer, pieceKey: pieceKey, size: size}, nil
}

// Size returns the plaintext length.
func (f *File) Size() int64 {
	return f.size
}

func (f *File) Read(p []byte) (int, error) {
	if f.offset >= f.size {
		return 0, io.EOF
	}
	if f.span == nil {
		span, err := fee.DecryptRangeWithCEK(f.stored, f.storedSize, f.pieceKey, f.offset, f.size-1, nil)
		if err != nil {
			return 0, fmt.Errorf("objectcrypt: opening a range: %w", err)
		}
		f.span = span
	}
	n, err := f.span.Read(p)
	f.offset += int64(n)
	return n, err
}

// Seek sets the plaintext offset of the next Read.
func (f *File) Seek(offset int64, whence int) (int64, error) {
	switch whence {
	case io.SeekStart:
	case io.SeekCurrent:
		offset += f.offset
	case io.SeekEnd:
		offset += f.size
	default:
		return 0, errors.New("objectcrypt: invalid seek whence")
	}
	if offset < 0 {
		return 0, errors.New("objectcrypt: seek before the start")
	}
	if offset != f.offset {
		f.closeSpan()
		f.offset = offset
	}
	return offset, nil
}

func (f *File) closeSpan() {
	if f.span != nil {
		_ = f.span.Close()
		f.span = nil
	}
}

func (f *File) Close() error {
	if f.closer == nil {
		return nil
	}
	f.closeSpan()
	clear(f.pieceKey)
	closer := f.closer
	f.closer = nil
	return closer.Close()
}
