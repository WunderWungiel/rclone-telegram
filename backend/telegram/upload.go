package telegram

import (
	"bufio"
	"bytes"
	"context"
	"crypto/md5"
	"crypto/rand"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"strings"
	"sync"
	"time"

	"github.com/gotd/td/tg"
	"github.com/rclone/rclone/fs"
	"golang.org/x/sync/errgroup"

	"github.com/WunderWungiel/rclone-telegram/backend/telegram/index"
	"github.com/WunderWungiel/rclone-telegram/backend/telegram/record"
)

const (
	// pieceSize is Telegram's upload piece size.
	pieceSize = 512 * 1024
	// smallPartMax is the largest part that saveFilePart accepts.
	smallPartMax = 10 * 1024 * 1024
	// verifyBlockSize is the granularity of upload.getFileHashes.
	verifyBlockSize = 128 * 1024
)

var (
	emptyMD5  = fmt.Sprintf("%x", md5.Sum(nil))
	emptySHA1 = fmt.Sprintf("%x", sha1.Sum(nil))
	piecePool = sync.Pool{New: func() any {
		buf := make([]byte, pieceSize)
		return &buf
	}}
	errUploadLost = errors.New("telegram: upload lost its binding")
)

// partSize returns the largest part the account and the configuration allow.
func (s *store) partSize() int64 {
	chunk := int64(s.opt.ChunkSize)
	if chunk <= 0 {
		chunk = defaultChunkSize
	}
	maxParts := s.limits.MaxParts
	if s.limits.Premium {
		maxParts = s.limits.MaxPartsPremium
	}
	if maxParts <= 0 {
		maxParts = defaultMaxParts
		if s.limits.Premium {
			maxParts = defaultMaxPartsPremium
		}
	}
	return min(chunk, int64(maxParts)*pieceSize)
}

func (s *store) uploadConcurrency() int {
	if s.opt.UploadConcurrency > 0 {
		return s.opt.UploadConcurrency
	}
	return defaultConcurrency
}

func newFileID() (int64, error) {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return 0, err
	}
	return int64(binary.LittleEndian.Uint64(b[:])), nil
}

func getPiece() *[]byte { return piecePool.Get().(*[]byte) }

func putPiece(p *[]byte) { piecePool.Put(p) }

// checkCaption returns fs.ErrorFileNameTooLong if the encoded record does not
// fit in a media caption.
func (s *store) checkCaption(r record.Record) error {
	text, err := record.Encode(r)
	if err != nil {
		return err
	}
	limit := s.limits.CaptionMax
	if limit <= 0 {
		limit = defaultCaptionMax
	}
	if len(text) > limit {
		return fmt.Errorf("%w: the record needs %d characters, the caption limit is %d",
			fs.ErrorFileNameTooLong, len(text), limit)
	}
	return nil
}

// checkMessage returns fs.ErrorFileNameTooLong if a text record does not fit
// in a message.
func (s *store) checkMessage(r record.Record) error {
	text, err := record.Encode(r)
	if err != nil {
		return err
	}
	limit := s.limits.MessageMax
	if limit <= 0 {
		limit = defaultMessageMax
	}
	if len(text) > limit {
		return fmt.Errorf("%w: the record needs %d characters, the message limit is %d",
			fs.ErrorFileNameTooLong, len(text), limit)
	}
	return nil
}

// checkUnknownCaption rejects grossly over-long PutStream names before any
// upload. When the count and size are known, the exact last-part check still
// runs; this only avoids streaming a whole file that cannot fit.
func (s *store) checkUnknownCaption(fid, parentID, name string) error {
	const huge = int64(1 << 50)
	return s.checkCaption(record.Record{
		K: record.KindPart, ID: fid, Index: 9_999_998, Count: 9_999_999,
		Offset: huge, PartSize: 1 << 30, Size: huge + 1<<30,
		Parent: parentID, Name: name, ModTime: time.Now().UnixNano(),
		MD5: strings.Repeat("0", 32), SHA1: strings.Repeat("0", 40),
	})
}

type uploadedPart struct {
	fileID int64
	pieces int
	small  bool
	md5    string
	length int64
	last   bool
	hashes [][]byte
}

// blockHasher hashes a part in verifyBlockSize blocks.
type blockHasher struct {
	h    hash.Hash
	n    int
	sums [][]byte
}

func newBlockHasher() *blockHasher { return &blockHasher{h: sha256.New()} }

func (b *blockHasher) Write(p []byte) {
	for len(p) > 0 {
		take := min(verifyBlockSize-b.n, len(p))
		_, _ = b.h.Write(p[:take])
		b.n += take
		p = p[take:]
		if b.n == verifyBlockSize {
			b.sums = append(b.sums, b.h.Sum(nil))
			b.h.Reset()
			b.n = 0
		}
	}
}

func (b *blockHasher) Finish() [][]byte {
	if b.n > 0 {
		b.sums = append(b.sums, b.h.Sum(nil))
		b.n = 0
	}
	return b.sums
}

func entryFor(fid, parentID, name string, size, modTime int64, md5sum, sha1sum string) index.Entry {
	return index.Entry{
		ID: fid, Kind: "f", Parent: parentID, Name: name,
		Size: size, ModTime: modTime, MD5: md5sum, SHA1: sha1sum,
	}
}

// upload stores one file. A size of zero creates an empty-file record and a
// negative size reads until EOF.
func (s *store) upload(ctx context.Context, parentID, name string, in io.Reader, size int64, modTime time.Time) (index.Entry, error) {
	entry, _, err := s.uploadWith(ctx, parentID, name, in, size, modTime)
	return entry, err
}

func (s *store) uploadWith(ctx context.Context, parentID, name string, in io.Reader, size int64, modTime time.Time) (entry index.Entry, effect index.Effect, err error) {
	switch {
	case size == 0:
		return s.uploadEmpty(ctx, parentID, name, modTime)
	case size < 0:
		return s.uploadStream(ctx, parentID, name, in, modTime)
	default:
		return s.uploadKnown(ctx, parentID, name, in, size, modTime)
	}
}

func (s *store) uploadEmpty(ctx context.Context, parentID, name string, modTime time.Time) (entry index.Entry, effect index.Effect, err error) {
	fid := record.NewID()
	rec := record.Record{
		K: record.KindEmpty, ID: fid, Parent: parentID, Name: name,
		ModTime: modTime.UnixNano(), MD5: emptyMD5, SHA1: emptySHA1, Nonce: record.NewNonce(),
	}
	if err := s.checkMessage(rec); err != nil {
		return index.Entry{}, index.Effect{}, err
	}

	m := s.begin()
	defer s.end(m)
	success := false
	defer s.cleanupUpload(ctx, fid, &success, &err)

	msg, err := s.send(ctx, m, rec, nil)
	if err != nil {
		return index.Entry{}, index.Effect{}, err
	}
	applied := false
	defer func() {
		if applied {
			return
		}
		if dErr := s.discardSent(ctx, msg.ID); dErr != nil {
			err = errors.Join(err, fmt.Errorf("telegram: discarding the failed upload record: %w", dErr))
		}
	}()
	effect, err = s.apply(ctx, msg)
	if err != nil {
		return index.Entry{}, index.Effect{}, err
	}
	applied = true
	if effect.Bound != fid {
		return index.Entry{}, index.Effect{}, errUploadLost
	}
	success = true
	return entryFor(fid, parentID, name, 0, modTime.UnixNano(), emptyMD5, emptySHA1), effect, nil
}

func (s *store) cleanupUpload(ctx context.Context, fid string, success *bool, err *error) {
	if *success {
		return
	}
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
	defer cancel()
	if rmErr := s.removeEntities(cleanupCtx, fid); rmErr != nil {
		*err = errors.Join(*err, fmt.Errorf("telegram: cleaning up the failed upload: %w", rmErr))
	}
}

func (s *store) uploadKnown(ctx context.Context, parentID, name string, in io.Reader, size int64, modTime time.Time) (entry index.Entry, effect index.Effect, err error) {
	partSize := s.partSize()
	count := int((size + partSize - 1) / partSize)
	lastLen := size - int64(count-1)*partSize
	fid := record.NewID()

	probe := record.Record{
		K: record.KindPart, ID: fid, Index: count - 1, Count: count,
		Offset: int64(count-1) * partSize, PartSize: lastLen,
		Parent: parentID, Name: name, Size: size, ModTime: modTime.UnixNano(),
		MD5: strings.Repeat("0", 32), SHA1: strings.Repeat("0", 40),
	}
	if err := s.checkCaption(probe); err != nil {
		return index.Entry{}, index.Effect{}, err
	}

	m := s.begin()
	defer s.end(m)
	success := false
	defer s.cleanupUpload(ctx, fid, &success, &err)

	r := bufio.NewReader(in)
	fileMD5, fileSHA1 := md5.New(), sha1.New()
	for i := range count {
		if err := ctx.Err(); err != nil {
			return index.Entry{}, index.Effect{}, err
		}
		offset := int64(i) * partSize
		length := min(partSize, size-offset)
		part, err := s.uploadPartPieces(ctx, r, length, fileMD5, fileSHA1)
		if err != nil {
			return index.Entry{}, index.Effect{}, err
		}
		isLast := i == count-1
		var md5sum, sha1sum string
		if isLast {
			md5sum = hex.EncodeToString(fileMD5.Sum(nil))
			sha1sum = hex.EncodeToString(fileSHA1.Sum(nil))
		}
		effect, err = s.sendPart(ctx, m, fid, parentID, name, i, offset, length, size, modTime, isLast, count, md5sum, sha1sum, part)
		if err != nil {
			return index.Entry{}, index.Effect{}, err
		}
	}
	if effect.Bound != fid {
		return index.Entry{}, index.Effect{}, errUploadLost
	}
	success = true
	return entryFor(fid, parentID, name, size, modTime.UnixNano(),
		hex.EncodeToString(fileMD5.Sum(nil)), hex.EncodeToString(fileSHA1.Sum(nil))), effect, nil
}

func (s *store) uploadStream(ctx context.Context, parentID, name string, in io.Reader, modTime time.Time) (entry index.Entry, effect index.Effect, err error) {
	r := bufio.NewReader(in)
	if _, err := r.Peek(1); err != nil {
		if errors.Is(err, io.EOF) {
			return s.uploadEmpty(ctx, parentID, name, modTime)
		}
		return index.Entry{}, index.Effect{}, err
	}
	fid := record.NewID()
	if err := s.checkUnknownCaption(fid, parentID, name); err != nil {
		return index.Entry{}, index.Effect{}, err
	}

	m := s.begin()
	defer s.end(m)
	success := false
	defer s.cleanupUpload(ctx, fid, &success, &err)

	fileMD5, fileSHA1 := md5.New(), sha1.New()
	var offset int64
	for partIndex := 0; ; partIndex++ {
		if err := ctx.Err(); err != nil {
			return index.Entry{}, index.Effect{}, err
		}
		part, err := s.uploadUnknownPart(ctx, r, fileMD5, fileSHA1)
		if err != nil {
			return index.Entry{}, index.Effect{}, err
		}
		isLast := part.last
		count := 0
		if isLast {
			count = partIndex + 1
			probe := record.Record{
				K: record.KindPart, ID: fid, Index: partIndex, Count: count,
				Offset: offset, PartSize: part.length, Parent: parentID, Name: name,
				Size: offset + part.length, ModTime: modTime.UnixNano(),
				MD5: strings.Repeat("0", 32), SHA1: strings.Repeat("0", 40),
			}
			if err := s.checkCaption(probe); err != nil {
				return index.Entry{}, index.Effect{}, err
			}
		}
		var md5sum, sha1sum string
		if isLast {
			md5sum = hex.EncodeToString(fileMD5.Sum(nil))
			sha1sum = hex.EncodeToString(fileSHA1.Sum(nil))
		}
		effect, err = s.sendPart(ctx, m, fid, parentID, name, partIndex, offset, part.length, offset+part.length,
			modTime, isLast, count, md5sum, sha1sum, part)
		if err != nil {
			return index.Entry{}, index.Effect{}, err
		}
		if isLast {
			if effect.Bound != fid {
				return index.Entry{}, index.Effect{}, errUploadLost
			}
			success = true
			return entryFor(fid, parentID, name, offset+part.length, modTime.UnixNano(), md5sum, sha1sum), effect, nil
		}
		offset += part.length
	}
}

// uploadPartPieces uploads a part of known length as 512 KiB pieces.
func (s *store) uploadPartPieces(ctx context.Context, r *bufio.Reader, length int64, fileMD5, fileSHA1 hash.Hash) (uploadedPart, error) {
	fileID, err := newFileID()
	if err != nil {
		return uploadedPart{}, err
	}
	small := length <= smallPartMax
	pieces := int((length + pieceSize - 1) / pieceSize)
	partMD5 := md5.New()
	var blocks *blockHasher
	if s.opt.VerifyUploads {
		blocks = newBlockHasher()
	}
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(s.uploadConcurrency())
	remaining, index := length, 0
	for remaining > 0 {
		if err := gctx.Err(); err != nil {
			_ = g.Wait()
			return uploadedPart{}, err
		}
		p := getPiece()
		want := min(int64(pieceSize), remaining)
		n, err := io.ReadFull(r, (*p)[:want])
		if err != nil {
			putPiece(p)
			_ = g.Wait()
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				read := length - remaining + int64(n)
				return uploadedPart{}, fmt.Errorf("telegram: upload: expected %d bytes, read %d: %w",
					length, read, io.ErrUnexpectedEOF)
			}
			return uploadedPart{}, err
		}
		fileMD5.Write((*p)[:n])
		fileSHA1.Write((*p)[:n])
		if small {
			partMD5.Write((*p)[:n])
		}
		if blocks != nil {
			blocks.Write((*p)[:n])
		}
		i, total, big := index, pieces, !small
		g.Go(func() error {
			defer putPiece(p)
			return s.savePiece(gctx, fileID, i, total, (*p)[:n], big)
		})
		index++
		remaining -= int64(n)
	}
	if err := g.Wait(); err != nil {
		return uploadedPart{}, err
	}
	md5sum := ""
	if small {
		md5sum = hex.EncodeToString(partMD5.Sum(nil))
	}
	part := uploadedPart{fileID: fileID, pieces: pieces, small: small, md5: md5sum, length: length}
	if blocks != nil {
		part.hashes = blocks.Finish()
	}
	return part, nil
}

// uploadUnknownPart uploads one part of unknown length. It reports last when
// the source ends with this part.
func (s *store) uploadUnknownPart(ctx context.Context, r *bufio.Reader, fileMD5, fileSHA1 hash.Hash) (uploadedPart, error) {
	partSize := s.partSize()
	if partSize <= smallPartMax {
		head := make([]byte, partSize)
		n, eof, err := readUpTo(r, head)
		if err != nil {
			return uploadedPart{}, err
		}
		return s.uploadSmallBuffer(ctx, head[:n], fileMD5, fileSHA1, eof)
	}

	head := make([]byte, smallPartMax)
	n, eof, err := readUpTo(r, head)
	if err != nil {
		return uploadedPart{}, err
	}
	if eof {
		return s.uploadSmallBuffer(ctx, head[:n], fileMD5, fileSHA1, true)
	}
	return s.uploadBigUnknownPart(ctx, r, head[:n], partSize, fileMD5, fileSHA1)
}

// readUpTo reads up to len(buf) bytes and reports whether the source ended.
func readUpTo(r *bufio.Reader, buf []byte) (int, bool, error) {
	n, err := io.ReadFull(r, buf)
	switch {
	case err == nil:
		_, peekErr := r.Peek(1)
		if peekErr == nil {
			return n, false, nil
		}
		if errors.Is(peekErr, io.EOF) {
			return n, true, nil
		}
		return n, false, peekErr
	case errors.Is(err, io.ErrUnexpectedEOF), errors.Is(err, io.EOF):
		return n, true, nil
	default:
		return n, false, err
	}
}

func (s *store) uploadSmallBuffer(ctx context.Context, data []byte, fileMD5, fileSHA1 hash.Hash, last bool) (uploadedPart, error) {
	fileID, err := newFileID()
	if err != nil {
		return uploadedPart{}, err
	}
	fileMD5.Write(data)
	fileSHA1.Write(data)
	var blocks *blockHasher
	if s.opt.VerifyUploads {
		blocks = newBlockHasher()
		blocks.Write(data)
	}
	sum := md5.Sum(data)
	pieces := int((int64(len(data)) + pieceSize - 1) / pieceSize)
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(s.uploadConcurrency())
	for i := range pieces {
		from := i * pieceSize
		to := min(from+pieceSize, len(data))
		index, piece := i, data[from:to]
		g.Go(func() error {
			return s.savePiece(gctx, fileID, index, 0, piece, false)
		})
	}
	if err := g.Wait(); err != nil {
		return uploadedPart{}, err
	}
	part := uploadedPart{
		fileID: fileID, pieces: pieces, small: true,
		md5: hex.EncodeToString(sum[:]), length: int64(len(data)), last: last,
	}
	if blocks != nil {
		part.hashes = blocks.Finish()
	}
	return part, nil
}

// uploadBigUnknownPart streams the remainder of a part larger than
// smallPartMax. The first bytes were already read into head.
func (s *store) uploadBigUnknownPart(ctx context.Context, r *bufio.Reader, head []byte, partSize int64, fileMD5, fileSHA1 hash.Hash) (uploadedPart, error) {
	fileID, err := newFileID()
	if err != nil {
		return uploadedPart{}, err
	}
	fileMD5.Write(head)
	fileSHA1.Write(head)
	var blocks *blockHasher
	if s.opt.VerifyUploads {
		blocks = newBlockHasher()
		blocks.Write(head)
	}
	length := int64(len(head))
	remaining := partSize - length
	pieces := (len(head) + pieceSize - 1) / pieceSize
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(s.uploadConcurrency())
	for i := 0; i < pieces; i++ {
		from := i * pieceSize
		to := min(from+pieceSize, len(head))
		index, piece := i, head[from:to]
		g.Go(func() error {
			return s.savePiece(gctx, fileID, index, -1, piece, true)
		})
	}

	var pending []byte
	pendingIndex := 0
	last := false
	for remaining > 0 {
		if err := gctx.Err(); err != nil {
			_ = g.Wait()
			return uploadedPart{}, err
		}
		p := getPiece()
		want := min(int64(pieceSize), remaining)
		n, readErr := io.ReadFull(r, (*p)[:want])
		if n > 0 {
			fileMD5.Write((*p)[:n])
			fileSHA1.Write((*p)[:n])
			if blocks != nil {
				blocks.Write((*p)[:n])
			}
			if pending != nil {
				index, piece := pendingIndex, pending
				g.Go(func() error {
					return s.savePiece(gctx, fileID, index, -1, piece, true)
				})
			}
			pending = append([]byte(nil), (*p)[:n]...)
			pendingIndex = pieces
			pieces++
			length += int64(n)
			remaining -= int64(n)
		}
		putPiece(p)
		switch {
		case readErr == nil:
		case errors.Is(readErr, io.EOF), errors.Is(readErr, io.ErrUnexpectedEOF):
			last = true
			remaining = 0
		default:
			_ = g.Wait()
			return uploadedPart{}, readErr
		}
		if remaining == 0 && !last {
			if _, peekErr := r.Peek(1); errors.Is(peekErr, io.EOF) {
				last = true
			} else if peekErr != nil {
				_ = g.Wait()
				return uploadedPart{}, peekErr
			}
		}
	}
	if pending == nil {
		_ = g.Wait()
		return uploadedPart{}, errors.New("telegram: upload: no final piece")
	}
	index, piece := pendingIndex, pending
	g.Go(func() error {
		return s.savePiece(gctx, fileID, index, pieces, piece, true)
	})
	if err := g.Wait(); err != nil {
		return uploadedPart{}, err
	}
	part := uploadedPart{fileID: fileID, pieces: pieces, length: length, last: last}
	if blocks != nil {
		part.hashes = blocks.Finish()
	}
	return part, nil
}

func (s *store) savePiece(ctx context.Context, fileID int64, index, total int, data []byte, big bool) error {
	return s.pacer.Call(func() (bool, error) {
		var err error
		if big {
			err = s.api.SaveBigFilePart(ctx, &tg.UploadSaveBigFilePartRequest{
				FileID: fileID, FilePart: index, FileTotalParts: total, Bytes: data,
			})
		} else {
			err = s.api.SaveFilePart(ctx, &tg.UploadSaveFilePartRequest{
				FileID: fileID, FilePart: index, Bytes: data,
			})
		}
		return shouldRetry(ctx, err)
	})
}

func (s *store) sendPart(ctx context.Context, m *mutation, fid, parentID, name string, idx int, offset, length, totalSize int64, modTime time.Time, isLast bool, count int, md5sum, sha1sum string, part uploadedPart) (effect index.Effect, err error) {
	rec := record.Record{K: record.KindPart, ID: fid, Index: idx, Offset: offset, PartSize: length}
	if isLast {
		rec.Count = count
		rec.Parent = parentID
		rec.Name = name
		rec.Size = totalSize
		rec.ModTime = modTime.UnixNano()
		rec.MD5 = md5sum
		rec.SHA1 = sha1sum
	}
	var file tg.InputFileClass
	if part.small {
		file = &tg.InputFile{ID: part.fileID, Parts: part.pieces, Name: name, MD5Checksum: part.md5}
	} else {
		file = &tg.InputFileBig{ID: part.fileID, Parts: part.pieces, Name: name}
	}
	media := &tg.InputMediaUploadedDocument{
		ForceFile:  true,
		MimeType:   "application/octet-stream",
		File:       file,
		Attributes: []tg.DocumentAttributeClass{&tg.DocumentAttributeFilename{FileName: name}},
	}
	media.SetFlags()

	msg, err := s.send(ctx, m, rec, media)
	if err != nil {
		return index.Effect{}, err
	}
	applied := false
	defer func() {
		if applied {
			return
		}
		if dErr := s.discardSent(ctx, msg.ID); dErr != nil {
			err = errors.Join(err, fmt.Errorf("telegram: discarding the failed upload record: %w", dErr))
		}
	}()
	if msg.Doc == nil {
		return index.Effect{}, errors.New("telegram: upload: the answer has no document")
	}
	if msg.Doc.Size != length {
		return index.Effect{}, fmt.Errorf("telegram: upload: document is %d bytes, want %d", msg.Doc.Size, length)
	}
	if s.opt.VerifyUploads {
		if err := s.verifyUpload(ctx, msg.Doc, part.hashes, length); err != nil {
			return index.Effect{}, err
		}
	}
	effect, err = s.apply(ctx, msg)
	if err != nil {
		return index.Effect{}, err
	}
	applied = true
	return effect, nil
}

// verifyUpload compares the SHA-256 of every block of the uploaded part with
// Telegram's copy. The record is not applied until this succeeds.
func (s *store) verifyUpload(ctx context.Context, doc *index.Doc, want [][]byte, length int64) error {
	if len(want) == 0 {
		return errors.New("telegram: upload: no hashes to verify")
	}
	loc := &tg.InputDocumentFileLocation{
		ID: doc.ID, AccessHash: doc.AccessHash, FileReference: doc.FileRef,
	}
	seen := make([]bool, len(want))
	for offset := int64(0); offset < length; {
		var hashes []tg.FileHash
		err := s.pacer.Call(func() (bool, error) {
			var err error
			hashes, err = s.api.GetFileHashes(ctx, doc.DC, &tg.UploadGetFileHashesRequest{
				Location: loc, Offset: offset,
			})
			return shouldRetry(ctx, err)
		})
		if err != nil {
			return err
		}
		next := offset
		for _, hash := range hashes {
			if hash.Offset < 0 || hash.Offset >= length {
				continue
			}
			index := int(hash.Offset / verifyBlockSize)
			if index >= len(want) {
				continue
			}
			if !bytes.Equal(hash.Hash, want[index]) {
				return fmt.Errorf("telegram: upload: hash mismatch at offset %d", hash.Offset)
			}
			seen[index] = true
			next = max(next, hash.Offset+int64(max(hash.Limit, 1)))
		}
		if next <= offset {
			return fmt.Errorf("telegram: upload: no hashes returned at offset %d", offset)
		}
		offset = next
	}
	for i, ok := range seen {
		if !ok {
			return fmt.Errorf("telegram: upload: block %d was not verified", i)
		}
	}
	return nil
}

// discardSent durably queues a message that was sent but never indexed, then
// tries to delete it. The tombstone keeps catch-up from resurrecting it if the
// delete fails or the process dies first.
func (s *store) discardSent(ctx context.Context, id int) error {
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
	defer cancel()
	if err := s.idx.QueueDelete(cleanupCtx, id); err != nil {
		return err
	}
	s.mu.Lock()
	delete(s.unapplied, id)
	s.mu.Unlock()
	return s.flushDeletes(cleanupCtx)
}
