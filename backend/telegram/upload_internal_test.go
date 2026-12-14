package telegram

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha1"
	"fmt"
	"runtime"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gotd/td/tg"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/hash"
	"github.com/rclone/rclone/fs/object"
	"github.com/stretchr/testify/require"

	"github.com/WunderWungiel/rclone-telegram/backend/telegram/index"
	"github.com/WunderWungiel/rclone-telegram/backend/telegram/record"
)

func testUploadFs(t *testing.T, fake *fakeTG, chunk fs.SizeSuffix) *Fs {
	t.Helper()
	opt := storeOptions(t)
	if chunk != 0 {
		opt.ChunkSize = chunk
	}
	return testFs(t, &opt, fake, "")
}

func uploadSrc(remote string, size int64, modTime time.Time) fs.ObjectInfo {
	return object.NewStaticObjectInfo(remote, modTime, size, true, nil, nil)
}

// objectBytes returns the content that the index and the fake hold for remote.
func objectBytes(t *testing.T, ctx context.Context, fake *fakeTG, f *Fs, remote string) []byte {
	t.Helper()
	obj, err := f.NewObject(ctx, remote)
	require.NoError(t, err)
	parts, err := f.s.ix().Parts(ctx, obj.(*Object).ID())
	require.NoError(t, err)
	var out []byte
	for _, part := range parts {
		out = append(out, fake.docBytes(part.MsgID)...)
	}
	return out
}

// fakeRecords returns the decoded records of a kind in message order.
func fakeRecords(t *testing.T, fake *fakeTG, kind record.Kind) []record.Record {
	t.Helper()
	var out []record.Record
	for _, msg := range fake.messages() {
		rec, err := record.Decode(msg.Message)
		if err != nil || rec.K != kind {
			continue
		}
		out = append(out, rec)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Index < out[j].Index })
	return out
}

func uploadTestData(size int64) []byte {
	data := make([]byte, size)
	for i := range data {
		data[i] = byte(i*31 + i/251)
	}
	return data
}

func TestUploadSizes(t *testing.T) {
	ctx := t.Context()
	modTime := time.Unix(1700000000, 123456789)
	for _, tc := range []struct {
		name      string
		size      int64
		chunk     fs.SizeSuffix
		parts     int
		saveCalls int
		bigCalls  int
	}{
		{name: "1B", size: 1, parts: 1, saveCalls: 1},
		{name: "512KiB", size: 512 << 10, parts: 1, saveCalls: 1},
		{name: "10MiB", size: 10 << 20, parts: 1, saveCalls: 20},
		{name: "10MiB+1", size: 10<<20 + 1, parts: 1, bigCalls: 21},
		{name: "3parts+7", size: 3<<20 + 7, chunk: 1 << 20, parts: 4, saveCalls: 7},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake := newFakeTG(t)
			postStoreGenesis(t, fake)
			f := testUploadFs(t, fake, tc.chunk)
			data := uploadTestData(tc.size)
			saveBefore := fake.callCount(mSaveFilePart)
			bigBefore := fake.callCount(mSaveBigFilePart)

			obj, err := f.Put(ctx, bytes.NewReader(data), uploadSrc("file", tc.size, modTime))
			require.NoError(t, err)
			require.Equal(t, tc.size, obj.Size())
			require.Equal(t, data, objectBytes(t, ctx, fake, f, "file"))
			require.Equal(t, tc.saveCalls, fake.callCount(mSaveFilePart)-saveBefore)
			require.Equal(t, tc.bigCalls, fake.callCount(mSaveBigFilePart)-bigBefore)

			parts := fakeRecords(t, fake, record.KindPart)
			require.Len(t, parts, tc.parts)
			for i, rec := range parts {
				require.Equal(t, i, rec.Index)
				if i < len(parts)-1 {
					require.Zero(t, rec.Count, "only the last part carries the count")
				}
			}
			last := parts[len(parts)-1]
			require.Equal(t, tc.parts, last.Count)
			require.Equal(t, tc.size, last.Size)
			require.Equal(t, modTime.UnixNano(), last.ModTime)
			require.Equal(t, fmt.Sprintf("%x", md5.Sum(data)), last.MD5)
			require.Equal(t, fmt.Sprintf("%x", sha1.Sum(data)), last.SHA1)
		})
	}
}

func TestUploadHashes(t *testing.T) {
	ctx := t.Context()
	fake := newFakeTG(t)
	postStoreGenesis(t, fake)
	f := testUploadFs(t, fake, 1<<20)
	data := uploadTestData(3<<20 + 123)
	obj, err := f.Put(ctx, bytes.NewReader(data), uploadSrc("file", int64(len(data)), time.Now()))
	require.NoError(t, err)

	md5sum, err := obj.Hash(ctx, hash.MD5)
	require.NoError(t, err)
	require.Equal(t, fmt.Sprintf("%x", md5.Sum(data)), md5sum)
	sha1sum, err := obj.Hash(ctx, hash.SHA1)
	require.NoError(t, err)
	require.Equal(t, fmt.Sprintf("%x", sha1.Sum(data)), sha1sum)
}

// pauseSend blocks on the last record of an upload until release is closed.
type pauseSend struct {
	*fakeTG
	pause   chan struct{}
	release chan struct{}
	pauseOn atomic.Bool
	once    atomic.Bool
}

func newPauseSend(t *testing.T, fake *fakeTG) *pauseSend {
	return &pauseSend{
		fakeTG: fake, pause: make(chan struct{}), release: make(chan struct{}),
	}
}

func (p *pauseSend) SendMedia(ctx context.Context, req *tg.MessagesSendMediaRequest) (tg.UpdatesClass, error) {
	rec, err := record.Decode(req.Message)
	if err == nil && p.pauseOn.Load() && rec.IsLast() && p.once.CompareAndSwap(false, true) {
		close(p.pause)
		<-p.release
	}
	return p.fakeTG.SendMedia(ctx, req)
}

func runUpload(t *testing.T, fn func() (fs.Object, error)) chan error {
	t.Helper()
	done := make(chan error, 1)
	go func() {
		_, err := fn()
		done <- err
	}()
	return done
}

func waitUpload(t *testing.T, done chan error) {
	t.Helper()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("upload did not finish")
	}
}

func TestUploadNotVisibleUntilLast(t *testing.T) {
	ctx := t.Context()
	fake := newFakeTG(t)
	postStoreGenesis(t, fake)
	opt := storeOptions(t)
	opt.ChunkSize = 1 << 20
	api := newPauseSend(t, fake)
	f := testFs(t, &opt, api, "")

	data := uploadTestData(1<<20 + 1000)
	api.pauseOn.Store(true)
	done := runUpload(t, func() (fs.Object, error) {
		return f.Put(ctx, bytes.NewReader(data), uploadSrc("file", int64(len(data)), time.Now()))
	})
	<-api.pause
	_, err := f.NewObject(ctx, "file")
	require.ErrorIs(t, err, fs.ErrorObjectNotFound)
	close(api.release)
	waitUpload(t, done)
	obj, err := f.NewObject(ctx, "file")
	require.NoError(t, err)
	require.Equal(t, int64(len(data)), obj.Size())
}

type failThirdSend struct {
	*fakeTG
	calls atomic.Int32
}

func (p *failThirdSend) SendMedia(ctx context.Context, req *tg.MessagesSendMediaRequest) (tg.UpdatesClass, error) {
	if p.calls.Add(1) == 3 {
		return nil, tgErr(400, "MEDIA_INVALID", 0)
	}
	return p.fakeTG.SendMedia(ctx, req)
}

func TestUploadFailureCleansUp(t *testing.T) {
	ctx := t.Context()
	fake := newFakeTG(t)
	postStoreGenesis(t, fake)
	opt := storeOptions(t)
	opt.ChunkSize = 1 << 20
	f := testFs(t, &opt, &failThirdSend{fakeTG: fake}, "")

	data := uploadTestData(2<<20 + 1000)
	_, err := f.Put(ctx, bytes.NewReader(data), uploadSrc("file", int64(len(data)), time.Now()))
	require.Error(t, err)
	require.Len(t, fake.messages(), 1, "only the genesis message remains")
	pending, err := f.s.ix().PendingDeletes(ctx, 100)
	require.NoError(t, err)
	require.Empty(t, pending)
	_, err = f.NewObject(ctx, "file")
	require.ErrorIs(t, err, fs.ErrorObjectNotFound)
}

func TestUploadPieceRetried(t *testing.T) {
	ctx := t.Context()
	fake := newFakeTG(t)
	postStoreGenesis(t, fake)
	fake.failNext[mSaveBigFilePart] = []error{tgErr(500, "RPC_CALL_FAIL", 0)}
	opt := storeOptions(t)
	opt.ChunkSize = 20 << 20
	f := testFs(t, &opt, fake, "")

	data := uploadTestData(12 << 20)
	before := fake.callCount(mSaveBigFilePart)
	obj, err := f.Put(ctx, bytes.NewReader(data), uploadSrc("file", int64(len(data)), time.Now()))
	require.NoError(t, err)
	require.Equal(t, int64(len(data)), obj.Size())
	require.Equal(t, data, objectBytes(t, ctx, fake, f, "file"))
	pieces := (len(data) + pieceSize - 1) / pieceSize
	require.Equal(t, before+pieces+1, fake.callCount(mSaveBigFilePart))
}

type cancelSave struct {
	*fakeTG
	cancel context.CancelFunc
	calls  atomic.Int32
}

func (c *cancelSave) SaveFilePart(ctx context.Context, req *tg.UploadSaveFilePartRequest) error {
	if c.calls.Add(1) == 5 {
		c.cancel()
	}
	return c.fakeTG.SaveFilePart(ctx, req)
}

func TestUploadCancelNoCompletion(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	fake := newFakeTG(t)
	postStoreGenesis(t, fake)
	opt := storeOptions(t)
	opt.ChunkSize = 1 << 20
	api := &cancelSave{fakeTG: fake, cancel: cancel}
	f := testFs(t, &opt, api, "")
	baseline := runtime.NumGoroutine()

	data := uploadTestData(2<<20 + 1000)
	_, err := f.Put(ctx, bytes.NewReader(data), uploadSrc("file", int64(len(data)), time.Now()))
	require.ErrorIs(t, err, context.Canceled)
	for _, rec := range fakeRecords(t, fake, record.KindPart) {
		require.False(t, rec.IsLast(), "the completion record must not be sent")
	}
	require.Len(t, fake.messages(), 1, "the canceled upload is cleaned up")
	pending, err := f.s.ix().PendingDeletes(t.Context(), 100)
	require.NoError(t, err)
	require.Empty(t, pending)
	require.Eventually(t, func() bool {
		return runtime.NumGoroutine() <= baseline+1
	}, time.Second, 10*time.Millisecond)
}

func TestUploadSizeMismatch(t *testing.T) {
	ctx := t.Context()
	fake := newFakeTG(t)
	postStoreGenesis(t, fake)
	f := testUploadFs(t, fake, 0)

	_, err := f.Put(ctx, bytes.NewReader(uploadTestData(99)), uploadSrc("file", 100, time.Now()))
	require.Error(t, err)
	require.Len(t, fake.messages(), 1)
	pending, err := f.s.ix().PendingDeletes(ctx, 100)
	require.NoError(t, err)
	require.Empty(t, pending)
}

func TestUpdateAtomic(t *testing.T) {
	ctx := t.Context()
	fake := newFakeTG(t)
	postStoreGenesis(t, fake)
	opt := storeOptions(t)
	opt.ChunkSize = 1 << 20
	api := newPauseSend(t, fake)
	f := testFs(t, &opt, api, "")

	oldData := uploadTestData(1<<20 + 100)
	oldObj, err := f.Put(ctx, bytes.NewReader(oldData), uploadSrc("file", int64(len(oldData)), time.Now()))
	require.NoError(t, err)
	oldID := oldObj.(*Object).ID()
	oldParts, err := f.s.ix().Parts(ctx, oldID)
	require.NoError(t, err)
	require.NotEmpty(t, oldParts)

	newData := uploadTestData(1<<20 + 200)
	api.pauseOn.Store(true)
	done := runUpload(t, func() (fs.Object, error) {
		return nil, oldObj.Update(ctx, bytes.NewReader(newData), uploadSrc("file", int64(len(newData)), time.Now()))
	})
	<-api.pause

	// Readers still see the old version, byte for byte and in the index.
	obj, err := f.NewObject(ctx, "file")
	require.NoError(t, err)
	require.Equal(t, oldID, obj.(*Object).ID())
	require.Equal(t, oldData, objectBytes(t, ctx, fake, f, "file"))

	close(api.release)
	waitUpload(t, done)

	obj, err = f.NewObject(ctx, "file")
	require.NoError(t, err)
	require.NotEqual(t, oldID, obj.(*Object).ID())
	require.Equal(t, newData, objectBytes(t, ctx, fake, f, "file"))
	for _, part := range oldParts {
		require.NotContains(t, fake.msgs, part.MsgID, "the old part messages are deleted")
	}
	pending, err := f.s.ix().PendingDeletes(ctx, 100)
	require.NoError(t, err)
	require.Empty(t, pending)
}

func TestPutEmptyFile(t *testing.T) {
	ctx := t.Context()
	fake := newFakeTG(t)
	postStoreGenesis(t, fake)
	f := testUploadFs(t, fake, 0)
	before := fake.callCount(mSendMessage)

	obj, err := f.Put(ctx, bytes.NewReader(nil), uploadSrc("empty", 0, time.Now()))
	require.NoError(t, err)
	require.Equal(t, int64(0), obj.Size())
	require.Equal(t, before+1, fake.callCount(mSendMessage))
	md5sum, err := obj.Hash(ctx, hash.MD5)
	require.NoError(t, err)
	require.Equal(t, "d41d8cd98f00b204e9800998ecf8427e", md5sum)
	sha1sum, err := obj.Hash(ctx, hash.SHA1)
	require.NoError(t, err)
	require.Equal(t, "da39a3ee5e6b4b0d3255bfef95601890afd80709", sha1sum)

	recs := fakeRecords(t, fake, record.KindEmpty)
	require.Len(t, recs, 1)
	require.Equal(t, "empty", recs[0].Name)
}

func TestNameTooLong(t *testing.T) {
	ctx := t.Context()
	fake := newFakeTG(t)
	postStoreGenesis(t, fake)
	f := testUploadFs(t, fake, 0)
	before := fake.callCount(mSaveFilePart) + fake.callCount(mSaveBigFilePart) +
		fake.callCount(mSendMedia) + fake.callCount(mSendMessage)

	name := strings.Repeat("a", 1000)
	data := uploadTestData(1)
	_, err := f.Put(ctx, bytes.NewReader(data), uploadSrc(name, int64(len(data)), time.Now()))
	require.ErrorIs(t, err, fs.ErrorFileNameTooLong)
	after := fake.callCount(mSaveFilePart) + fake.callCount(mSaveBigFilePart) +
		fake.callCount(mSendMedia) + fake.callCount(mSendMessage)
	require.Equal(t, before, after, "no upload RPCs before the caption check")
}

func TestPutStream(t *testing.T) {
	ctx := t.Context()
	fake := newFakeTG(t)
	postStoreGenesis(t, fake)
	opt := storeOptions(t)
	opt.ChunkSize = 1 << 20
	f := testFs(t, &opt, fake, "")

	data := uploadTestData(2<<20 + 1<<19)
	obj, err := f.PutStream(ctx, bytes.NewReader(data), uploadSrc("stream", -1, time.Now()))
	require.NoError(t, err)
	require.Equal(t, int64(len(data)), obj.Size())
	require.Equal(t, data, objectBytes(t, ctx, fake, f, "stream"))
	parts := fakeRecords(t, fake, record.KindPart)
	require.Len(t, parts, 3)
	require.Equal(t, 3, parts[2].Count)
	for _, rec := range parts[:2] {
		require.Zero(t, rec.Count)
	}
}

func TestUploadConcurrencyLimit(t *testing.T) {
	ctx := t.Context()
	fake := newFakeTG(t)
	postStoreGenesis(t, fake)
	opt := storeOptions(t)
	opt.ChunkSize = 20 << 20
	opt.UploadConcurrency = 2
	f := testFs(t, &opt, fake, "")

	data := uploadTestData(12 << 20)
	_, err := f.Put(ctx, bytes.NewReader(data), uploadSrc("file", int64(len(data)), time.Now()))
	require.NoError(t, err)
	require.LessOrEqual(t, fake.maxInFlight[mSaveBigFilePart], int32(2))
}

func TestVerifyUploads(t *testing.T) {
	for _, tc := range []struct {
		name    string
		corrupt bool
	}{
		{name: "matching"},
		{name: "mismatch", corrupt: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			fake := newFakeTG(t)
			postStoreGenesis(t, fake)
			fake.corruptFileHashes = tc.corrupt
			opt := storeOptions(t)
			opt.ChunkSize = 1 << 20
			opt.VerifyUploads = true
			f := testFs(t, &opt, fake, "")

			data := uploadTestData(1<<20 + 1000)
			obj, err := f.Put(ctx, bytes.NewReader(data), uploadSrc("file", int64(len(data)), time.Now()))
			if tc.corrupt {
				require.Error(t, err)
				require.Len(t, fake.messages(), 1, "only the genesis message remains")
				pending, pendingErr := f.s.ix().PendingDeletes(ctx, 100)
				require.NoError(t, pendingErr)
				require.Empty(t, pending)
				return
			}
			require.NoError(t, err)
			require.Equal(t, int64(len(data)), obj.Size())
			require.Equal(t, data, objectBytes(t, ctx, fake, f, "file"))
			require.Positive(t, fake.callCount(mGetFileHashes))
		})
	}
}

func TestPutCreatesFsRoot(t *testing.T) {
	ctx := t.Context()
	fake := newFakeTG(t)
	postStoreGenesis(t, fake)
	opt := storeOptions(t)
	f, err := newFsWith(ctx, "test", "t", &opt, testStore(t, ctx, &opt, fake))
	require.NoError(t, err)

	data := uploadTestData(1000)
	_, err = f.Put(ctx, bytes.NewReader(data), uploadSrc("file", int64(len(data)), time.Now()))
	require.NoError(t, err)
	require.Equal(t, data, objectBytes(t, ctx, fake, f, "file"))
	entries, err := f.List(ctx, "")
	require.NoError(t, err)
	require.Len(t, entries, 1)
}

// badDocSize answers sendMedia normally, then lies about the document size.
type badDocSize struct{ *fakeTG }

func (b *badDocSize) SendMedia(ctx context.Context, req *tg.MessagesSendMediaRequest) (tg.UpdatesClass, error) {
	updates, err := b.fakeTG.SendMedia(ctx, req)
	if err != nil {
		return updates, err
	}
	for _, update := range updates.(*tg.Updates).Updates {
		msg, ok := update.(*tg.UpdateNewChannelMessage)
		if !ok {
			continue
		}
		m, ok := msg.Message.(*tg.Message)
		if !ok {
			continue
		}
		media, ok := m.Media.(*tg.MessageMediaDocument)
		if !ok {
			continue
		}
		if doc, ok := media.Document.(*tg.Document); ok {
			doc.Size++
		}
	}
	return updates, nil
}

func TestFailedUploadDoesNotResurrect(t *testing.T) {
	for _, tc := range []struct {
		name    string
		failed  bool
		badSize bool
	}{
		{name: "verify-mismatch", failed: true},
		{name: "document-size", badSize: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, ci := fs.AddConfig(t.Context())
			ci.LowLevelRetries = 1
			opt := storeOptions(t)
			opt.ChunkSize = 1 << 20
			fake := newFakeTG(t)
			postStoreGenesis(t, fake)
			var api tgAPI = fake
			if tc.failed {
				fake.corruptFileHashes = true
				opt.VerifyUploads = true
				fake.failNext[mDeleteMessages] = []error{errFakeTransport}
			}
			if tc.badSize {
				api = &badDocSize{fakeTG: fake}
			}
			s := testStore(t, ctx, &opt, api)
			f, err := newFsWith(ctx, "test", "", &opt, s)
			require.NoError(t, err)

			data := uploadTestData(1000)
			_, err = f.Put(ctx, bytes.NewReader(data), uploadSrc("file", int64(len(data)), time.Now()))
			require.Error(t, err)
			s.mu.Lock()
			unapplied := len(s.unapplied)
			checkpoint, maxApplied := s.checkpointLocked(), s.maxApplied
			s.mu.Unlock()
			require.Empty(t, unapplied)
			require.Equal(t, maxApplied, checkpoint)
			require.NoError(t, s.close())

			reopened := testStore(t, ctx, &opt, api)
			require.NoError(t, reopened.open(ctx))
			_, err = reopened.ix().Lookup(ctx, "file")
			require.ErrorIs(t, err, index.ErrNotFound)
		})
	}
}

func TestUpdateDeleteFailureStillSucceeds(t *testing.T) {
	ctx, ci := fs.AddConfig(t.Context())
	ci.LowLevelRetries = 1
	opt := storeOptions(t)
	opt.ChunkSize = 1 << 20
	fake := newFakeTG(t)
	postStoreGenesis(t, fake)
	s := testStore(t, ctx, &opt, fake)
	f, err := newFsWith(ctx, "test", "", &opt, s)
	require.NoError(t, err)

	oldData := uploadTestData(1<<20 + 100)
	obj, err := f.Put(ctx, bytes.NewReader(oldData), uploadSrc("file", int64(len(oldData)), time.Now()))
	require.NoError(t, err)
	oldParts, err := f.s.ix().Parts(ctx, obj.(*Object).ID())
	require.NoError(t, err)
	require.NotEmpty(t, oldParts)

	fake.failNext[mDeleteMessages] = []error{errFakeTransport}
	newData := uploadTestData(1<<20 + 200)
	require.NoError(t, obj.Update(ctx, bytes.NewReader(newData), uploadSrc("file", int64(len(newData)), time.Now())))
	require.Equal(t, newData, objectBytes(t, ctx, fake, f, "file"))
	pending, err := f.s.ix().PendingDeletes(ctx, 100)
	require.NoError(t, err)
	require.NotEmpty(t, pending, "the old parts must stay queued after a failed delete")
}

func TestTextRecordNameTooLong(t *testing.T) {
	ctx := t.Context()
	fake := newFakeTG(t)
	postStoreGenesis(t, fake)
	f := testUploadFs(t, fake, 0)
	name := strings.Repeat("a", 4000)
	before := fake.callCount(mSendMessage)

	_, err := f.Put(ctx, bytes.NewReader(nil), uploadSrc(name, 0, time.Now()))
	require.ErrorIs(t, err, fs.ErrorFileNameTooLong)
	require.ErrorIs(t, f.Mkdir(ctx, name), fs.ErrorFileNameTooLong)
	require.Equal(t, before, fake.callCount(mSendMessage), "no message is sent")
}

func TestPutStreamLargeParts(t *testing.T) {
	ctx := t.Context()
	fake := newFakeTG(t)
	postStoreGenesis(t, fake)
	opt := storeOptions(t)
	opt.ChunkSize = 20 << 20
	f := testFs(t, &opt, fake, "")

	data := uploadTestData(25<<20 + 3)
	obj, err := f.PutStream(ctx, bytes.NewReader(data), uploadSrc("stream", -1, time.Now()))
	require.NoError(t, err)
	require.Equal(t, int64(len(data)), obj.Size())
	require.Equal(t, data, objectBytes(t, ctx, fake, f, "stream"))
	parts := fakeRecords(t, fake, record.KindPart)
	require.Len(t, parts, 2)
	require.Equal(t, 2, parts[1].Count)
}

func TestPutStreamChecksNameBeforeUpload(t *testing.T) {
	ctx := t.Context()
	fake := newFakeTG(t)
	postStoreGenesis(t, fake)
	opt := storeOptions(t)
	opt.ChunkSize = 1 << 20
	f := testFs(t, &opt, fake, "")

	longName := strings.Repeat("a", 700)
	before := fake.callCount(mSaveFilePart) + fake.callCount(mSaveBigFilePart) + fake.callCount(mSendMedia)
	_, err := f.PutStream(ctx, bytes.NewReader(uploadTestData(2<<20)), uploadSrc(longName, -1, time.Now()))
	require.ErrorIs(t, err, fs.ErrorFileNameTooLong)
	after := fake.callCount(mSaveFilePart) + fake.callCount(mSaveBigFilePart) + fake.callCount(mSendMedia)
	require.Equal(t, before, after, "no upload RPCs before the name check")

	shortName := strings.Repeat("b", 400)
	data := uploadTestData(1000)
	obj, err := f.PutStream(ctx, bytes.NewReader(data), uploadSrc(shortName, -1, time.Now()))
	require.NoError(t, err)
	require.Equal(t, int64(len(data)), obj.Size())
	require.Equal(t, data, objectBytes(t, ctx, fake, f, shortName))
}
