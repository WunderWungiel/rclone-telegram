package telegram

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math/rand/v2"
	"path"
	"testing"
	"time"

	"github.com/gotd/td/tg"
	"github.com/rclone/rclone/fs"
	"github.com/stretchr/testify/require"

	"github.com/WunderWungiel/rclone-telegram/backend/telegram/index"
	"github.com/WunderWungiel/rclone-telegram/backend/telegram/record"
)

func newOpsFs(t *testing.T) (*Fs, *fakeTG) {
	t.Helper()
	fake := newFakeTG(t)
	postStoreGenesis(t, fake)
	return testUploadFs(t, fake, 4096), fake
}

func putOpsFile(t *testing.T, f *Fs, remote string, data []byte, modTime time.Time) fs.Object {
	t.Helper()
	obj, err := f.Put(t.Context(), bytes.NewReader(data), uploadSrc(remote, int64(len(data)), modTime))
	require.NoError(t, err)
	return obj
}

func readOpsFile(t *testing.T, obj fs.Object) []byte {
	t.Helper()
	r, err := obj.Open(t.Context())
	require.NoError(t, err)
	defer func() { require.NoError(t, r.Close()) }()
	data, err := io.ReadAll(r)
	require.NoError(t, err)
	return data
}

func TestCopyServerSide(t *testing.T) {
	f, fake := newOpsFs(t)
	ctx := t.Context()
	data := uploadTestData(9000)
	src := putOpsFile(t, f, "source", data, time.Unix(1700000000, 123))
	before := fake.messages()
	small, big := fake.callCount(mSaveFilePart), fake.callCount(mSaveBigFilePart)
	require.NotNil(t, f.Features().Copy)

	dst, err := f.Copy(ctx, src, "copy")
	require.NoError(t, err)
	require.Len(t, fake.messages(), len(before)+3)
	require.Equal(t, small, fake.callCount(mSaveFilePart))
	require.Equal(t, big, fake.callCount(mSaveBigFilePart))
	require.NotEqual(t, src.(*Object).ID(), dst.(*Object).ID())
	require.Equal(t, src.ModTime(ctx), dst.ModTime(ctx))
	require.Equal(t, data, readOpsFile(t, dst))
	require.Equal(t, data, readOpsFile(t, src))
	require.NoError(t, src.Remove(ctx))
	require.Equal(t, data, readOpsFile(t, dst))
}

func TestCopyRefreshAndOverwrite(t *testing.T) {
	f, fake := newOpsFs(t)
	ctx := t.Context()
	data := uploadTestData(5000)
	src := putOpsFile(t, f, "source", data, time.Now())
	parts, err := f.s.ix().Parts(ctx, src.(*Object).ID())
	require.NoError(t, err)
	dst := putOpsFile(t, f, "copy", []byte("old"), time.Now())
	oldParts, err := f.s.ix().Parts(ctx, dst.(*Object).ID())
	require.NoError(t, err)
	before := fake.callCount(mGetMessages)
	fake.mu.Lock()
	fake.fileRefGen[parts[0].Doc.ID]++
	fake.mu.Unlock()
	dst, err = f.Copy(ctx, src, "copy")
	require.NoError(t, err)
	require.Equal(t, before+1, fake.callCount(mGetMessages))
	refreshed, err := f.s.ix().Parts(ctx, src.(*Object).ID())
	require.NoError(t, err)
	require.NotEqual(t, parts[0].Doc.FileRef, refreshed[0].Doc.FileRef)
	require.Equal(t, data, readOpsFile(t, dst))
	require.NotContains(t, fake.liveIDs(), oldParts[0].MsgID)
}

func TestCopyFailureCleansUp(t *testing.T) {
	f, fake := newOpsFs(t)
	ctx := t.Context()
	src := putOpsFile(t, f, "source", uploadTestData(5000), time.Now())
	putOpsFile(t, f, "copy", []byte("old"), time.Now())
	before := fake.liveIDs()
	calls := fake.callCount(mSendMedia)
	expired := tgErr(400, "FILE_REFERENCE_EXPIRED", 0)
	fake.failNext[mSendMedia] = []error{nil, expired, expired}
	_, err := f.Copy(ctx, src, "copy")
	require.ErrorIs(t, err, expired)
	require.Equal(t, calls+3, fake.callCount(mSendMedia))
	require.Equal(t, before, fake.liveIDs())
	dst, err := f.NewObject(ctx, "copy")
	require.NoError(t, err)
	require.Equal(t, []byte("old"), readOpsFile(t, dst))
}

func TestMoveOverwrites(t *testing.T) {
	f, fake := newOpsFs(t)
	ctx := t.Context()
	data := uploadTestData(5000)
	src := putOpsFile(t, f, "a", data, time.Now())
	dst := putOpsFile(t, f, "b", []byte("old"), time.Now())
	oldParts, err := f.s.ix().Parts(ctx, dst.(*Object).ID())
	require.NoError(t, err)
	before := fake.callCount(mSendMessage)
	require.NotNil(t, f.Features().Move)

	moved, err := f.Move(ctx, src, "b")
	require.NoError(t, err)
	require.Equal(t, before+1, fake.callCount(mSendMessage))
	require.Equal(t, src.(*Object).ID(), moved.(*Object).ID())
	require.Equal(t, "b", moved.Remote())
	require.Equal(t, data, readOpsFile(t, moved))
	require.NotContains(t, fake.liveIDs(), oldParts[0].MsgID)
	_, err = f.NewObject(ctx, "a")
	require.ErrorIs(t, err, fs.ErrorObjectNotFound)
}

func TestDirMove(t *testing.T) {
	f, fake := newOpsFs(t)
	ctx := t.Context()
	data := []byte("contents")
	putOpsFile(t, f, "a/sub/file", data, time.Now())
	require.NoError(t, f.Mkdir(ctx, "parent/existing"))
	before := fake.callCount(mSendMessage)
	require.NotNil(t, f.Features().DirMove)
	require.ErrorIs(t, f.DirMove(ctx, f, "a", "parent/existing"), fs.ErrorDirExists)
	require.ErrorIs(t, f.DirMove(ctx, f, "a", "a/sub/cycle"), fs.ErrorCantDirMove)
	require.NoError(t, f.DirMove(ctx, f, "a", "parent/moved"))
	require.Equal(t, before+1, fake.callCount(mSendMessage))
	_, err := f.List(ctx, "a")
	require.ErrorIs(t, err, fs.ErrorDirNotFound)
	obj, err := f.NewObject(ctx, "parent/moved/sub/file")
	require.NoError(t, err)
	require.Equal(t, data, readOpsFile(t, obj))
	require.NoError(t, f.DirMove(ctx, f, "parent/moved", "new/parent/moved"))
	_, err = f.NewObject(ctx, "new/parent/moved/sub/file")
	require.NoError(t, err)
}

type cancelMoveReply struct {
	*fakeTG
	cancel context.CancelFunc
}

func (a *cancelMoveReply) SendMessage(ctx context.Context, req *tg.MessagesSendMessageRequest) (tg.UpdatesClass, error) {
	reply, err := a.fakeTG.SendMessage(ctx, req)
	rec, decodeErr := record.Decode(req.Message)
	if err == nil && decodeErr == nil && rec.K == record.KindMove && a.cancel != nil {
		a.cancel()
		return nil, ctx.Err()
	}
	return reply, err
}

func TestCanceledDirMoveDoesNotReplay(t *testing.T) {
	ctx := t.Context()
	fake := newFakeTG(t)
	postStoreGenesis(t, fake)
	api := &cancelMoveReply{fakeTG: fake}
	opt := storeOptions(t)
	f := testFs(t, &opt, api, "")
	require.NoError(t, f.Mkdir(ctx, "first/sub"))
	require.NoError(t, f.Mkdir(ctx, "second/sub"))

	moveCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	api.cancel = cancel
	require.ErrorIs(t, f.DirMove(moveCtx, f, "first", "target"), context.Canceled)
	api.cancel = nil
	require.NoError(t, f.DirMove(ctx, f, "second", "target"))

	rebuiltOpt := storeOptions(t)
	rebuilt := testStore(ctx, t, &rebuiltOpt, fake)
	_, err := rebuilt.catchUp(ctx, 0)
	require.NoError(t, err)
	require.Equal(t, opsTree(t, f.s.ix()), opsTree(t, rebuilt.ix()))
}

func TestPurgeDeletesEverything(t *testing.T) {
	f, fake := newOpsFs(t)
	ctx := t.Context()
	for i := range 5 {
		obj := putOpsFile(t, f, fmt.Sprintf("dir/sub%d/file%d", i%2, i), uploadTestData(5000), time.Now())
		require.NoError(t, obj.SetModTime(ctx, time.Unix(1700000000, int64(i))))
	}
	keep := putOpsFile(t, f, "keep", nil, time.Now())
	require.NotNil(t, f.Features().Purge)
	require.NoError(t, f.Purge(ctx, "dir"))
	_, err := f.List(ctx, "dir")
	require.ErrorIs(t, err, fs.ErrorDirNotFound)
	require.Len(t, fake.messages(), 2) // genesis and keep
	pending, err := f.s.ix().PendingDeletes(ctx, 100)
	require.NoError(t, err)
	require.Empty(t, pending)
	_, err = f.NewObject(ctx, keep.Remote())
	require.NoError(t, err)
	require.NoError(t, f.Purge(ctx, ""))
	entries, err := f.List(ctx, "")
	require.NoError(t, err)
	require.Empty(t, entries)
	require.Len(t, fake.messages(), 1)
}

func TestPurgeRetriesQueuedDeletes(t *testing.T) {
	f, fake := newOpsFs(t)
	ctx := t.Context()
	putOpsFile(t, f, "dir/file", []byte("contents"), time.Now())
	fake.failNext[mDeleteMessages] = []error{tgErr(400, "CHAT_ADMIN_REQUIRED", 0)}
	require.Error(t, f.Purge(ctx, "dir"))
	_, err := f.List(ctx, "dir")
	require.ErrorIs(t, err, fs.ErrorDirNotFound)
	require.Len(t, fake.messages(), 3)

	require.Equal(t, fs.ErrorDirNotFound, f.Purge(ctx, "dir"))
	require.Len(t, fake.messages(), 1)
	pending, err := f.s.ix().PendingDeletes(ctx, 100)
	require.NoError(t, err)
	require.Empty(t, pending)
}

type opsPausedReader struct {
	io.Reader
	started chan struct{}
	resume  chan struct{}
}

func (r *opsPausedReader) Read(p []byte) (int, error) {
	if r.started != nil {
		close(r.started)
		<-r.resume
		r.started = nil
	}
	return r.Reader.Read(p)
}

func TestUploadDoesNotDisplaceDirMove(t *testing.T) {
	f, fake := newOpsFs(t)
	ctx := t.Context()
	require.NoError(t, f.Mkdir(ctx, "dir"))
	data := []byte("contents")
	started, resume := make(chan struct{}), make(chan struct{})
	reader := &opsPausedReader{Reader: bytes.NewReader(data), started: started, resume: resume}
	done := runUpload(t, func() (fs.Object, error) {
		return f.Put(ctx, reader, uploadSrc("target", int64(len(data)), time.Now()))
	})
	func() {
		defer close(resume)
		select {
		case <-started:
		case <-time.After(5 * time.Second):
			t.Fatal("upload did not reach the reader")
		}
		require.NoError(t, f.DirMove(ctx, f, "dir", "target"))
	}()
	select {
	case err := <-done:
		require.ErrorIs(t, err, fs.ErrorIsDir)
	case <-time.After(5 * time.Second):
		t.Fatal("upload did not finish")
	}
	_, err := f.List(ctx, "target")
	require.NoError(t, err)
	require.Len(t, fake.messages(), 3) // genesis, directory and move
}

func TestSetModTimeSurvivesRebuild(t *testing.T) {
	f, fake := newOpsFs(t)
	ctx := t.Context()
	obj := putOpsFile(t, f, "file", nil, time.Now())
	want := time.Unix(1700000000, 987654321)
	require.NoError(t, obj.SetModTime(ctx, want))
	require.Equal(t, want, obj.ModTime(ctx))
	opt := storeOptions(t)
	rebuilt := testStore(ctx, t, &opt, fake)
	_, err := rebuilt.catchUp(ctx, 0)
	require.NoError(t, err)
	entry, err := rebuilt.ix().Lookup(ctx, "file")
	require.NoError(t, err)
	require.Equal(t, want.UnixNano(), entry.ModTime)
	require.NoError(t, obj.Remove(ctx))
	require.Len(t, fake.messages(), 1)
}

func TestSetModTimeConcurrentReaders(t *testing.T) {
	f, _ := newOpsFs(t)
	ctx := t.Context()
	obj := putOpsFile(t, f, "file", nil, time.Now())
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			default:
				_ = obj.ModTime(ctx)
			}
		}
	}()
	defer func() {
		close(stop)
		<-done
	}()
	for i := range 3 {
		require.NoError(t, obj.SetModTime(ctx, time.Unix(1700000000, int64(i))))
	}
}

func opsTree(t *testing.T, ix *index.Index) map[string]index.Entry {
	t.Helper()
	tree := make(map[string]index.Entry)
	require.NoError(t, ix.Walk(t.Context(), record.RootID, func(rel string, entry index.Entry) error {
		tree[rel] = entry
		return nil
	}))
	return tree
}

func runRandomOps(t *testing.T, f *Fs) {
	t.Helper()
	ctx := t.Context()
	rng := rand.New(rand.NewPCG(10, 12))
	operations := rng.Perm(200)
	for _, i := range operations {
		// Isolate each group so each action has valid inputs, while shuffling
		// the action order and exercising a mix of empty and multipart files.
		base := fmt.Sprintf("group-%d", i/10)
		src := path.Join(base, fmt.Sprintf("file-%d", i))
		dst := src + "-dst"
		modTime := time.Unix(1700000000, int64(i))
		data := uploadTestData(int64(rng.IntN(10_000)))
		switch i % 10 {
		case 0, 1:
			putOpsFile(t, f, src, data, modTime)
		case 2:
			obj := putOpsFile(t, f, src, data, modTime)
			require.NoError(t, obj.Update(ctx, bytes.NewReader(data), uploadSrc(src, int64(len(data)), modTime.Add(time.Second))))
		case 3:
			obj := putOpsFile(t, f, src, data, modTime)
			putOpsFile(t, f, dst, nil, modTime)
			_, err := f.Move(ctx, obj, dst)
			require.NoError(t, err)
		case 4:
			putOpsFile(t, f, src+"/child/file", data, modTime)
			require.NoError(t, f.DirMove(ctx, f, src+"/child", dst+"/nested"))
			require.NoError(t, f.Rmdir(ctx, src))
		case 5:
			obj := putOpsFile(t, f, src, data, modTime)
			_, err := f.Copy(ctx, obj, dst)
			require.NoError(t, err)
			require.NoError(t, obj.Remove(ctx))
		case 6:
			obj := putOpsFile(t, f, src, data, modTime)
			require.NoError(t, obj.Remove(ctx))
		case 7:
			require.NoError(t, f.Mkdir(ctx, src+"/nested"))
		case 8:
			require.NoError(t, f.Mkdir(ctx, src))
			require.NoError(t, f.Rmdir(ctx, src))
		case 9:
			obj := putOpsFile(t, f, src, data, modTime)
			require.NoError(t, obj.SetModTime(ctx, modTime.Add(time.Second)))
		}
	}
}

func TestRebuildEqualsLive(t *testing.T) {
	f, fake := newOpsFs(t)
	runRandomOps(t, f)
	opt := storeOptions(t)
	rebuilt := testStore(t.Context(), t, &opt, fake)
	_, err := rebuilt.catchUp(t.Context(), 0)
	require.NoError(t, err)
	require.Equal(t, opsTree(t, f.s.ix()), opsTree(t, rebuilt.ix()))
}

func TestRebuildDirMovedOutOfDeletedParent(t *testing.T) {
	f, fake := newOpsFs(t)
	ctx := t.Context()
	require.NoError(t, f.Mkdir(ctx, "temporary/dir"))
	putOpsFile(t, f, "temporary/dir/sub/file", []byte("contents"), time.Now())
	require.NoError(t, f.DirMove(ctx, f, "temporary/dir", "permanent"))
	require.NoError(t, f.Rmdir(ctx, "temporary"))

	opt := storeOptions(t)
	rebuilt := testStore(ctx, t, &opt, fake)
	_, err := rebuilt.catchUp(ctx, 0)
	require.NoError(t, err)
	require.Equal(t, opsTree(t, f.s.ix()), opsTree(t, rebuilt.ix()))
}
