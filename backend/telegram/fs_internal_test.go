package telegram

import (
	"context"
	"crypto/md5"
	"crypto/sha1"
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/gotd/td/tg"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config/configmap"
	"github.com/rclone/rclone/fs/hash"
	"github.com/rclone/rclone/lib/encoder"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/WunderWungiel/rclone-telegram/backend/telegram/index"
	"github.com/WunderWungiel/rclone-telegram/backend/telegram/record"
)

func postFsDir(t *testing.T, fake *fakeTG, parent, name string) string {
	t.Helper()
	rec := storeDir(name)
	rec.Parent = parent
	text, err := record.Encode(rec)
	require.NoError(t, err)
	postStoreText(t, fake, text)
	return rec.ID
}

func postFsFile(t *testing.T, fake *fakeTG, parent, name string, size int) record.Record {
	t.Helper()
	data := make([]byte, size)
	rec := record.Record{
		K: record.KindPart, ID: record.NewID(), Count: 1, Parent: parent, Name: name,
		PartSize: int64(size), Size: int64(size), ModTime: time.Now().UnixNano(),
		MD5: fmt.Sprintf("%x", md5.Sum(data)), SHA1: fmt.Sprintf("%x", sha1.Sum(data)),
	}
	text, err := record.Encode(rec)
	require.NoError(t, err)
	id := int64(fake.lastID + 1)
	require.NoError(t, fake.SaveFilePart(t.Context(), &tg.UploadSaveFilePartRequest{FileID: id, Bytes: data}))
	_, err = fake.SendMedia(t.Context(), &tg.MessagesSendMediaRequest{
		RandomID: id, Message: text,
		Media: &tg.InputMediaUploadedDocument{File: &tg.InputFile{ID: id, Parts: 1, Name: "part"}},
	})
	require.NoError(t, err)
	return rec
}

func testFs(t *testing.T, opt *Options, api tgAPI, root string) *Fs {
	t.Helper()
	s := testStore(t.Context(), t, opt, api)
	f, err := newFsWith(t.Context(), "test", root, opt, s)
	require.NoError(t, err)
	return f
}

func TestNewFsFreshIndexCatchesUpBeforeList(t *testing.T) {
	ctx := t.Context()
	opt := storeOptions(t)
	fake := newFakeTG(t)
	postStoreGenesis(t, fake)
	dirID := postFsDir(t, fake, record.RootID, "data")
	rec := postFsFile(t, fake, dirID, "ab", 2)

	original := newAPI
	t.Cleanup(func() { newAPI = original })
	newAPI = func(context.Context, string, *Options, configmap.Mapper) (tgAPI, error) {
		return fake, nil
	}
	m := configmap.Simple{"channel_id": strconv.FormatInt(opt.ChannelID, 10), "db_path": opt.DBPath}
	f, err := NewFs(ctx, "test", "", m)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, f.(*Fs).s.close()) })
	require.Positive(t, fake.calls[mGetHistory])
	calls := fake.calls[mGetHistory]
	entries, err := f.List(ctx, "data")
	require.NoError(t, err)
	require.Len(t, entries, 1)
	require.Equal(t, "data/ab", entries[0].Remote())
	require.Equal(t, rec.ID, entries[0].(*Object).ID())
	require.Equal(t, calls, fake.calls[mGetHistory])

	_, err = NewFs(ctx, "test", "data", m)
	require.NoError(t, err)
	require.Equal(t, calls, fake.calls[mGetHistory])
}

func TestNewFsRootIsFile(t *testing.T) {
	opt := storeOptions(t)
	fake := newFakeTG(t)
	postStoreGenesis(t, fake)
	dirID := postFsDir(t, fake, record.RootID, "dir")
	postFsFile(t, fake, dirID, "file", 1)
	s := testStore(t.Context(), t, &opt, fake)
	f, err := newFsWith(t.Context(), "test", "dir/file", &opt, s)
	require.ErrorIs(t, err, fs.ErrorIsFile)
	require.Equal(t, "dir", f.Root())
}

func TestListAndListR(t *testing.T) {
	ctx := t.Context()
	opt := storeOptions(t)
	opt.Enc = defaultEncoding | encoder.EncodeColon
	fake := newFakeTG(t)
	postStoreGenesis(t, fake)
	a := postFsDir(t, fake, record.RootID, opt.Enc.FromStandardName("a:a"))
	b := postFsDir(t, fake, a, "b")
	postFsFile(t, fake, b, opt.Enc.FromStandardName("c:c"), 3)
	postFsFile(t, fake, record.RootID, "other", 1)
	f := testFs(t, &opt, fake, "")

	entries, err := f.List(ctx, "a:a")
	require.NoError(t, err)
	require.Len(t, entries, 1)
	dir, ok := entries[0].(*fs.Dir)
	require.True(t, ok)
	require.Equal(t, "a:a/b", dir.Remote())
	require.Equal(t, b, dir.ID())

	var paths []string
	require.NoError(t, f.ListR(ctx, "", func(entries fs.DirEntries) error {
		for _, entry := range entries {
			paths = append(paths, entry.Remote())
		}
		return nil
	}))
	require.ElementsMatch(t, []string{"a:a", "a:a/b", "a:a/b/c:c", "other"}, paths)

	obj, err := f.NewObject(ctx, "a:a/b/c:c")
	require.NoError(t, err)
	require.Equal(t, int64(3), obj.Size())
	_, err = f.NewObject(ctx, "a:a")
	require.ErrorIs(t, err, fs.ErrorIsDir)
	_, err = f.NewObject(ctx, "missing")
	require.ErrorIs(t, err, fs.ErrorObjectNotFound)
	_, err = f.List(ctx, "missing")
	require.ErrorIs(t, err, fs.ErrorDirNotFound)
	require.ErrorIs(t, f.ListR(ctx, "missing", func(fs.DirEntries) error {
		t.Fatal("callback called for a missing directory")
		return nil
	}), fs.ErrorDirNotFound)
}

func TestMkdirNestedIdempotent(t *testing.T) {
	ctx := t.Context()
	opt := storeOptions(t)
	fake := newFakeTG(t)
	postStoreGenesis(t, fake)
	f := testFs(t, &opt, fake, "")
	before := fake.calls[mSendMessage]
	require.NoError(t, f.Mkdir(ctx, "a/b/c"))
	require.Equal(t, before+3, fake.calls[mSendMessage])
	require.NoError(t, f.Mkdir(ctx, "a/b/c"))
	require.Equal(t, before+3, fake.calls[mSendMessage])

	other, err := newFsWith(ctx, "test", "x", &opt, f.s)
	require.NoError(t, err)
	var g errgroup.Group
	for i := range 8 {
		g.Go(func() error {
			if i%2 == 0 {
				return f.Mkdir(ctx, "x/y")
			}
			return other.Mkdir(ctx, "y")
		})
	}
	require.NoError(t, g.Wait())
	require.Equal(t, before+5, fake.calls[mSendMessage])
}

func TestRmdirRules(t *testing.T) {
	ctx := t.Context()
	opt := storeOptions(t)
	fake := newFakeTG(t)
	postStoreGenesis(t, fake)
	a := postFsDir(t, fake, record.RootID, "a")
	postFsDir(t, fake, a, "b")
	bMsg := fake.lastID
	f := testFs(t, &opt, fake, "")

	require.Error(t, f.Rmdir(ctx, ""))
	require.ErrorIs(t, f.Rmdir(ctx, "missing"), fs.ErrorDirNotFound)
	require.ErrorIs(t, f.Rmdir(ctx, "a"), fs.ErrorDirectoryNotEmpty)
	require.Contains(t, fake.msgs, bMsg)
	require.NoError(t, f.Rmdir(ctx, "a/b"))
	require.NotContains(t, fake.msgs, bMsg)
	_, err := f.List(ctx, "a/b")
	require.ErrorIs(t, err, fs.ErrorDirNotFound)
}

func TestAboutFromIndex(t *testing.T) {
	opt := storeOptions(t)
	fake := newFakeTG(t)
	postStoreGenesis(t, fake)
	for _, name := range []string{"a", "b", "c"} {
		postFsFile(t, fake, record.RootID, name, 100)
	}
	f := testFs(t, &opt, fake, "")
	usage, err := f.About(t.Context())
	require.NoError(t, err)
	require.Equal(t, fs.NewUsageValue(int64(300)), usage.Used)
	require.Equal(t, fs.NewUsageValue(int64(3)), usage.Objects)
	require.Nil(t, usage.Total)
	require.Nil(t, usage.Free)
}

func TestHashHonoursType(t *testing.T) {
	ctx := t.Context()
	opt := storeOptions(t)
	fake := newFakeTG(t)
	postStoreGenesis(t, fake)
	rec := postFsFile(t, fake, record.RootID, "file", 1)
	f := testFs(t, &opt, fake, "")
	o, err := f.NewObject(ctx, "file")
	require.NoError(t, err)

	md5sum, err := o.Hash(ctx, hash.MD5)
	require.NoError(t, err)
	require.Equal(t, rec.MD5, md5sum)
	sha1sum, err := o.Hash(ctx, hash.SHA1)
	require.NoError(t, err)
	require.Equal(t, rec.SHA1, sha1sum)
	_, err = o.Hash(ctx, hash.SHA256)
	require.ErrorIs(t, err, hash.ErrUnsupported)
	require.Equal(t, rec.ModTime, o.ModTime(ctx).UnixNano())
}

func TestModTimeUnsetIsZero(t *testing.T) {
	o := &Object{}
	o.entry.Store(&index.Entry{})
	require.True(t, o.ModTime(t.Context()).IsZero())
}

func TestFsShutdownFlushesSharedStore(t *testing.T) {
	ctx := t.Context()
	opt := storeOptions(t)
	fake := newFakeTG(t)
	postStoreGenesis(t, fake)
	f := testFs(t, &opt, fake, "")
	require.NoError(t, f.Mkdir(ctx, "a"))
	checkpoint, err := f.s.ix().Checkpoint(ctx)
	require.NoError(t, err)
	require.Less(t, checkpoint, fake.lastID)

	require.NoError(t, f.Shutdown(ctx))
	checkpoint, err = f.s.ix().Checkpoint(ctx)
	require.NoError(t, err)
	require.Equal(t, fake.lastID, checkpoint)
	_, err = f.List(ctx, "a")
	require.NoError(t, err)
}
