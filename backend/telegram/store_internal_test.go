package telegram

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/gotd/td/tg"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config/configmap"
	"github.com/rclone/rclone/fs/fserrors"
	"github.com/stretchr/testify/require"

	"github.com/WunderWungiel/rclone-telegram/backend/telegram/index"
	"github.com/WunderWungiel/rclone-telegram/backend/telegram/record"
)

func storeOptions(t *testing.T) Options {
	return Options{
		ChannelID:        fakeChannelID,
		DBPath:           filepath.Join(t.TempDir(), "telegram.db"),
		OrphanAge:        fs.Duration(24 * time.Hour),
		DBBackupInterval: fs.Duration(time.Hour),
	}
}

func testStore(ctx context.Context, t *testing.T, opt *Options, api tgAPI) *store {
	t.Helper()
	s, err := newStoreWith(ctx, "test", opt, api, opt.DBPath)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.close()) })
	return s
}

func postStoreText(t *testing.T, fake *fakeTG, text string) {
	t.Helper()
	_, err := fake.SendMessage(t.Context(), &tg.MessagesSendMessageRequest{
		RandomID: int64(fake.lastID + 1), Message: text,
	})
	require.NoError(t, err)
}

func postStoreGenesis(t *testing.T, fake *fakeTG) {
	t.Helper()
	text, err := record.Encode(record.Record{K: record.KindGenesis, Nonce: record.NewNonce()})
	require.NoError(t, err)
	postStoreText(t, fake, text)
}

func storeDir(name string) record.Record {
	return record.Record{
		K: record.KindDir, ID: record.NewID(), Parent: record.RootID, Name: name, Nonce: record.NewNonce(),
	}
}

func TestCheckpointRespectsInFlight(t *testing.T) {
	ctx := t.Context()
	opt := storeOptions(t)
	fake := newFakeTG(t)
	postStoreGenesis(t, fake)
	for range 3 {
		postStoreText(t, fake, "plain")
	}
	s := testStore(ctx, t, &opt, fake)
	require.NoError(t, s.open(ctx))

	m := s.begin()
	msg, err := s.send(ctx, m, storeDir("first"), nil)
	require.NoError(t, err)
	_, err = s.apply(ctx, msg)
	require.NoError(t, err)
	s.end(m)
	require.Equal(t, 5, s.checkpointValue())

	a := s.begin()
	b := s.begin()
	postStoreText(t, fake, "plain")
	msg, err = s.send(ctx, b, storeDir("later"), nil)
	require.NoError(t, err)
	require.Equal(t, 7, msg.ID)
	_, err = s.apply(ctx, msg)
	require.NoError(t, err)
	s.end(b)
	require.Equal(t, 5, s.checkpointValue())
	s.end(a)
	require.Equal(t, 7, s.checkpointValue())
}

func TestCrashBetweenSendAndApply(t *testing.T) {
	ctx := t.Context()
	opt := storeOptions(t)
	fake := newFakeTG(t)
	postStoreGenesis(t, fake)
	s, err := newStoreWith(ctx, "test", &opt, fake, opt.DBPath)
	require.NoError(t, err)
	require.NoError(t, s.open(ctx))

	dir := storeDir("dir")
	part := record.Record{K: record.KindPart, ID: record.NewID(), PartSize: 1}
	m := s.begin()
	_, err = s.send(ctx, m, dir, nil)
	require.NoError(t, err)
	_, err = s.send(ctx, m, part, storeMedia(t, fake))
	require.NoError(t, err)
	part.Index, part.Offset, part.Count, part.Size = 1, 1, 2, 2
	part.Parent, part.Name = dir.ID, "file"
	part.MD5 = "4124bc0a9335c27f086f24ba207a4912"
	part.SHA1 = "e0c9035898dd52fc65c41454cec9c4d2611bfb37"
	_, err = s.send(ctx, m, part, storeMedia(t, fake))
	require.NoError(t, err)
	_, err = s.ix().Lookup(ctx, "dir")
	require.ErrorIs(t, err, index.ErrNotFound)
	require.NoError(t, s.ix().Close()) // Simulate exit without store checkpointing.

	resumed := testStore(ctx, t, &opt, fake)
	require.NoError(t, resumed.open(ctx))
	entry, err := resumed.ix().Lookup(ctx, "dir/file")
	require.NoError(t, err)
	require.Equal(t, int64(2), entry.Size)
	checkpoint, err := resumed.ix().Checkpoint(ctx)
	require.NoError(t, err)
	require.Equal(t, 4, checkpoint)
	historyCalls := fake.calls[mGetHistory]
	again := testStore(ctx, t, &opt, fake)
	require.NoError(t, again.open(ctx))
	require.Equal(t, historyCalls+1, fake.calls[mGetHistory]) // An empty page ends the scan.
}

func TestCatchUpDeletesStaleIncomplete(t *testing.T) {
	ctx := t.Context()
	opt := storeOptions(t)
	fake := newFakeTG(t)
	postStoreGenesis(t, fake)
	s := testStore(ctx, t, &opt, fake)
	m := s.begin()
	fake.now = func() time.Time { return time.Now().Add(-48 * time.Hour) }
	stale, err := s.send(ctx, m, record.Record{K: record.KindPart, ID: record.NewID(), PartSize: 1}, storeMedia(t, fake))
	require.NoError(t, err)
	fake.now = func() time.Time { return time.Now().Add(-time.Hour) }
	fresh, err := s.send(ctx, m, record.Record{K: record.KindPart, ID: record.NewID(), PartSize: 1}, storeMedia(t, fake))
	require.NoError(t, err)
	s.end(m)
	require.NoError(t, s.open(ctx))
	require.NotContains(t, fake.msgs, stale.ID)
	require.Contains(t, fake.msgs, fresh.ID)
	pending, err := s.ix().PendingDeletes(ctx, 100)
	require.NoError(t, err)
	require.Empty(t, pending)
}

func TestCatchUpSkipsNonRecords(t *testing.T) {
	ctx := t.Context()
	opt := storeOptions(t)
	fake := newFakeTG(t)
	postStoreGenesis(t, fake)
	s := testStore(ctx, t, &opt, fake)
	require.NoError(t, s.open(ctx))
	postStoreText(t, fake, "plain text")
	stats, err := s.catchUp(ctx, 2)
	require.NoError(t, err)
	require.Equal(t, CatchUpStats{Messages: 1, NonRecords: 1}, stats)
}

func TestDeleteOrderIndexFirst(t *testing.T) {
	ctx, ci := fs.AddConfig(t.Context())
	ci.LowLevelRetries = 2
	opt := storeOptions(t)
	fake := newFakeTG(t)
	postStoreGenesis(t, fake)
	s := testStore(ctx, t, &opt, fake)
	require.NoError(t, s.open(ctx))
	dir := storeDir("dir")
	m := s.begin()
	msg, err := s.send(ctx, m, dir, nil)
	require.NoError(t, err)
	_, err = s.apply(ctx, msg)
	require.NoError(t, err)
	s.end(m)
	fake.failNext[mDeleteMessages] = []error{errFakeTransport, errFakeTransport}
	require.Error(t, s.removeEntities(ctx, dir.ID))
	_, err = s.ix().Lookup(ctx, "dir")
	require.ErrorIs(t, err, index.ErrNotFound)
	pending, err := s.ix().PendingDeletes(ctx, 100)
	require.NoError(t, err)
	require.Equal(t, []int{msg.ID}, pending)
	require.Contains(t, fake.msgs, msg.ID)

	require.NoError(t, s.open(ctx))
	pending, err = s.ix().PendingDeletes(ctx, 100)
	require.NoError(t, err)
	require.Empty(t, pending)
	require.NotContains(t, fake.msgs, msg.ID)
}

func TestOpenRejectsAutoDelete(t *testing.T) {
	opt := storeOptions(t)
	fake := newFakeTG(t)
	postStoreGenesis(t, fake)
	fake.info.TTLPeriod = 86400
	s := testStore(t.Context(), t, &opt, fake)
	err := s.open(t.Context())
	require.ErrorIs(t, err, ErrChannel)
	require.ErrorContains(t, err, "auto-delete is on")
	require.True(t, fserrors.IsFatalError(err))
}

func TestOpenRejectsNoGenesis(t *testing.T) {
	opt := storeOptions(t)
	fake := newFakeTG(t)
	postStoreText(t, fake, "plain text")
	s := testStore(t.Context(), t, &opt, fake)
	err := s.open(t.Context())
	require.ErrorIs(t, err, ErrChannel)
	require.True(t, fserrors.IsFatalError(err))
}

func TestStoreShared(t *testing.T) {
	opt := storeOptions(t)
	fake := newFakeTG(t)
	original := newAPI
	t.Cleanup(func() { newAPI = original })
	var calls int
	newAPI = func(context.Context, string, *Options, configmap.Mapper) (tgAPI, error) {
		calls++
		return fake, nil
	}
	first, err := getStore(t.Context(), "test", &opt, nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, first.close()) })
	second, err := getStore(t.Context(), "test", &opt, nil)
	require.NoError(t, err)
	require.Same(t, first, second)
	require.Equal(t, 1, calls)
}

func TestCheckpointKeepsUnappliedSendForReplay(t *testing.T) {
	ctx := t.Context()
	opt := storeOptions(t)
	fake := newFakeTG(t)
	postStoreGenesis(t, fake)
	s := testStore(ctx, t, &opt, fake)
	require.NoError(t, s.open(ctx))

	m := s.begin()
	_, err := s.send(ctx, m, storeDir("unapplied"), nil)
	require.NoError(t, err)
	s.end(m)
	m = s.begin()
	msg, err := s.send(ctx, m, storeDir("applied"), nil)
	require.NoError(t, err)
	_, err = s.apply(ctx, msg)
	require.NoError(t, err)
	s.end(m)
	require.NoError(t, s.close())

	reopened := testStore(ctx, t, &opt, fake)
	// Closing after startup fails must preserve the replay floor from disk.
	fake.info.TTLPeriod = 86400
	require.ErrorIs(t, reopened.open(ctx), ErrChannel)
	require.NoError(t, reopened.close())

	fake.info.TTLPeriod = 0
	reopened = testStore(ctx, t, &opt, fake)
	require.NoError(t, reopened.open(ctx))
	_, err = reopened.ix().Lookup(ctx, "unapplied")
	require.NoError(t, err)
	_, err = reopened.ix().Lookup(ctx, "applied")
	require.NoError(t, err)
}

func TestCatchUpPagesAcrossGaps(t *testing.T) {
	ctx := t.Context()
	opt := storeOptions(t)
	fake := newFakeTG(t)
	postStoreGenesis(t, fake)
	// More than one full live page, plus gaps that span the first page boundary.
	for range 250 {
		postStoreText(t, fake, "plain")
	}
	for i := 3; i <= 249; i += 3 {
		delete(fake.msgs, i)
	}
	s := testStore(ctx, t, &opt, fake)
	stats, err := s.catchUp(ctx, 0)
	require.NoError(t, err)
	require.Equal(t, CatchUpStats{Messages: 168, Applied: 1, NonRecords: 167}, stats)
}

func TestRemoveEntitiesRetriesQueuedDeletion(t *testing.T) {
	ctx, ci := fs.AddConfig(t.Context())
	ci.LowLevelRetries = 1
	opt := storeOptions(t)
	fake := newFakeTG(t)
	postStoreGenesis(t, fake)
	s := testStore(ctx, t, &opt, fake)
	require.NoError(t, s.open(ctx))

	dir := storeDir("dir")
	m := s.begin()
	msg, err := s.send(ctx, m, dir, nil)
	require.NoError(t, err)
	_, err = s.apply(ctx, msg)
	require.NoError(t, err)
	s.end(m)

	fake.failNext[mDeleteMessages] = []error{errFakeTransport}
	require.Error(t, s.removeEntities(ctx, dir.ID))
	require.NoError(t, s.removeEntities(ctx, dir.ID))
	require.NotContains(t, fake.msgs, msg.ID)
	pending, err := s.ix().PendingDeletes(ctx, 100)
	require.NoError(t, err)
	require.Empty(t, pending)
}
