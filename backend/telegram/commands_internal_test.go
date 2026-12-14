package telegram

import (
	"crypto/md5"
	"crypto/sha1"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/gotd/td/tg"
	"github.com/rclone/rclone/fs"
	"github.com/stretchr/testify/require"

	"github.com/WunderWungiel/rclone-telegram/backend/telegram/index"
	"github.com/WunderWungiel/rclone-telegram/backend/telegram/record"
)

func TestRebuildCommand(t *testing.T) {
	ctx := t.Context()
	f, fake := newOpsFs(t)
	runRandomOps(t, f)
	before := opsTree(t, f.s.ix())

	out, err := f.Command(ctx, "rebuild", nil, nil)
	require.NoError(t, err)
	stats, ok := out.(map[string]int)
	require.True(t, ok, "rebuild returns a map of counts: %T", out)
	require.Positive(t, stats["files"])
	require.NotContains(t, stats, "error")

	require.Equal(t, before, opsTree(t, f.s.ix()))
	matches, err := filepath.Glob(f.s.dbPath + ".pre-rebuild-*")
	require.NoError(t, err)
	require.Len(t, matches, 1)

	old, err := index.Open(matches[0], fakeChannelID)
	require.NoError(t, err)
	defer func() { require.NoError(t, old.Close()) }()
	require.NotEmpty(t, opsTree(t, old))
	require.Positive(t, fake.callCount(mGetHistory))
}

func TestRebuildFlushesPendingDeletes(t *testing.T) {
	ctx, ci := fs.AddConfig(t.Context())
	ci.LowLevelRetries = 1
	opt := storeOptions(t)
	fake := newFakeTG(t)
	postStoreGenesis(t, fake)
	s := testStore(ctx, t, &opt, fake)
	f, err := newFsWith(ctx, "test", "", &opt, s)
	require.NoError(t, err)

	obj := putOpsFile(t, f, "gone", []byte("gone"), time.Now())
	parts, err := s.ix().Parts(ctx, obj.(*Object).ID())
	require.NoError(t, err)
	require.Len(t, parts, 1)
	msgID := parts[0].MsgID

	fake.failNext[mDeleteMessages] = []error{errFakeTransport}
	require.Error(t, obj.Remove(ctx))
	pending, err := s.ix().PendingDeletes(ctx, 100)
	require.NoError(t, err)
	require.Contains(t, pending, msgID)
	require.Contains(t, fake.msgs, msgID)

	_, err = f.Command(ctx, "rebuild", nil, nil)
	require.NoError(t, err)
	require.NotContains(t, fake.msgs, msgID)
	_, err = f.NewObject(ctx, "gone")
	require.ErrorIs(t, err, fs.ErrorObjectNotFound)
	pending, err = s.ix().PendingDeletes(ctx, 100)
	require.NoError(t, err)
	require.Empty(t, pending)
}

func TestRebuildConcurrentReadersNoRace(t *testing.T) {
	ctx := t.Context()
	f, _ := newOpsFs(t)
	runRandomOps(t, f)
	before := opsTree(t, f.s.ix())

	stop := make(chan struct{})
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				// A read that lands inside the swap window may fail
				// cleanly; it must not race the swap itself.
				_, _ = f.List(ctx, "")
			}
		}()
	}

	out, err := f.Command(ctx, "rebuild", nil, nil)
	close(stop)
	wg.Wait()

	require.NoError(t, err)
	stats, ok := out.(map[string]int)
	require.True(t, ok, "rebuild returns a map of counts: %T", out)
	require.Positive(t, stats["files"])
	require.Equal(t, before, opsTree(t, f.s.ix()))
}

// postCommandsPart posts one part record with its document and returns the
// message id.
func postCommandsPart(t *testing.T, fake *fakeTG, rec record.Record, data []byte) int {
	t.Helper()
	text, err := record.Encode(rec)
	require.NoError(t, err)
	id := int64(fake.lastID + 1)
	require.NoError(t, fake.SaveFilePart(t.Context(), &tg.UploadSaveFilePartRequest{FileID: id, Bytes: data}))
	_, err = fake.SendMedia(t.Context(), &tg.MessagesSendMediaRequest{
		RandomID: id, Message: text,
		Media: &tg.InputMediaUploadedDocument{File: &tg.InputFile{ID: id, Parts: 1, Name: "part"}},
	})
	require.NoError(t, err)
	return int(id)
}

func commandsFileRecord(parent, name string, data []byte) record.Record {
	return record.Record{
		K: record.KindPart, ID: record.NewID(), Index: 0, Count: 1, Offset: 0,
		PartSize: int64(len(data)), Parent: parent, Name: name, Size: int64(len(data)),
		ModTime: time.Now().UnixNano(),
		MD5:     fmt.Sprintf("%x", md5.Sum(data)),
		SHA1:    fmt.Sprintf("%x", sha1.Sum(data)),
	}
}

func fsckReportOf(t *testing.T, f *Fs, opt map[string]string) (fsckReport, error) {
	t.Helper()
	out, err := f.Command(t.Context(), "fsck", nil, opt)
	report, ok := out.(fsckReport)
	require.True(t, ok, "fsck returns an fsckReport: %T", out)
	return report, err
}

func TestFsckFindsAndFixes(t *testing.T) {
	ctx := t.Context()
	f, fake := newOpsFs(t)

	// A complete file whose parent directory does not exist: unbound.
	lostParent := record.NewID()
	lostMsg := postCommandsPart(t, fake, commandsFileRecord(lostParent, "lost", []byte("lost")), []byte("lost"))

	// A file with only its first of two parts: incomplete.
	incomplete := record.Record{K: record.KindPart, ID: record.NewID(), Index: 0, PartSize: 4}
	postCommandsPart(t, fake, incomplete, []byte("part"))

	// A complete file whose message is deleted from the channel behind the
	// index's back.
	missingRec := commandsFileRecord(record.RootID, "missing", []byte("gone"))
	missingMsg := postCommandsPart(t, fake, missingRec, []byte("gone"))

	_, err := f.s.catchUp(ctx, lostMsg)
	require.NoError(t, err)

	fake.mu.Lock()
	delete(fake.msgs, missingMsg)
	fake.mu.Unlock()

	report, err := fsckReportOf(t, f, map[string]string{"verify": ""})
	require.Error(t, err)
	require.Equal(t, "ok", report.Integrity)
	require.NotEmpty(t, report.Unbound)
	require.NotEmpty(t, report.Incomplete)
	require.Contains(t, report.Missing, missingMsg)
	require.Zero(t, report.Pending)
	require.Zero(t, report.Fixed)

	report, err = fsckReportOf(t, f, map[string]string{"verify": "", "fix": ""})
	require.Error(t, err)
	require.Positive(t, report.Fixed)

	report, err = fsckReportOf(t, f, map[string]string{"verify": ""})
	require.NoError(t, err)
	require.Equal(t, "ok", report.Integrity)
	require.Empty(t, report.Unbound)
	require.Empty(t, report.Incomplete)
	require.Empty(t, report.Missing)
	require.Zero(t, report.Pending)
}

func TestBackupDBCommand(t *testing.T) {
	ctx := t.Context()
	f, _ := newOpsFs(t)
	putOpsFile(t, f, "file", []byte("data"), time.Now())

	dst := filepath.Join(t.TempDir(), "copy.db")
	out, err := f.Command(ctx, "backup-db", []string{dst}, nil)
	require.NoError(t, err)
	require.NotNil(t, out)

	backup, err := index.Open(dst, fakeChannelID)
	require.NoError(t, err)
	defer func() { require.NoError(t, backup.Close()) }()
	entry, err := backup.Lookup(ctx, "file")
	require.NoError(t, err)
	require.Equal(t, int64(4), entry.Size)
}

func TestCommandNotFound(t *testing.T) {
	f, _ := newOpsFs(t)
	_, err := f.Command(t.Context(), "no-such-command", nil, nil)
	require.ErrorIs(t, err, fs.ErrorCommandNotFound)
}

func TestAutoBackupRotates(t *testing.T) {
	ctx := t.Context()
	fake := newFakeTG(t)
	postStoreGenesis(t, fake)
	opt := storeOptions(t)
	opt.DBBackupInterval = 0
	f := testFs(t, &opt, fake, "")

	require.NoError(t, f.Mkdir(ctx, "one"))
	f.s.waitBackups()
	require.FileExists(t, f.s.dbPath+".bak")

	require.NoError(t, f.Mkdir(ctx, "two"))
	f.s.waitBackups()
	for _, path := range []string{f.s.dbPath + ".bak", f.s.dbPath + ".bak.1"} {
		require.FileExists(t, path)
		backup, err := index.Open(path, fakeChannelID)
		require.NoError(t, err)
		_, err = backup.Lookup(ctx, "")
		require.NoError(t, err)
		require.NoError(t, backup.Close())
	}
}
