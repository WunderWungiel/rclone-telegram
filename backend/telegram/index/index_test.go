package index

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"testing"

	"github.com/WunderWungiel/rclone-telegram/backend/telegram/record"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestOpenFresh(t *testing.T) {
	ix := openTest(t)
	ctx := context.Background()
	root, err := ix.Lookup(ctx, "")
	require.NoError(t, err)
	assert.Equal(t, Entry{ID: record.RootID, Kind: "d"}, root)
	ch, err := ix.Children(ctx, record.RootID)
	require.NoError(t, err)
	assert.Empty(t, ch)
	v, err := ix.GetMeta(ctx, "schema_version")
	require.NoError(t, err)
	assert.Equal(t, "1", v)
	_, err = ix.GetMeta(ctx, "synced_at")
	assert.ErrorIs(t, err, ErrNotFound)
	n, err := ix.MaxApplied(ctx)
	require.NoError(t, err)
	assert.Equal(t, 0, n)
	n, err = ix.Checkpoint(ctx)
	require.NoError(t, err)
	assert.Equal(t, 0, n)
	require.NoError(t, ix.IntegrityCheck(ctx))
}

func TestOpenOddPath(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "a?b#c%20d e")
	require.NoError(t, os.Mkdir(dir, 0o700))
	path := filepath.Join(dir, "index?x=1#y.db")
	ix, err := Open(path, 42)
	require.NoError(t, err)
	apply(t, ix, singleFile(1, record.NewID(), record.RootID, "x"))
	require.NoError(t, ix.Close())
	_, err = os.Stat(path)
	require.NoError(t, err, "database not created at the exact path")
	ix, err = Open(path, 42)
	require.NoError(t, err)
	defer func() { _ = ix.Close() }()
	_, err = ix.Lookup(context.Background(), "x")
	require.NoError(t, err)
	// The pragmas from the DSN still apply.
	var mode string
	require.NoError(t, ix.db.QueryRow(`PRAGMA journal_mode`).Scan(&mode))
	assert.Equal(t, "wal", mode)
}

func TestWrongChannel(t *testing.T) {
	path := filepath.Join(t.TempDir(), "index.db")
	ix, err := Open(path, 1)
	require.NoError(t, err)
	require.NoError(t, ix.Close())
	_, err = Open(path, 2)
	assert.ErrorIs(t, err, ErrWrongChannel)
	ix, err = Open(path, 1)
	require.NoError(t, err)
	require.NoError(t, ix.Close())
}

func TestRemoveQueuesAllMsgs(t *testing.T) {
	ix := openTest(t)
	ctx := context.Background()
	f := record.NewID()
	apply(t, ix,
		msg(1, partRec(f, 0, 0, 10)),
		msg(2, lastRec(f, 1, 10, 10, record.RootID, "a")),
		msg(3, mvRec(f, record.RootID, "b")),
		msg(4, mtRec(f, 5)),
		singleFile(5, record.NewID(), record.RootID, "other"),
	)
	require.NoError(t, ix.RemoveEntity(ctx, f))
	pend, err := ix.PendingDeletes(ctx, 100)
	require.NoError(t, err)
	assert.Equal(t, []int{1, 2, 3, 4}, pend)
	_, err = ix.Lookup(ctx, "b")
	assert.ErrorIs(t, err, ErrNotFound)
	parts, err := ix.Parts(ctx, f)
	require.NoError(t, err)
	assert.Empty(t, parts)
	assert.ErrorIs(t, ix.RemoveEntity(ctx, f), ErrNotFound)

	pend, err = ix.PendingDeletes(ctx, 2)
	require.NoError(t, err)
	assert.Equal(t, []int{1, 2}, pend)
	require.NoError(t, ix.AckDeleted(ctx, []int{1, 2, 3, 4}))
	pend, err = ix.PendingDeletes(ctx, 100)
	require.NoError(t, err)
	assert.Empty(t, pend)
	_, err = ix.Lookup(ctx, "other")
	require.NoError(t, err)
}

func TestRemoveSubtree(t *testing.T) {
	ix := openTest(t)
	ctx := context.Background()
	d, sub, f1, f2, keep := record.NewID(), record.NewID(), record.NewID(), record.NewID(), record.NewID()
	apply(t, ix,
		msg(1, dirRec(d, record.RootID, "d")),
		msg(2, dirRec(sub, d, "sub")),
		singleFile(3, f1, d, "f1"),
		msg(4, partRec(f2, 0, 0, 10)),
		msg(5, lastRec(f2, 1, 10, 1, sub, "f2")),
		msg(6, mvRec(sub, d, "sub2")),
		singleFile(7, keep, record.RootID, "keep"),
	)
	var walked []string
	require.NoError(t, ix.Walk(ctx, record.RootID, func(rel string, e Entry) error {
		walked = append(walked, rel)
		return nil
	}))
	assert.Equal(t, []string{"d", "d/f1", "d/sub2", "d/sub2/f2", "keep"}, walked)

	require.NoError(t, ix.RemoveSubtree(ctx, d))
	pend, err := ix.PendingDeletes(ctx, 100)
	require.NoError(t, err)
	assert.Equal(t, []int{1, 2, 3, 4, 5, 6}, pend)
	ch, err := ix.Children(ctx, record.RootID)
	require.NoError(t, err)
	assert.Equal(t, []string{keep}, entryIDs(ch))
	for id := 1; id <= 6; id++ {
		_, err := ix.OwnerOf(ctx, id)
		assert.ErrorIs(t, err, ErrNotFound, "msg %d", id)
	}
	_, err = ix.Lookup(ctx, "keep")
	require.NoError(t, err)

	// Root's own row survives.
	require.NoError(t, ix.RemoveSubtree(ctx, record.RootID))
	_, err = ix.Lookup(ctx, "")
	require.NoError(t, err)
	ch, err = ix.Children(ctx, record.RootID)
	require.NoError(t, err)
	assert.Empty(t, ch)
}

func TestRmdirNotEmpty(t *testing.T) {
	ix := openTest(t)
	ctx := context.Background()
	d, f := record.NewID(), record.NewID()
	apply(t, ix, msg(1, dirRec(d, record.RootID, "d")), singleFile(2, f, d, "f"))
	assert.ErrorIs(t, ix.RemoveEntity(ctx, d), ErrNotEmpty)
	require.NoError(t, ix.RemoveEntity(ctx, f))
	require.NoError(t, ix.RemoveEntity(ctx, d))
	_, err := ix.Lookup(ctx, "d")
	assert.ErrorIs(t, err, ErrNotFound)
}

func TestIncompleteOlderThan(t *testing.T) {
	ix := openTest(t)
	ctx := context.Background()
	old, fresh, done := record.NewID(), record.NewID(), record.NewID()
	m := msg(1, partRec(old, 0, 0, 10))
	m.Date = 100
	m2 := msg(2, partRec(old, 1, 10, 10))
	m2.Date = 200
	m3 := msg(3, partRec(fresh, 0, 0, 10))
	m3.Date = 500
	m4 := singleFile(4, done, record.RootID, "done")
	m4.Date = 50
	apply(t, ix, m, m2, m3, m4)

	inc, err := ix.Incomplete(ctx, 300)
	require.NoError(t, err)
	assert.Equal(t, []string{old}, inc)
	inc, err = ix.Incomplete(ctx, 200) // newest part of old is 200, not < 200
	require.NoError(t, err)
	assert.Empty(t, inc)
	inc, err = ix.Incomplete(ctx, 1000)
	require.NoError(t, err)
	sort.Strings(inc)
	want := []string{old, fresh}
	sort.Strings(want)
	assert.Equal(t, want, inc)
}

func TestBackupRestores(t *testing.T) {
	ix := openTest(t)
	ctx := context.Background()
	d, f := record.NewID(), record.NewID()
	apply(t, ix, msg(1, dirRec(d, record.RootID, "d")), singleFile(2, f, d, "f"))
	dst := filepath.Join(t.TempDir(), "backup.db")
	require.NoError(t, ix.Backup(ctx, dst))
	require.NoError(t, ix.Backup(ctx, dst)) // overwrites

	bk, err := Open(dst, 42)
	require.NoError(t, err)
	defer func() { _ = bk.Close() }()
	e, err := bk.Lookup(ctx, "d/f")
	require.NoError(t, err)
	orig, err := ix.Lookup(ctx, "d/f")
	require.NoError(t, err)
	assert.Equal(t, orig, e)
	require.NoError(t, bk.IntegrityCheck(ctx))
}

func TestBookkeeping(t *testing.T) {
	ix := openTest(t)
	ctx := context.Background()
	f := record.NewID()
	apply(t, ix, singleFile(7, f, record.RootID, "x"), msg(3, mtRec(f, 1)))
	n, err := ix.MaxApplied(ctx)
	require.NoError(t, err)
	assert.Equal(t, 7, n)
	require.NoError(t, ix.SetCheckpoint(ctx, 5))
	n, err = ix.Checkpoint(ctx)
	require.NoError(t, err)
	assert.Equal(t, 5, n)
	require.NoError(t, ix.SetMeta(ctx, "synced_at", "123"))
	v, err := ix.GetMeta(ctx, "synced_at")
	require.NoError(t, err)
	assert.Equal(t, "123", v)

	var ids []int
	require.NoError(t, ix.ForEachMsg(ctx, func(id int) error { ids = append(ids, id); return nil }))
	assert.Equal(t, []int{3, 7}, ids)
	owner, err := ix.OwnerOf(ctx, 3)
	require.NoError(t, err)
	assert.Equal(t, f, owner)

	require.NoError(t, ix.SetFileRef(ctx, 7, []byte("new")))
	assert.ErrorIs(t, ix.SetFileRef(ctx, 999, []byte("x")), ErrNotFound)
	parts, err := ix.Parts(ctx, f)
	require.NoError(t, err)
	require.Len(t, parts, 1)
	assert.Equal(t, []byte("new"), parts[0].Doc.FileRef)
	assert.Equal(t, Part{MsgID: 7, Idx: 0, Offset: 0, Size: 10, Doc: Doc{ID: 700, AccessHash: 7, FileRef: []byte("new"), DC: 2, Size: 10}}, parts[0])

	bytes, objects, err := ix.Usage(ctx)
	require.NoError(t, err)
	assert.Equal(t, int64(10), bytes)
	assert.Equal(t, int64(1), objects)

	e, err := ix.Child(ctx, record.RootID, "x")
	require.NoError(t, err)
	assert.Equal(t, f, e.ID)
	_, err = ix.Child(ctx, record.RootID, "nope")
	assert.ErrorIs(t, err, ErrNotFound)
}

func TestConcurrentApplyAndRead(t *testing.T) {
	ix := openTest(t)
	ctx := context.Background()
	const writers, perWriter = 8, 25
	var wg sync.WaitGroup
	errs := make(chan error, 64)
	done := make(chan struct{})
	for w := range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range perWriter {
				id := w*perWriter + i + 1
				m := singleFile(id, record.NewID(), record.RootID, fmt.Sprintf("f%d", id))
				if _, err := ix.Apply(ctx, m); err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	var rg sync.WaitGroup
	for range 8 {
		rg.Add(1)
		go func() {
			defer rg.Done()
			for {
				select {
				case <-done:
					return
				default:
				}
				if _, err := ix.Children(ctx, record.RootID); err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	wg.Wait()
	close(done)
	rg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	ch, err := ix.Children(ctx, record.RootID)
	require.NoError(t, err)
	assert.Len(t, ch, writers*perWriter)
}
