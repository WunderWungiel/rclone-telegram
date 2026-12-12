package index

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/WunderWungiel/rclone-telegram/backend/telegram/record"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	testMD5  = "d41d8cd98f00b204e9800998ecf8427e"
	testSHA1 = "da39a3ee5e6b4b0d3255bfef95601890afd80709"
)

func openTest(t *testing.T) *Index {
	t.Helper()
	ix, err := Open(filepath.Join(t.TempDir(), "index.db"), 42)
	require.NoError(t, err)
	t.Cleanup(func() { _ = ix.Close() })
	return ix
}

// partRec is a non-last part.
func partRec(fid string, idx int, off, size int64) record.Record {
	return record.Record{V: 1, K: record.KindPart, ID: fid, Index: idx, Offset: off, PartSize: size}
}

// lastRec is the last part of a file of idx+1 parts.
func lastRec(fid string, idx int, off, size int64, parent, name string) record.Record {
	r := partRec(fid, idx, off, size)
	r.Count = idx + 1
	r.Parent = parent
	r.Name = name
	r.Size = off + size
	r.ModTime = 1000
	r.MD5 = testMD5
	r.SHA1 = testSHA1
	return r
}

func dirRec(id, parent, name string) record.Record {
	return record.Record{V: 1, K: record.KindDir, ID: id, Parent: parent, Name: name, ModTime: 1, Nonce: record.NewNonce()}
}

func emptyRec(id, parent, name string) record.Record {
	return record.Record{V: 1, K: record.KindEmpty, ID: id, Parent: parent, Name: name, ModTime: 1, MD5: testMD5, SHA1: testSHA1, Nonce: record.NewNonce()}
}

func mvRec(id, parent, name string) record.Record {
	return record.Record{V: 1, K: record.KindMove, ID: id, Parent: parent, Name: name, Nonce: record.NewNonce()}
}

func mtRec(id string, mt int64) record.Record {
	return record.Record{V: 1, K: record.KindModTime, ID: id, ModTime: mt, Nonce: record.NewNonce()}
}

func msg(id int, r record.Record) Msg {
	m := Msg{ID: id, Date: 1_700_000_000 + int64(id), Rec: r}
	if r.K == record.KindPart {
		m.Doc = &Doc{ID: int64(id) * 100, AccessHash: 7, FileRef: []byte{1, 2}, DC: 2, Size: r.PartSize}
	}
	return m
}

func apply(t *testing.T, ix *Index, ms ...Msg) Effect {
	t.Helper()
	var eff Effect
	for _, m := range ms {
		var err error
		eff, err = ix.Apply(context.Background(), m)
		require.NoError(t, err, "msg %d", m.ID)
	}
	return eff
}

// singleFile is the msg of a one-part file of 10 bytes.
func singleFile(msgID int, fid, parent, name string) Msg {
	return msg(msgID, lastRec(fid, 0, 0, 10, parent, name))
}

func rowCounts(t *testing.T, ix *Index) map[string]int {
	t.Helper()
	out := map[string]int{}
	for _, tbl := range []string{"meta", "entities", "msgs", "parts", "pending_deletes"} {
		var n int
		require.NoError(t, ix.db.QueryRow("SELECT COUNT(*) FROM "+tbl).Scan(&n))
		out[tbl] = n
	}
	return out
}

func entryIDs(es []Entry) []string {
	var ids []string
	for _, e := range es {
		ids = append(ids, e.ID)
	}
	return ids
}

func TestApplyIdempotent(t *testing.T) {
	ix := openTest(t)
	ctx := context.Background()
	d := record.NewID()
	f := record.NewID()
	ms := []Msg{
		msg(1, record.Record{V: 1, K: record.KindGenesis, Nonce: record.NewNonce()}),
		msg(2, dirRec(d, record.RootID, "dir")),
		msg(3, partRec(f, 0, 0, 10)),
		msg(4, lastRec(f, 1, 10, 5, d, "file")),
		msg(5, mvRec(f, record.RootID, "moved")),
		msg(6, mtRec(f, 99)),
	}
	for _, m := range ms {
		_, err := ix.Apply(ctx, m)
		require.NoError(t, err)
	}
	before := rowCounts(t, ix)
	for _, m := range ms {
		eff, err := ix.Apply(ctx, m)
		require.NoError(t, err)
		assert.Equal(t, Effect{}, eff, "msg %d", m.ID)
	}
	assert.Equal(t, before, rowCounts(t, ix))
	e, err := ix.Lookup(ctx, "moved")
	require.NoError(t, err)
	assert.Equal(t, int64(15), e.Size)
	assert.Equal(t, int64(99), e.ModTime)
}

func TestFileVisibleOnlyWhenComplete(t *testing.T) {
	ctx := context.Background()
	f := record.NewID()
	p0 := msg(10, partRec(f, 0, 0, 10))
	p1 := msg(11, partRec(f, 1, 10, 10))
	p2 := msg(12, lastRec(f, 2, 20, 7, record.RootID, "f"))

	ix := openTest(t)
	apply(t, ix, p0, p1)
	_, err := ix.Lookup(ctx, "f")
	assert.ErrorIs(t, err, ErrNotFound)
	eff := apply(t, ix, p2)
	assert.Equal(t, f, eff.Bound)
	e, err := ix.Lookup(ctx, "f")
	require.NoError(t, err)
	assert.Equal(t, int64(27), e.Size)
	assert.Equal(t, "f", e.Kind)
	assert.Equal(t, testMD5, e.MD5)
	parts, err := ix.Parts(ctx, f)
	require.NoError(t, err)
	require.Len(t, parts, 3)
	for i, p := range parts {
		assert.Equal(t, i, p.Idx)
	}
	assert.Equal(t, int64(1200), parts[2].Doc.ID)

	ix = openTest(t)
	apply(t, ix, p2)
	_, err = ix.Lookup(ctx, "f")
	assert.ErrorIs(t, err, ErrNotFound)
	apply(t, ix, p0)
	_, err = ix.Lookup(ctx, "f")
	assert.ErrorIs(t, err, ErrNotFound)
	eff = apply(t, ix, p1)
	assert.Equal(t, f, eff.Bound)
	e, err = ix.Lookup(ctx, "f")
	require.NoError(t, err)
	assert.Equal(t, int64(27), e.Size)
}

func TestCompletionNeedsContiguousParts(t *testing.T) {
	ix := openTest(t)
	ctx := context.Background()
	f := record.NewID()
	apply(t, ix,
		msg(1, partRec(f, 0, 0, 10)),
		msg(2, partRec(f, 1, 20, 10)), // gap 10..20
		msg(3, lastRec(f, 2, 30, 10, record.RootID, "f")),
	)
	_, err := ix.Lookup(ctx, "f")
	assert.ErrorIs(t, err, ErrNotFound)
	inc, err := ix.Incomplete(ctx, 1<<62)
	require.NoError(t, err)
	assert.Equal(t, []string{f}, inc)

	// Sizes sum to sz (10+10+10 = 30) but the offsets 0, 5, 20 overlap
	// and leave a gap: only the offset check rejects this.
	g := record.NewID()
	apply(t, ix,
		msg(4, partRec(g, 0, 0, 10)),
		msg(5, partRec(g, 1, 5, 10)),
		msg(6, lastRec(g, 2, 20, 10, record.RootID, "g")),
	)
	_, err = ix.Lookup(ctx, "g")
	assert.ErrorIs(t, err, ErrNotFound)
}

func TestOverwriteDisplaces(t *testing.T) {
	ix := openTest(t)
	ctx := context.Background()
	a, b := record.NewID(), record.NewID()
	apply(t, ix, singleFile(1, a, record.RootID, "x"))
	eff := apply(t, ix, singleFile(2, b, record.RootID, "x"))
	assert.Equal(t, b, eff.Bound)
	assert.Equal(t, []string{a}, eff.Displaced)
	e, err := ix.Lookup(ctx, "x")
	require.NoError(t, err)
	assert.Equal(t, b, e.ID)
	un, err := ix.Unbound(ctx)
	require.NoError(t, err)
	assert.Equal(t, []string{a}, entryIDs(un))
}

func TestDirDisplaces(t *testing.T) {
	ix := openTest(t)
	ctx := context.Background()
	a, d := record.NewID(), record.NewID()
	apply(t, ix, singleFile(1, a, record.RootID, "x"))
	eff := apply(t, ix, msg(2, dirRec(d, record.RootID, "x")))
	assert.Equal(t, d, eff.Bound)
	assert.Equal(t, []string{a}, eff.Displaced)
	e, err := ix.Lookup(ctx, "x")
	require.NoError(t, err)
	assert.Equal(t, "d", e.Kind)
}

func TestStaleBindingLoses(t *testing.T) {
	ix := openTest(t)
	ctx := context.Background()
	a, b := record.NewID(), record.NewID()
	apply(t, ix, singleFile(20, b, record.RootID, "x"))
	eff := apply(t, ix, singleFile(10, a, record.RootID, "x"))
	assert.Equal(t, Effect{}, eff)
	e, err := ix.Lookup(ctx, "x")
	require.NoError(t, err)
	assert.Equal(t, b, e.ID)
	un, err := ix.Unbound(ctx)
	require.NoError(t, err)
	assert.Equal(t, []string{a}, entryIDs(un))
}

func TestMoveRules(t *testing.T) {
	ix := openTest(t)
	ctx := context.Background()
	f, d, d2 := record.NewID(), record.NewID(), record.NewID()
	apply(t, ix,
		singleFile(10, f, record.RootID, "a"),
		msg(11, dirRec(d, record.RootID, "dir")),
	)

	// Higher msg id rebinds.
	eff := apply(t, ix, msg(20, mvRec(f, d, "b")))
	assert.Equal(t, f, eff.Bound)
	_, err := ix.Lookup(ctx, "a")
	assert.ErrorIs(t, err, ErrNotFound)
	_, err = ix.Lookup(ctx, "dir/b")
	require.NoError(t, err)

	// Lower msg id than the current version is ignored.
	eff = apply(t, ix, msg(15, mvRec(f, record.RootID, "c")))
	assert.Equal(t, Effect{}, eff)
	_, err = ix.Lookup(ctx, "dir/b")
	require.NoError(t, err)
	_, err = ix.Lookup(ctx, "c")
	assert.ErrorIs(t, err, ErrNotFound)

	// Unknown id: no error, no effect.
	eff = apply(t, ix, msg(21, mvRec(record.NewID(), record.RootID, "z")))
	assert.Equal(t, Effect{}, eff)

	// A dir move takes its subtree along.
	apply(t, ix, msg(22, dirRec(d2, record.RootID, "other")))
	eff = apply(t, ix, msg(23, mvRec(d, d2, "new")))
	assert.Equal(t, d, eff.Bound)
	e, err := ix.Lookup(ctx, "other/new/b")
	require.NoError(t, err)
	assert.Equal(t, f, e.ID)
	_, err = ix.Lookup(ctx, "dir")
	assert.ErrorIs(t, err, ErrNotFound)

	// Moving a dir into its own subtree leaves it unbound (no cycle).
	eff = apply(t, ix, msg(24, mvRec(d2, d, "loop")))
	assert.Equal(t, Effect{}, eff)
	_, err = ix.Lookup(ctx, "other")
	assert.ErrorIs(t, err, ErrNotFound)
	un, err := ix.Unbound(ctx)
	require.NoError(t, err)
	assert.Equal(t, []string{d2}, entryIDs(un))
}

func TestMoveIncompleteFileIgnored(t *testing.T) {
	ix := openTest(t)
	ctx := context.Background()
	f := record.NewID()
	apply(t, ix, msg(1, partRec(f, 0, 0, 10)))
	eff := apply(t, ix, msg(2, mvRec(f, record.RootID, "x")))
	assert.Equal(t, Effect{}, eff)
	_, err := ix.Lookup(ctx, "x")
	assert.ErrorIs(t, err, ErrNotFound)
	owner, err := ix.OwnerOf(ctx, 2)
	require.NoError(t, err)
	assert.Equal(t, f, owner)
}

func TestUnboundParent(t *testing.T) {
	ix := openTest(t)
	ctx := context.Background()
	f := record.NewID()
	eff := apply(t, ix, singleFile(1, f, record.NewID(), "x"))
	assert.Equal(t, Effect{}, eff)
	ch, err := ix.Children(ctx, record.RootID)
	require.NoError(t, err)
	assert.Empty(t, ch)
	un, err := ix.Unbound(ctx)
	require.NoError(t, err)
	assert.Equal(t, []string{f}, entryIDs(un))
}

func TestModTimeVersioning(t *testing.T) {
	ix := openTest(t)
	ctx := context.Background()
	f := record.NewID()
	apply(t, ix, singleFile(1, f, record.RootID, "x"), msg(5, mtRec(f, 500)), msg(3, mtRec(f, 300)))
	e, err := ix.Lookup(ctx, "x")
	require.NoError(t, err)
	assert.Equal(t, int64(500), e.ModTime)
	apply(t, ix, msg(7, mtRec(f, 700)))
	e, err = ix.Lookup(ctx, "x")
	require.NoError(t, err)
	assert.Equal(t, int64(700), e.ModTime)
}

func TestEmptyFile(t *testing.T) {
	ix := openTest(t)
	ctx := context.Background()
	f := record.NewID()
	eff := apply(t, ix, msg(1, emptyRec(f, record.RootID, "e")))
	assert.Equal(t, f, eff.Bound)
	e, err := ix.Lookup(ctx, "e")
	require.NoError(t, err)
	assert.Equal(t, int64(0), e.Size)
	assert.Equal(t, "f", e.Kind)
	assert.Equal(t, testSHA1, e.SHA1)
	parts, err := ix.Parts(ctx, f)
	require.NoError(t, err)
	assert.Empty(t, parts)
}

func TestBadRecord(t *testing.T) {
	ix := openTest(t)
	ctx := context.Background()
	_, err := ix.Apply(ctx, Msg{ID: 1, Rec: record.Record{V: 1, K: "zz"}})
	assert.ErrorIs(t, err, ErrBadRecord)
	m := msg(2, partRec(record.NewID(), 0, 0, 10))
	m.Doc = nil
	_, err = ix.Apply(ctx, m)
	assert.ErrorIs(t, err, ErrBadRecord)
	// A part for an id that is a dir.
	d := record.NewID()
	apply(t, ix, msg(3, dirRec(d, record.RootID, "d")))
	_, err = ix.Apply(ctx, msg(4, partRec(d, 0, 0, 10)))
	assert.ErrorIs(t, err, ErrBadRecord)
	for _, id := range []int{1, 2, 4} {
		_, err := ix.OwnerOf(ctx, id)
		assert.ErrorIs(t, err, ErrNotFound, "msg %d", id)
	}
}

func TestGenesis(t *testing.T) {
	ix := openTest(t)
	ctx := context.Background()
	apply(t, ix, msg(1, record.Record{V: 1, K: record.KindGenesis, Nonce: record.NewNonce()}))
	v, err := ix.GetMeta(ctx, "genesis_msg")
	require.NoError(t, err)
	assert.Equal(t, "1", v)
	apply(t, ix, singleFile(2, record.NewID(), record.RootID, "x"))
	require.NoError(t, ix.RemoveSubtree(ctx, record.RootID))
	pend, err := ix.PendingDeletes(ctx, 10)
	require.NoError(t, err)
	assert.Equal(t, []int{2}, pend)
	root, err := ix.Lookup(ctx, "")
	require.NoError(t, err)
	assert.Equal(t, record.RootID, root.ID)
}

func TestDeletedMsgNotReapplied(t *testing.T) {
	ix := openTest(t)
	ctx := context.Background()
	f := record.NewID()
	m := singleFile(1, f, record.RootID, "x")
	apply(t, ix, m)
	require.NoError(t, ix.RemoveEntity(ctx, f))
	eff := apply(t, ix, m)
	assert.Equal(t, Effect{}, eff)
	_, err := ix.Lookup(ctx, "x")
	assert.ErrorIs(t, err, ErrNotFound)
}

// TestRebuildDeterministic applies one message set in ascending order and
// in interleavings that live concurrent writes can produce (a journal
// record of an entity always after the record creating it); the trees
// must match.
func TestRebuildDeterministic(t *testing.T) {
	ctx := context.Background()
	d, a, b, c := record.NewID(), record.NewID(), record.NewID(), record.NewID()
	ms := []Msg{
		msg(1, dirRec(d, record.RootID, "d")),
		singleFile(2, a, d, "x"),
		msg(3, partRec(b, 0, 0, 10)),
		msg(4, lastRec(b, 1, 10, 3, d, "x")),
		singleFile(5, c, record.RootID, "y"),
		msg(6, mvRec(c, d, "x")),
		msg(7, mtRec(b, 7)),
	}
	tree := func(order []int) map[string]string {
		ix := openTest(t)
		for _, i := range order {
			apply(t, ix, ms[i])
		}
		out := map[string]string{}
		require.NoError(t, ix.Walk(ctx, record.RootID, func(rel string, e Entry) error {
			out[rel] = e.ID
			return nil
		}))
		un, err := ix.Unbound(ctx)
		require.NoError(t, err)
		for _, e := range un {
			out["unbound:"+e.ID] = e.ID
		}
		return out
	}
	want := tree([]int{0, 1, 2, 3, 4, 5, 6})
	assert.Equal(t, map[string]string{"d": d, "d/x": c, "unbound:" + a: a, "unbound:" + b: b}, want)
	assert.Equal(t, want, tree([]int{0, 4, 5, 3, 2, 1, 6}))
	assert.Equal(t, want, tree([]int{0, 2, 1, 4, 3, 6, 5}))
}

func TestApplyErrorsAreNotBadRecordOnCancel(t *testing.T) {
	ix := openTest(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := ix.Apply(ctx, singleFile(1, record.NewID(), record.RootID, "x"))
	require.Error(t, err)
	assert.False(t, errors.Is(err, ErrBadRecord))
}

func TestQueueDeletePreventsApply(t *testing.T) {
	ix := openTest(t)
	ctx := context.Background()
	file := singleFile(10, record.NewID(), record.RootID, "x")
	require.NoError(t, ix.QueueDelete(ctx, file.ID))

	effect, err := ix.Apply(ctx, file)
	require.NoError(t, err)
	assert.Empty(t, effect)
	_, err = ix.Lookup(ctx, "x")
	assert.ErrorIs(t, err, ErrNotFound)

	pending, err := ix.PendingDeletes(ctx, 10)
	require.NoError(t, err)
	assert.Equal(t, []int{10}, pending)
	require.NoError(t, ix.AckDeleted(ctx, pending))
	pending, err = ix.PendingDeletes(ctx, 10)
	require.NoError(t, err)
	assert.Empty(t, pending)
}
