package telegram

import (
	"bytes"
	"context"
	"io"
	"math/rand"
	"runtime"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/stretchr/testify/require"
)

const testMiB = int64(1 << 20)

func readRange(ctx context.Context, t *testing.T, obj fs.Object, off, end int64) []byte {
	t.Helper()
	rc, err := obj.Open(ctx, &fs.RangeOption{Start: off, End: end - 1})
	require.NoError(t, err)
	defer func() { require.NoError(t, rc.Close()) }()
	got, err := io.ReadAll(rc)
	require.NoError(t, err)
	return got
}

func TestPlanReads(t *testing.T) {
	for _, tc := range []struct {
		name string
		off  int64
		end  int64
		want []span
	}{
		{
			name: "unaligned small tail",
			off:  5000, end: 5010,
			want: []span{{Offset: 4096, Limit: 4096}},
		},
		{
			name: "three whole MiB",
			off:  0, end: 3 * testMiB,
			want: []span{
				{Offset: 0, Limit: testMiB},
				{Offset: testMiB, Limit: testMiB},
				{Offset: 2 * testMiB, Limit: testMiB},
			},
		},
		{
			name: "straddles one MiB boundary",
			off:  testMiB - 4096, end: testMiB + 4096,
			want: []span{
				{Offset: testMiB - 4096, Limit: 4096},
				{Offset: testMiB, Limit: 4096},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, planReads(tc.off, tc.end))
		})
	}
}

func TestPlanReadsProperties(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	for range 10000 {
		off := rng.Int63n(1 << 40)
		end := off + 1 + rng.Int63n(5*testMiB)
		spans := planReads(off, end)
		require.NotEmpty(t, spans)
		require.LessOrEqual(t, spans[0].Offset, off)
		for i, sp := range spans {
			require.Positive(t, sp.Limit)
			require.Zero(t, sp.Offset%4096)
			require.Zero(t, (1<<20)%sp.Limit)
			require.Equal(t, sp.Offset/testMiB, (sp.Offset+sp.Limit-1)/testMiB,
				"span %d crosses a MiB boundary: %+v", i, sp)
			if i > 0 {
				prev := spans[i-1]
				require.Equal(t, prev.Offset+prev.Limit, sp.Offset, "span %d is not contiguous", i)
			}
		}
		last := spans[len(spans)-1]
		require.GreaterOrEqual(t, last.Offset+last.Limit, end)
	}
}

func threePartObject(ctx context.Context, t *testing.T, fake *fakeTG) (*Fs, fs.Object, []byte) {
	t.Helper()
	opt := storeOptions(t)
	opt.ChunkSize = 1 << 20
	f := testFs(t, &opt, fake, "")
	data := uploadTestData(2*testMiB + 12345)
	obj, err := f.Put(ctx, bytes.NewReader(data), uploadSrc("file", int64(len(data)), time.Now()))
	require.NoError(t, err)
	parts, err := f.s.ix().Parts(ctx, obj.(*Object).ID())
	require.NoError(t, err)
	require.Len(t, parts, 3)
	return f, obj, data
}

func TestOpenRanges(t *testing.T) {
	ctx := t.Context()
	fake := newFakeTG(t)
	postStoreGenesis(t, fake)
	_, obj, data := threePartObject(ctx, t, fake)
	size := int64(len(data))

	check := func(off, end int64) {
		t.Helper()
		got := readRange(ctx, t, obj, off, end)
		require.Equal(t, data[off:end], got, "range [%d,%d)", off, end)
	}

	check(0, size)
	check(0, 1)
	check(testMiB-10, testMiB+10)
	check(2*testMiB-3, 2*testMiB+7)
	check(size-1, size)

	rng := rand.New(rand.NewSource(42))
	for range 30 {
		off := rng.Int63n(size)
		end := min(size, off+1+rng.Int63n(size-off))
		check(off, end)
	}

	start := rng.Int63n(size)
	rc, err := obj.Open(ctx, &fs.SeekOption{Offset: start})
	require.NoError(t, err)
	got, err := io.ReadAll(rc)
	require.NoError(t, err)
	require.NoError(t, rc.Close())
	require.Equal(t, data[start:], got)
}

func TestOpenRefreshesFileReference(t *testing.T) {
	ctx := t.Context()
	fake := newFakeTG(t)
	postStoreGenesis(t, fake)
	opt := storeOptions(t)
	opt.ChunkSize = 1 << 20
	f := testFs(t, &opt, fake, "")
	data := uploadTestData(testMiB + 100)
	obj, err := f.Put(ctx, bytes.NewReader(data), uploadSrc("file", int64(len(data)), time.Now()))
	require.NoError(t, err)

	id := obj.(*Object).ID()
	before, err := f.s.ix().Parts(ctx, id)
	require.NoError(t, err)
	oldRef := append([]byte(nil), before[0].Doc.FileRef...)
	msgsBefore := fake.callCount(mGetMessages)

	fake.expireRefs = true
	require.Equal(t, data[:4096], readRange(ctx, t, obj, 0, 4096))
	require.Equal(t, msgsBefore+1, fake.callCount(mGetMessages))

	after, err := f.s.ix().Parts(ctx, id)
	require.NoError(t, err)
	require.NotEqual(t, oldRef, after[0].Doc.FileRef)
	require.Equal(t, after[0].Doc.FileRef, fake.docRef(after[0].MsgID))

	// A second expiry is fatal: one refresh, then the span fails.
	fake.failNext[mGetFile] = []error{
		tgErr(400, "FILE_REFERENCE_EXPIRED", 0),
		tgErr(400, "FILE_REFERENCE_EXPIRED", 0),
	}
	getBefore := fake.callCount(mGetFile)
	msgBefore := fake.callCount(mGetMessages)
	rc, err := obj.Open(ctx, &fs.RangeOption{Start: 4096, End: 8191})
	require.NoError(t, err)
	_, err = io.ReadAll(rc)
	require.Error(t, err)
	require.NoError(t, rc.Close())
	require.Equal(t, getBefore+2, fake.callCount(mGetFile))
	require.Equal(t, msgBefore+1, fake.callCount(mGetMessages))
}

func TestOpenRefreshesFileReferenceOncePerPart(t *testing.T) {
	ctx := t.Context()
	fake := newFakeTG(t)
	postStoreGenesis(t, fake)
	opt := storeOptions(t)
	opt.ChunkSize = 4 << 20
	f := testFs(t, &opt, fake, "")
	data := uploadTestData(3 * testMiB)
	obj, err := f.Put(ctx, bytes.NewReader(data), uploadSrc("file", int64(len(data)), time.Now()))
	require.NoError(t, err)
	parts, err := f.s.ix().Parts(ctx, obj.(*Object).ID())
	require.NoError(t, err)
	require.Len(t, parts, 1)

	fake.expireRefs = true
	before := fake.callCount(mGetMessages)
	require.Equal(t, data, readRange(ctx, t, obj, 0, 3*testMiB))
	require.Equal(t, before+1, fake.callCount(mGetMessages),
		"every span of one part must share one refresh")
}

func TestOpenMissingMessage(t *testing.T) {
	ctx := t.Context()
	fake := newFakeTG(t)
	postStoreGenesis(t, fake)
	opt := storeOptions(t)
	opt.ChunkSize = 1 << 20
	f := testFs(t, &opt, fake, "")
	data := uploadTestData(testMiB + 100)
	obj, err := f.Put(ctx, bytes.NewReader(data), uploadSrc("file", int64(len(data)), time.Now()))
	require.NoError(t, err)

	parts, err := f.s.ix().Parts(ctx, obj.(*Object).ID())
	require.NoError(t, err)
	require.NoError(t, fake.DeleteMessages(ctx, []int{parts[0].MsgID}))

	rc, err := obj.Open(ctx, &fs.RangeOption{Start: 0, End: 4095})
	require.NoError(t, err)
	_, err = io.ReadAll(rc)
	require.ErrorIs(t, err, ErrDataMissing)
	require.Contains(t, err.Error(), "fsck")
	require.Contains(t, err.Error(), "test")
	require.NoError(t, rc.Close())
}

func TestOpenErrorPersistsAfterClose(t *testing.T) {
	ctx := t.Context()
	fake := newFakeTG(t)
	postStoreGenesis(t, fake)
	opt := storeOptions(t)
	opt.ChunkSize = 1 << 20
	f := testFs(t, &opt, fake, "")
	data := uploadTestData(testMiB + 100)
	obj, err := f.Put(ctx, bytes.NewReader(data), uploadSrc("file", int64(len(data)), time.Now()))
	require.NoError(t, err)

	parts, err := f.s.ix().Parts(ctx, obj.(*Object).ID())
	require.NoError(t, err)
	require.NoError(t, fake.DeleteMessages(ctx, []int{parts[0].MsgID}))

	rc, err := obj.Open(ctx, &fs.RangeOption{Start: 0, End: 4095})
	require.NoError(t, err)
	_, err = io.ReadAll(rc)
	require.ErrorIs(t, err, ErrDataMissing)
	require.NoError(t, rc.Close())
	_, err = rc.Read(make([]byte, 1))
	require.ErrorIs(t, err, ErrDataMissing, "Close must not turn a failed span into clean EOF")
}

func TestOpenCloseEarlyNoLeak(t *testing.T) {
	ctx := t.Context()
	fake := newFakeTG(t)
	postStoreGenesis(t, fake)
	_, obj, _ := threePartObject(ctx, t, fake)

	baseline := runtime.NumGoroutine()
	rc, err := obj.Open(ctx)
	require.NoError(t, err)
	buf := make([]byte, 10)
	_, err = io.ReadFull(rc, buf)
	require.NoError(t, err)
	require.NoError(t, rc.Close())

	require.Eventually(t, func() bool {
		return runtime.NumGoroutine() <= baseline+1
	}, time.Second, 10*time.Millisecond)
}

func TestOpenTransientRetried(t *testing.T) {
	ctx := t.Context()
	fake := newFakeTG(t)
	postStoreGenesis(t, fake)
	_, obj, data := threePartObject(ctx, t, fake)

	fake.failNext[mGetFile] = []error{tgErr(500, "RPC_CALL_FAIL", 0)}
	require.Equal(t, data[:4096], readRange(ctx, t, obj, 0, 4096))
	require.Equal(t, 2, fake.callCount(mGetFile), "the pacer retried the span")
}
