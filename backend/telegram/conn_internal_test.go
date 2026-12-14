package telegram

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gotd/contrib/middleware/floodwait"
	"github.com/gotd/td/bin"
	"github.com/gotd/td/session"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/tg"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config/configmap"
	"github.com/rclone/rclone/fs/fserrors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func testFloodWait(d time.Duration) floodwait.FloodWait {
	return floodwait.FloodWait{Duration: d, Name: "upload.saveFilePart", PerType: true}
}

// runChain runs f with the production middleware chain over stub, inside
// the Waiter's Run.
func runChain(t *testing.T, opt *Options, stub telegram.InvokeFunc, f func(ctx context.Context, inv tg.Invoker)) {
	t.Helper()
	waiter, mws := newMiddlewares(opt, func(context.Context, floodwait.FloodWait) {})
	inv := wrapInvoker(stub, mws)
	err := waiter.Run(context.Background(), func(ctx context.Context) error {
		f(ctx, inv)
		return nil
	})
	require.NoError(t, err)
}

func TestFloodBeyondMaxNotRetried(t *testing.T) {
	opt := &Options{FloodWaitMax: fs.Duration(time.Second)}
	var calls atomic.Int32
	stub := telegram.InvokeFunc(func(ctx context.Context, input bin.Encoder, output bin.Decoder) error {
		calls.Add(1)
		return tgErr(420, "FLOOD_WAIT", 120)
	})
	var callErr error
	start := time.Now()
	runChain(t, opt, stub, func(ctx context.Context, inv tg.Invoker) {
		_, callErr = tg.NewClient(inv).UploadSaveFilePart(ctx, &tg.UploadSaveFilePartRequest{FileID: 1})
	})
	require.Error(t, callErr)
	assert.Equal(t, int32(1), calls.Load())
	assert.Less(t, time.Since(start), 5*time.Second, "no wait was sat out")

	retry, err := shouldRetry(context.Background(), callErr)
	assert.False(t, retry)
	require.True(t, fserrors.IsRetryAfterError(err))
	assert.WithinDuration(t, time.Now().Add(120*time.Second), fserrors.RetryAfterErrorTime(err), 5*time.Second)
}

func TestFloodWaiterSharedWait(t *testing.T) {
	opt := &Options{FloodWaitMax: fs.Duration(time.Minute)}
	var calls atomic.Int32
	stub := telegram.InvokeFunc(func(ctx context.Context, input bin.Encoder, output bin.Decoder) error {
		if calls.Add(1) == 1 {
			return tgErr(420, "FLOOD_WAIT", 1)
		}
		return nil
	})
	const n = 8
	errs := make([]error, n)
	start := time.Now()
	runChain(t, opt, stub, func(ctx context.Context, inv tg.Invoker) {
		var wg sync.WaitGroup
		for i := range n {
			wg.Add(1)
			go func() {
				defer wg.Done()
				errs[i] = inv.Invoke(ctx, &tg.UploadSaveFilePartRequest{FileID: int64(i)}, &tg.BoolBox{})
			}()
		}
		wg.Wait()
	})
	elapsed := time.Since(start)
	for _, err := range errs {
		assert.NoError(t, err)
	}
	assert.LessOrEqual(t, calls.Load(), int32(n+1+1))
	assert.GreaterOrEqual(t, elapsed, time.Second)
	assert.Less(t, elapsed, 3*time.Second)
}

// countingMapper counts Set calls.
type countingMapper struct {
	configmap.Simple
	sets int
}

func (m *countingMapper) Set(key, value string) {
	m.sets++
	m.Simple.Set(key, value)
}

func TestMapperSessionRoundTrip(t *testing.T) {
	ctx := context.Background()
	m := &countingMapper{Simple: configmap.Simple{}}
	s := mapperSession{m: m}

	_, err := s.LoadSession(ctx)
	assert.ErrorIs(t, err, session.ErrNotFound)

	data := []byte{0, 1, 2, 250, 'x'}
	require.NoError(t, s.StoreSession(ctx, data))
	got, err := s.LoadSession(ctx)
	require.NoError(t, err)
	assert.Equal(t, data, got)
	assert.Equal(t, 1, m.sets)

	require.NoError(t, s.StoreSession(ctx, data))
	assert.Equal(t, 1, m.sets, "unchanged session is not written")

	require.NoError(t, s.StoreSession(ctx, []byte("other")))
	assert.Equal(t, 2, m.sets)

	m.Simple.Set("session", "!!! not base64")
	_, err = s.LoadSession(ctx)
	assert.Error(t, err)
	assert.False(t, errors.Is(err, session.ErrNotFound))
	assert.NotContains(t, err.Error(), "not base64")
}

// testConn returns a liveConn whose connect is replaced by f, with short
// retry delays.
func testConn(f func(ctx context.Context, ready func(*telegram.Client)) error) *liveConn {
	c := newLiveConn("TestRemote", &Options{DownloadConcurrency: 1}, configmap.Simple{})
	c.connect = f
	c.retryDelay = time.Millisecond
	return c
}

func TestSaveFilePartUsesUploadPool(t *testing.T) {
	var calls atomic.Int32
	stub := telegram.InvokeFunc(func(ctx context.Context, input bin.Encoder, output bin.Decoder) error {
		calls.Add(1)
		output.(*tg.BoolBox).Bool = &tg.BoolTrue{}
		return nil
	})
	client := telegram.NewClient(1, "test", telegram.Options{})
	c := testConn(func(ctx context.Context, ready func(*telegram.Client)) error {
		ready(client)
		<-ctx.Done()
		return ctx.Err()
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	a, err := c.API(ctx)
	require.NoError(t, err)

	// The pool of the running client takes the upload pieces (D2).
	c.upload.Store(&uploadHandle{client: client, inv: stub})
	require.NoError(t, a.SaveFilePart(ctx, &tg.UploadSaveFilePartRequest{FileID: 7, FilePart: 0, Bytes: []byte("x")}))
	assert.Equal(t, int32(1), calls.Load(), "SaveFilePart went through the upload pool")
	require.NoError(t, a.SaveBigFilePart(ctx, &tg.UploadSaveBigFilePartRequest{FileID: 7, FilePart: 0, FileTotalParts: 1, Bytes: []byte("x")}))
	assert.Equal(t, int32(2), calls.Load(), "SaveBigFilePart went through the upload pool")
}

func TestLiveConnReadyAndClose(t *testing.T) {
	var stopped atomic.Bool
	c := testConn(func(ctx context.Context, ready func(*telegram.Client)) error {
		ready(telegram.NewClient(1, "test", telegram.Options{}))
		<-ctx.Done()
		stopped.Store(true)
		return ctx.Err()
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	api, err := c.API(ctx)
	require.NoError(t, err)
	require.NotNil(t, api)
	api2, err := c.API(ctx)
	require.NoError(t, err)
	assert.Same(t, api, api2)

	require.NoError(t, c.Close())
	assert.True(t, stopped.Load(), "Close stops the client")
	require.NoError(t, c.Close(), "Close is idempotent")
	_, err = c.API(ctx)
	assert.Error(t, err)

	select {
	case <-c.done:
	default:
		t.Fatal("the run goroutine is still running after Close")
	}
}

func TestLiveConnStartFailures(t *testing.T) {
	var attempts atomic.Int32
	boom := errors.New("dial failed")
	c := testConn(func(ctx context.Context, ready func(*telegram.Client)) error {
		attempts.Add(1)
		return boom
	})
	defer func() { require.NoError(t, c.Close()) }()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := c.API(ctx)
	assert.ErrorIs(t, err, boom)
	assert.GreaterOrEqual(t, attempts.Load(), int32(maxStartFailures))
}

func TestLiveConnRestartsAfterFailure(t *testing.T) {
	var attempts atomic.Int32
	c := testConn(func(ctx context.Context, ready func(*telegram.Client)) error {
		if attempts.Add(1) < 3 {
			return errors.New("dial failed")
		}
		ready(telegram.NewClient(1, "test", telegram.Options{}))
		<-ctx.Done()
		return ctx.Err()
	})
	defer func() { require.NoError(t, c.Close()) }()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := c.API(ctx)
	require.NoError(t, err)
	assert.Equal(t, int32(3), attempts.Load())
}

func TestLiveConnAuthFatalNoRestart(t *testing.T) {
	logs := captureLogs(t)
	var attempts atomic.Int32
	c := testConn(func(ctx context.Context, ready func(*telegram.Client)) error {
		attempts.Add(1)
		return tgErr(401, "AUTH_KEY_UNREGISTERED", 0)
	})
	defer func() { require.NoError(t, c.Close()) }()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := c.API(ctx)
	assert.ErrorIs(t, err, ErrAuth)
	assert.Contains(t, err.Error(), "rclone config reconnect TestRemote:")
	assert.Never(t, func() bool { return attempts.Load() > 1 }, 50*time.Millisecond, 5*time.Millisecond, "not restarted")
	assert.Contains(t, logs.String(), "rclone config reconnect TestRemote:")
}

func TestLiveConnAPIHonoursContext(t *testing.T) {
	c := testConn(func(ctx context.Context, ready func(*telegram.Client)) error {
		<-ctx.Done()
		return ctx.Err()
	})
	defer func() { require.NoError(t, c.Close()) }()
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err := c.API(ctx)
	assert.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestApplyAppConfigUsesRecordedLimits(t *testing.T) {
	raw, err := os.ReadFile("testdata/app-config.json")
	require.NoError(t, err)
	var doc struct {
		Answer struct {
			Config struct {
				Value []struct {
					Key   string `json:"key"`
					Value struct {
						Value any `json:"value"`
					} `json:"value"`
				} `json:"value"`
			} `json:"config"`
		} `json:"answer"`
	}
	require.NoError(t, json.Unmarshal(raw, &doc))
	var values []tg.JSONObjectValue
	for _, kv := range doc.Answer.Config.Value {
		n, ok := kv.Value.Value.(float64)
		if !ok {
			continue
		}
		values = append(values, tg.JSONObjectValue{Key: kv.Key, Value: &tg.JSONNumber{Value: n}})
	}
	limits := Limits{}
	applyAppConfig(&tg.HelpAppConfig{Config: &tg.JSONObject{Value: values}}, &limits)
	assert.Equal(t, 4000, limits.MaxParts)
	assert.Equal(t, 1024, limits.CaptionMax)
	assert.Equal(t, 4096, limits.MessageMax)
}
