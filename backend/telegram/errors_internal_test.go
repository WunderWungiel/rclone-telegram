package telegram

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config/configmap"
	"github.com/rclone/rclone/fs/fserrors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestClassify(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want errClass
	}{
		{"flood wait", tgErr(420, "FLOOD_WAIT", 30), classFlood},
		{"premium flood wait", tgErr(420, "FLOOD_PREMIUM_WAIT", 5), classFlood},
		{"slowmode", tgErr(420, "SLOWMODE_WAIT", 10), classFlood},
		{"rpc call fail", tgErr(500, "RPC_CALL_FAIL", 0), classTransient},
		{"duplicate random ID", tgErr(500, "RANDOM_ID_DUPLICATE", 0), classOther},
		{"code 500", tgErr(500, "INTERNAL", 0), classTransient},
		{"-503 timeout", tgErr(-503, "Timeout", 0), classTransient},
		{"unexpected EOF", io.ErrUnexpectedEOF, classTransient},
		{"net op error", &net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET}, classTransient},
		{"wrapped transient", fmt.Errorf("send: %w", tgErr(500, "RPC_CALL_FAIL", 0)), classTransient},
		{"auth key unregistered", tgErr(401, "AUTH_KEY_UNREGISTERED", 0), classAuth},
		{"session revoked", tgErr(401, "SESSION_REVOKED", 0), classAuth},
		{"user banned", tgErr(401, "USER_DEACTIVATED_BAN", 0), classAuth},
		{"channel private", tgErr(400, "CHANNEL_PRIVATE", 0), classChannel},
		{"file reference expired", tgErr(400, "FILE_REFERENCE_EXPIRED", 0), classFileRef},
		{"message id invalid", tgErr(400, "MESSAGE_ID_INVALID", 0), classOther},
		{"context canceled", context.Canceled, classOther},
		{"plain error", errors.New("boom"), classOther},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, classify(tc.err))
		})
	}
}

func TestShouldRetryTransient(t *testing.T) {
	ctx := context.Background()
	retry, err := shouldRetry(ctx, tgErr(500, "RPC_CALL_FAIL", 0))
	assert.True(t, retry)
	assert.Error(t, err)

	retry, err = shouldRetry(ctx, nil)
	assert.False(t, retry)
	assert.NoError(t, err)

	cctx, cancel := context.WithCancel(ctx)
	cancel()
	retry, err = shouldRetry(cctx, tgErr(500, "RPC_CALL_FAIL", 0))
	assert.False(t, retry)
	assert.Error(t, err)
}

func TestAuthErrorFatalWithHint(t *testing.T) {
	ctx := context.Background()
	revoked := tgErr(401, "SESSION_REVOKED", 0)

	// As returned by the live API, which knows the remote name.
	retry, err := shouldRetry(ctx, authError("TestRemote", revoked))
	assert.False(t, retry)
	assert.True(t, fserrors.IsFatalError(err))
	assert.True(t, errors.Is(err, ErrAuth))
	assert.Contains(t, err.Error(), "rclone config reconnect TestRemote:")
	assert.Equal(t, classAuth, classify(err))

	// A bare RPC error is still fatal and an ErrAuth.
	retry, err = shouldRetry(ctx, revoked)
	assert.False(t, retry)
	assert.True(t, fserrors.IsFatalError(err))
	assert.True(t, errors.Is(err, ErrAuth))
	assert.Contains(t, err.Error(), "rclone config reconnect")

	// A banned account gets no reconnect hint: the account is gone.
	err = authError("TestRemote", tgErr(401, "USER_DEACTIVATED_BAN", 0))
	assert.True(t, errors.Is(err, ErrAuth))
	assert.NotContains(t, err.Error(), "reconnect")
}

func TestChannelErrorFatal(t *testing.T) {
	retry, err := shouldRetry(context.Background(), channelError(1234, tgErr(400, "CHANNEL_PRIVATE", 0)))
	assert.False(t, retry)
	assert.True(t, fserrors.IsFatalError(err))
	assert.True(t, errors.Is(err, ErrChannel))
	assert.Contains(t, err.Error(), "1234")
}

func TestFloodErrorRetryAfter(t *testing.T) {
	retry, err := shouldRetry(context.Background(), tgErr(420, "FLOOD_PREMIUM_WAIT", 5))
	assert.False(t, retry)
	require.True(t, fserrors.IsRetryAfterError(err))
	assert.WithinDuration(t, time.Now().Add(5*time.Second), fserrors.RetryAfterErrorTime(err), time.Second)
	assert.Equal(t, classFlood, classify(err), "the cause is kept")
}

// syncBuffer is a bytes.Buffer safe for concurrent use.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// captureLogs sends rclone's log output at debug level to a buffer for
// the rest of the test.
func captureLogs(t *testing.T) *syncBuffer {
	t.Helper()
	var buf syncBuffer
	ci := fs.GetConfig(context.Background())
	oldLevel := ci.LogLevel
	ci.LogLevel = fs.LogLevelDebug
	fs.SetLogger(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug - 10}))
	t.Cleanup(func() {
		ci.LogLevel = oldLevel
		fs.SetLogger(slog.Default().Handler())
	})
	return &buf
}

func TestSecretsNotLogged(t *testing.T) {
	const apiHash = "0123456789abcdef0123456789abcdef"
	sessionBytes := []byte(`{"Version":1,"Data":{"AuthKey":"c2VjcmV0LWF1dGgta2V5"}}`)
	opt := &Options{APIID: 1, APIHash: apiHash, Phone: "+10000000000"}
	m := configmap.Simple{}
	logs := captureLogs(t)

	var texts []string
	for _, err := range []error{
		tgErr(401, "SESSION_REVOKED", 0),
		authError("TestRemote", tgErr(401, "AUTH_KEY_UNREGISTERED", 0)),
	} {
		classify(err)
		_, err = shouldRetry(context.Background(), err)
		texts = append(texts, err.Error())
	}
	s := mapperSession{m: m}
	require.NoError(t, s.StoreSession(context.Background(), sessionBytes))
	require.NoError(t, s.StoreSession(context.Background(), sessionBytes))
	_, err := s.LoadSession(context.Background())
	require.NoError(t, err)
	c := newLiveConn("TestRemote", opt, m)
	c.logFlood(context.Background(), testFloodWait(45*time.Second))
	require.NoError(t, c.Close())

	texts = append(texts, logs.String())
	require.NotEmpty(t, logs.String(), "logs were captured")
	for _, text := range texts {
		for _, secret := range []string{
			apiHash,
			opt.Phone,
			string(sessionBytes),
			base64.StdEncoding.EncodeToString(sessionBytes),
			"c2VjcmV0LWF1dGgta2V5",
		} {
			assert.NotContains(t, text, secret)
		}
	}
}
