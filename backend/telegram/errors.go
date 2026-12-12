package telegram

import (
	"context"
	"errors"
	"fmt"
	"net"
	"time"

	"github.com/gotd/td/tgerr"
	"github.com/rclone/rclone/fs/fserrors"
)

// Errors returned by the backend. Test with errors.Is.
var (
	// ErrAuth means the login session no longer works.
	ErrAuth = errors.New("telegram: login session is not valid")
	// ErrChannel means the channel can't be used.
	ErrChannel = errors.New("telegram: channel is not accessible")
	// ErrDataMissing means a message the index points at is gone.
	ErrDataMissing = errors.New("telegram: file data is missing from the channel")
)

// errClass is how an error is handled.
type errClass int

const (
	classOther     errClass = iota // returned as is
	classTransient                 // retried by the pacer
	classFlood                     // a flood wait the Waiter didn't sit out
	classAuth                      // the session is dead
	classChannel                   // the channel is gone or not ours
	classFileRef                   // refresh the file reference once
)

// RPC error types by class, see the spec's error table.
var (
	floodTypes = []string{
		tgerr.ErrFloodWait, tgerr.ErrPremiumFloodWait, "SLOWMODE_WAIT",
	}
	transientTypes = []string{
		"RPC_CALL_FAIL", "RPC_MCGET_FAIL", "WORKER_BUSY_TOO_LONG_RETRY",
		"STORAGE_CHOOSE_VOLUME_FAILED", "TIMEOUT", "Timeout",
	}
	authTypes = []string{
		"AUTH_KEY_UNREGISTERED", "AUTH_KEY_INVALID", "SESSION_REVOKED",
		"SESSION_EXPIRED", "USER_DEACTIVATED", "USER_DEACTIVATED_BAN",
	}
	bannedTypes  = []string{"USER_DEACTIVATED", "USER_DEACTIVATED_BAN"}
	channelTypes = []string{
		"CHANNEL_INVALID", "CHANNEL_PRIVATE", "CHAT_ADMIN_REQUIRED",
		"CHAT_WRITE_FORBIDDEN",
	}
	fileRefTypes = []string{"FILE_REFERENCE_EXPIRED", "FILE_REFERENCE_INVALID"}
)

// classify returns the class of err.
func classify(err error) errClass {
	if err == nil {
		return classOther
	}
	if rpcErr, ok := tgerr.As(err); ok {
		switch {
		case rpcErr.IsOneOf(floodTypes...):
			return classFlood
		case rpcErr.IsOneOf(authTypes...):
			return classAuth
		case rpcErr.IsOneOf(channelTypes...):
			return classChannel
		case rpcErr.IsOneOf(fileRefTypes...):
			return classFileRef
		case rpcErr.IsOneOf("RANDOM_ID_DUPLICATE"):
			return classOther
		case rpcErr.IsOneOf(transientTypes...), rpcErr.Code >= 500, rpcErr.Code == -503:
			return classTransient
		}
		return classOther
	}
	switch {
	case errors.Is(err, ErrAuth):
		return classAuth
	case errors.Is(err, ErrChannel):
		return classChannel
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return classOther
	}
	var opErr *net.OpError
	if errors.As(err, &opErr) || fserrors.ShouldRetry(err) {
		return classTransient
	}
	return classOther
}

// floodWait returns the wait a flood error asks for.
func floodWait(err error) time.Duration {
	rpcErr, ok := tgerr.As(err)
	if !ok || rpcErr.Argument < 1 {
		return time.Second
	}
	return time.Duration(rpcErr.Argument) * time.Second
}

// floodError is a flood wait longer than flood_wait_max. It keeps the
// cause and tells rclone when to try again.
type floodError struct {
	err   error
	after fserrors.ErrorRetryAfter
}

func (e *floodError) Error() string {
	return fmt.Sprintf("%v: %v", e.err, e.after)
}

func (e *floodError) Unwrap() error { return e.err }

// RetryAfter implements fserrors.RetryAfter.
func (e *floodError) RetryAfter() time.Time { return e.after.RetryAfter() }

// shouldRetry reports whether the pacer should retry err. Flood waits
// become retry-after errors, and a dead session or channel is fatal.
func shouldRetry(ctx context.Context, err error) (bool, error) {
	if fserrors.ContextError(ctx, &err) {
		return false, err
	}
	if err == nil {
		return false, nil
	}
	switch classify(err) {
	case classTransient:
		return true, err
	case classFlood:
		return false, &floodError{err: err, after: fserrors.NewErrorRetryAfter(floodWait(err))}
	case classAuth:
		if !errors.Is(err, ErrAuth) {
			err = authError("", err)
		}
		return false, fserrors.FatalError(fserrors.NoRetryError(err))
	case classChannel:
		if !errors.Is(err, ErrChannel) {
			err = channelError(0, err)
		}
		return false, fserrors.FatalError(fserrors.NoRetryError(err))
	}
	return false, err
}

// authError wraps err, a dead session, in ErrAuth with what the user
// should do about it. An empty remote is shown as a placeholder.
func authError(remote string, err error) error {
	if rpcErr, ok := tgerr.As(err); ok && rpcErr.IsOneOf(bannedTypes...) {
		return fmt.Errorf("%w (%w): the Telegram account is deactivated or banned, so this remote can't be used any more", ErrAuth, err)
	}
	if remote == "" {
		remote = "<remote>"
	}
	return fmt.Errorf("%w (%w): run \"rclone config reconnect %s:\" to log in again", ErrAuth, err, remote)
}

// channelError wraps err, an unusable channel, in ErrChannel naming the
// channel id (0 if unknown).
func channelError(channelID int64, err error) error {
	if channelID == 0 {
		return fmt.Errorf("%w (%w)", ErrChannel, err)
	}
	return fmt.Errorf("%w: channel %d (%w)", ErrChannel, channelID, err)
}
