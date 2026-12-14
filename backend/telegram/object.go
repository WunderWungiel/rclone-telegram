package telegram

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/hash"

	"github.com/WunderWungiel/rclone-telegram/backend/telegram/index"
	"github.com/WunderWungiel/rclone-telegram/backend/telegram/record"
)

// Object represents a complete file in the Telegram index.
type Object struct {
	fs     *Fs
	remote string
	mu     sync.Mutex // Serializes operations that use or replace this handle's entity.
	entry  atomic.Pointer[index.Entry]
}

func (f *Fs) object(remote string, entry index.Entry) *Object {
	o := &Object{fs: f, remote: remote}
	o.entry.Store(&entry)
	return o
}

// Fs returns the filesystem that contains the file.
func (o *Object) Fs() fs.Info { return o.fs }

// String describes the file.
func (o *Object) String() string {
	if o == nil {
		return "<nil>"
	}
	return o.remote
}

// Remote returns the path relative to the filesystem root.
func (o *Object) Remote() string { return o.remote }

// ID returns the file's record ID.
func (o *Object) ID() string { return o.entry.Load().ID }

// Size returns the file size in bytes.
func (o *Object) Size() int64 { return o.entry.Load().Size }

// ModTime returns the stored modification time, or the zero time if unset.
func (o *Object) ModTime(context.Context) time.Time {
	mt := o.entry.Load().ModTime
	if mt == 0 {
		return time.Time{}
	}
	return time.Unix(0, mt)
}

// Storable reports whether the file can be copied.
func (o *Object) Storable() bool { return true }

// Hash returns the checksum of the requested type.
func (o *Object) Hash(_ context.Context, ty hash.Type) (string, error) {
	switch ty {
	case hash.MD5:
		return o.entry.Load().MD5, nil
	case hash.SHA1:
		return o.entry.Load().SHA1, nil
	default:
		return "", hash.ErrUnsupported
	}
}

// sourceEntry resolves an object only while it still names the indexed file.
func (o *Object) sourceEntry(ctx context.Context) (index.Entry, error) {
	entry, err := o.fs.lookup(ctx, o.remote)
	if errors.Is(err, index.ErrNotFound) || (err == nil && entry.ID != o.ID()) {
		return index.Entry{}, fs.ErrorObjectNotFound
	}
	return entry, err
}

// Update replaces the file's content. The new record is committed before the
// displaced one is deleted, so readers see one complete version or the other.
func (o *Object) Update(ctx context.Context, in io.Reader, src fs.ObjectInfo, _ ...fs.OpenOption) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	entry, effect, err := o.fs.uploadWith(ctx, o.remote, in, src.Size(), src.ModTime(ctx))
	if err != nil {
		return err
	}
	o.entry.Store(&entry)
	return o.fs.s.removeEntitiesBestEffort(ctx, effect.Displaced...)
}

// Remove removes the indexed file and all of its Telegram records.
func (o *Object) Remove(ctx context.Context) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	s := o.fs.s
	m := s.begin()
	defer s.end(m)
	s.dirMu.Lock()
	defer s.dirMu.Unlock()
	return s.removeEntities(ctx, o.ID())
}

// SetModTime records the modification time in the channel journal.
func (o *Object) SetModTime(ctx context.Context, modTime time.Time) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	s := o.fs.s
	m := s.begin()
	defer s.end(m)
	s.dirMu.Lock()
	defer s.dirMu.Unlock()
	entry, err := o.sourceEntry(ctx)
	if err != nil {
		return err
	}
	_, err = s.writeJournal(ctx, m, record.Record{
		K: record.KindModTime, ID: entry.ID, ModTime: modTime.UnixNano(), Nonce: record.NewNonce(),
	})
	if err != nil {
		return err
	}
	entry.ModTime = modTime.UnixNano()
	o.entry.Store(&entry)
	return nil
}

var _ fs.Object = (*Object)(nil)
