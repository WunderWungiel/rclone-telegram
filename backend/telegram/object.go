package telegram

import (
	"context"
	"io"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/hash"

	"github.com/WunderWungiel/rclone-telegram/backend/telegram/index"
)

// Object represents a complete file in the Telegram index.
type Object struct {
	fs            *Fs
	remote, id    string
	size, modTime int64
	md5, sha1     string
}

func (f *Fs) object(remote string, entry index.Entry) *Object {
	return &Object{
		fs: f, remote: remote, id: entry.ID, size: entry.Size,
		modTime: entry.ModTime, md5: entry.MD5, sha1: entry.SHA1,
	}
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
func (o *Object) ID() string { return o.id }

// Size returns the file size in bytes.
func (o *Object) Size() int64 { return o.size }

// ModTime returns the stored modification time.
func (o *Object) ModTime(context.Context) time.Time { return time.Unix(0, o.modTime) }

// Storable reports whether the file can be copied.
func (o *Object) Storable() bool { return true }

// Hash returns the checksum of the requested type.
func (o *Object) Hash(_ context.Context, ty hash.Type) (string, error) {
	switch ty {
	case hash.MD5:
		return o.md5, nil
	case hash.SHA1:
		return o.sha1, nil
	default:
		return "", hash.ErrUnsupported
	}
}

// Open implements fs.Object. Download support is added by Task 9.
func (o *Object) Open(context.Context, ...fs.OpenOption) (io.ReadCloser, error) {
	return nil, fs.ErrorNotImplemented
}

// Update replaces the file's content. The new record is committed before the
// displaced one is deleted, so readers see one complete version or the other.
func (o *Object) Update(ctx context.Context, in io.Reader, src fs.ObjectInfo, _ ...fs.OpenOption) error {
	entry, effect, err := o.fs.uploadWith(ctx, o.remote, in, src.Size(), src.ModTime(ctx))
	if err != nil {
		return err
	}
	o.id, o.size, o.modTime, o.md5, o.sha1 = entry.ID, entry.Size, entry.ModTime, entry.MD5, entry.SHA1
	if len(effect.Displaced) > 0 {
		return o.fs.s.removeEntities(ctx, effect.Displaced...)
	}
	return nil
}

// Remove implements fs.Object. File removal is added by Task 10.
func (o *Object) Remove(context.Context) error { return fs.ErrorNotImplemented }

// SetModTime implements fs.Object. Modtime updates are added by Task 10.
func (o *Object) SetModTime(context.Context, time.Time) error { return fs.ErrorNotImplemented }

var _ fs.Object = (*Object)(nil)
