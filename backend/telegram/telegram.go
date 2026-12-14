// Package telegram provides an rclone backend that stores files as
// documents in a private Telegram channel, through a user account.
//
// Every message the backend posts is a record (see package record), so the
// channel can always be re-indexed from scratch.
package telegram

import (
	"context"
	"errors"
	"fmt"
	"io"
	"path"
	"strings"
	"time"

	"github.com/gotd/td/tg"
	"github.com/rclone/rclone/backend/overview"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config"
	"github.com/rclone/rclone/fs/config/configmap"
	"github.com/rclone/rclone/fs/config/configstruct"
	"github.com/rclone/rclone/fs/hash"
	"github.com/rclone/rclone/fs/list"
	"github.com/rclone/rclone/lib/encoder"

	"github.com/WunderWungiel/rclone-telegram/backend/telegram/index"
	"github.com/WunderWungiel/rclone-telegram/backend/telegram/record"
)

const (
	defaultChunkSize   = 1 << 30
	defaultConcurrency = 4
	defaultEncoding    = encoder.Base | encoder.EncodeInvalidUtf8
)

// Register with Fs
func init() {
	fs.Register(&fs.RegInfo{
		Name:        "telegram",
		Description: "Telegram (files stored in a private channel)",
		NewFs:       NewFs,
		Config:      configWizard,
		Overview: &overview.BackendConfig{
			Backend:          "telegram",
			Name:             "Telegram",
			Tier:             "Tier 4",
			Maintainers:      "Third party",
			FeaturesScore:    1,
			IntegrationTests: "Yes",
			DataIntegrity:    "Hash",
			Performance:      "Medium",
			Adoption:         "Experimental",
			Docs:             "Partial",
			Security:         "Medium",
			Virtual:          false,
			Remote:           "TestTelegram:",
			Hashes:           []string{"md5", "sha1"},
			Precision:        1,
		},
		CommandHelp: []fs.CommandHelp{{
			Name:  "rebuild",
			Short: "Rebuild the local index from the channel",
			Long: `Moves the index database aside as <db>.pre-rebuild-<unix>, then
re-reads the whole channel into a fresh database and reports the counts.`,
		}, {
			Name:  "fsck",
			Short: "Check and repair the local index",
			Long: `Checks the SQLite database, lists unbound entities, incomplete files
and pending deletions, and with -o verify confirms that every indexed
message still exists. With -o fix it removes unbound and incomplete
entities and the entities whose messages are missing. Exits nonzero
when the report is not clean.`,
			Opts: map[string]string{
				"verify": "check that every indexed message still exists in the channel",
				"fix":    "remove unbound and incomplete entities and the entries whose messages are missing",
			},
		}, {
			Name:  "backup-db",
			Short: "Back up the index database",
			Long:  `Writes a consistent copy of the index database to the given path.`,
		}},
		Options: []fs.Option{{
			Name:    "api_id",
			Help:    "Telegram API id.\n\nGet one at https://my.telegram.org/apps.",
			Default: 0,
		}, {
			Name:      "api_hash",
			Help:      "Telegram API hash.\n\nGet one at https://my.telegram.org/apps.",
			Sensitive: true,
		}, {
			Name:      "phone",
			Help:      "Phone number of the Telegram account, with country code.",
			Sensitive: true,
		}, {
			Name:      "session",
			Help:      "Login session.\n\nSet automatically by rclone config.",
			Advanced:  true,
			Sensitive: true,
		}, {
			Name:    "channel_id",
			Help:    "Id of the channel that holds the files.\n\nSet by rclone config.",
			Default: int64(0),
		}, {
			Name:     "channel_access_hash",
			Help:     "Access hash of the channel.\n\nSet automatically by rclone config.",
			Default:  int64(0),
			Advanced: true,
		}, {
			Name:     "db_path",
			Help:     "Path of the local index database.\n\nLeave empty to store it in the telegram subdirectory next to the rclone config file.",
			Default:  "",
			Advanced: true,
		}, {
			Name:     "chunk_size",
			Help:     "Size of one part of a file.\n\nFiles larger than this are split into parts.",
			Default:  fs.SizeSuffix(defaultChunkSize),
			Advanced: true,
		}, {
			Name:     "upload_concurrency",
			Help:     "Number of upload pieces sent in parallel.",
			Default:  defaultConcurrency,
			Advanced: true,
		}, {
			Name:     "download_concurrency",
			Help:     "Number of parts downloaded in parallel per file.",
			Default:  defaultConcurrency,
			Advanced: true,
		}, {
			Name: "verify_uploads",
			Help: `Verify each uploaded part against Telegram's SHA-256 hashes.

This costs one upload.getFileHashes call per MiB uploaded.`,
			Default:  false,
			Advanced: true,
		}, {
			Name:     "flood_wait_max",
			Help:     "Longest Telegram flood wait to sit out.\n\nA longer wait fails the operation with a retry-after error.",
			Default:  fs.Duration(10 * time.Minute),
			Advanced: true,
		}, {
			Name:     "orphan_age",
			Help:     "Age after which parts of an unfinished upload are deleted.",
			Default:  fs.Duration(24 * time.Hour),
			Advanced: true,
		}, {
			Name:     "db_backup_interval",
			Help:     "How often to back up the index database to `<db>.bak` next to it.",
			Default:  fs.Duration(time.Hour),
			Advanced: true,
		}, {
			Name:     config.ConfigEncoding,
			Help:     config.ConfigEncodingHelp,
			Advanced: true,
			Default:  defaultEncoding,
		}},
	})
}

// Options defines the configuration for this backend
type Options struct {
	APIID               int                  `config:"api_id"`
	APIHash             string               `config:"api_hash"`
	Phone               string               `config:"phone"`
	Session             string               `config:"session"`
	ChannelID           int64                `config:"channel_id"`
	ChannelAccessHash   int64                `config:"channel_access_hash"`
	DBPath              string               `config:"db_path"`
	ChunkSize           fs.SizeSuffix        `config:"chunk_size"`
	UploadConcurrency   int                  `config:"upload_concurrency"`
	DownloadConcurrency int                  `config:"download_concurrency"`
	VerifyUploads       bool                 `config:"verify_uploads"`
	FloodWaitMax        fs.Duration          `config:"flood_wait_max"`
	OrphanAge           fs.Duration          `config:"orphan_age"`
	DBBackupInterval    fs.Duration          `config:"db_backup_interval"`
	Enc                 encoder.MultiEncoder `config:"encoding"`
}

// Fs is a view of a Telegram channel rooted at a particular directory.
type Fs struct {
	name, root string
	opt        Options
	s          *store
	features   *fs.Features
}

// NewFs opens the channel index and waits for history replay before returning.
func NewFs(ctx context.Context, name, root string, m configmap.Mapper) (fs.Fs, error) {
	opt := new(Options)
	if err := configstruct.Set(m, opt); err != nil {
		return nil, err
	}
	if opt.ChannelID == 0 {
		return nil, errors.New("telegram: channel_id is unset, run rclone config")
	}
	s, err := getStore(ctx, name, opt, m)
	if err != nil {
		return nil, err
	}
	f, err := newFsWith(ctx, name, root, opt, s)
	if f == nil {
		return nil, err
	}
	return f, err
}

func newFsWith(ctx context.Context, name, root string, opt *Options, s *store) (*Fs, error) {
	if err := s.ensureOpen(ctx); err != nil {
		return nil, err
	}
	f := &Fs{name: name, root: strings.Trim(root, "/"), opt: *opt, s: s}
	f.features = (&fs.Features{CanHaveEmptyDirectories: true}).Fill(ctx, f)
	entry, err := f.lookup(ctx, "")
	switch {
	case errors.Is(err, index.ErrNotFound):
		return f, nil // Mkdir can create a missing root.
	case err != nil:
		return nil, err
	case entry.Kind != string(record.KindDir):
		parent, _ := path.Split(f.root)
		f.root = strings.TrimSuffix(parent, "/")
		return f, fs.ErrorIsFile
	default:
		return f, nil
	}
}

// Name returns the configured remote name.
func (f *Fs) Name() string { return f.name }

// Root returns the root path in the channel.
func (f *Fs) Root() string { return f.root }

// String describes the filesystem.
func (f *Fs) String() string { return fmt.Sprintf("Telegram remote %s:%s", f.name, f.root) }

// Features returns the optional filesystem capabilities.
func (f *Fs) Features() *fs.Features { return f.features }

// Precision returns the resolution of stored modification times.
func (f *Fs) Precision() time.Duration { return time.Nanosecond }

// Hashes returns the supported checksum types.
func (f *Fs) Hashes() hash.Set { return hash.NewHashSet(hash.MD5, hash.SHA1) }

func (f *Fs) indexPath(remote string) string {
	return f.opt.Enc.FromStandardPath(path.Join(f.root, remote))
}

func (f *Fs) lookup(ctx context.Context, remote string) (index.Entry, error) {
	return f.s.ix().Lookup(ctx, f.indexPath(remote))
}

func (f *Fs) lookupDir(ctx context.Context, dir string) (index.Entry, error) {
	entry, err := f.lookup(ctx, dir)
	if errors.Is(err, index.ErrNotFound) || (err == nil && entry.Kind != string(record.KindDir)) {
		return index.Entry{}, fs.ErrorDirNotFound
	}
	return entry, err
}

func (f *Fs) dirEntry(remote string, entry index.Entry) fs.DirEntry {
	if entry.Kind == string(record.KindDir) {
		var modTime time.Time
		if entry.ModTime != 0 {
			modTime = time.Unix(0, entry.ModTime)
		}
		return fs.NewDir(remote, modTime).SetID(entry.ID).SetParentID(entry.Parent)
	}
	return f.object(remote, entry)
}

// List returns the immediate entries of dir.
func (f *Fs) List(ctx context.Context, dir string) (fs.DirEntries, error) {
	entry, err := f.lookupDir(ctx, dir)
	if err != nil {
		return nil, err
	}
	children, err := f.s.ix().Children(ctx, entry.ID)
	if err != nil {
		return nil, err
	}
	entries := make(fs.DirEntries, 0, len(children))
	for _, child := range children {
		remote := path.Join(dir, f.opt.Enc.ToStandardName(child.Name))
		entries = append(entries, f.dirEntry(remote, child))
	}
	return entries, nil
}

// ListR visits all entries below dir in batches.
func (f *Fs) ListR(ctx context.Context, dir string, callback fs.ListRCallback) error {
	entry, err := f.lookupDir(ctx, dir)
	if err != nil {
		return err
	}
	entries := list.NewHelper(callback)
	err = f.s.ix().Walk(ctx, entry.ID, func(rel string, entry index.Entry) error {
		remote := path.Join(dir, f.opt.Enc.ToStandardPath(rel))
		return entries.Add(f.dirEntry(remote, entry))
	})
	if err != nil {
		return err
	}
	return entries.Flush()
}

// NewObject finds a complete file at remote.
func (f *Fs) NewObject(ctx context.Context, remote string) (fs.Object, error) {
	entry, err := f.lookup(ctx, remote)
	switch {
	case errors.Is(err, index.ErrNotFound):
		return nil, fs.ErrorObjectNotFound
	case err != nil:
		return nil, err
	case entry.Kind == string(record.KindDir):
		return nil, fs.ErrorIsDir
	default:
		return f.object(remote, entry), nil
	}
}

// Put uploads a file of known size.
func (f *Fs) Put(ctx context.Context, in io.Reader, src fs.ObjectInfo, options ...fs.OpenOption) (fs.Object, error) {
	return f.put(ctx, in, src, src.Size(), options...)
}

// PutStream uploads a file whose size is not known in advance.
func (f *Fs) PutStream(ctx context.Context, in io.Reader, src fs.ObjectInfo, options ...fs.OpenOption) (fs.Object, error) {
	return f.put(ctx, in, src, -1, options...)
}

func (f *Fs) put(ctx context.Context, in io.Reader, src fs.ObjectInfo, size int64, _ ...fs.OpenOption) (fs.Object, error) {
	remote := src.Remote()
	existing, err := f.NewObject(ctx, remote)
	switch {
	case err == nil:
		if err := existing.Update(ctx, in, src); err != nil {
			return nil, err
		}
		return existing, nil
	case !errors.Is(err, fs.ErrorObjectNotFound):
		return nil, err
	}
	entry, effect, err := f.uploadWith(ctx, remote, in, size, src.ModTime(ctx))
	if err != nil {
		return nil, err
	}
	if err := f.s.removeEntitiesBestEffort(ctx, effect.Displaced...); err != nil {
		return nil, err
	}
	return f.object(remote, entry), nil
}

func (f *Fs) uploadWith(ctx context.Context, remote string, in io.Reader, size int64, modTime time.Time) (index.Entry, index.Effect, error) {
	parent := path.Dir(remote)
	if parent == "." {
		parent = ""
	}
	if err := f.Mkdir(ctx, parent); err != nil {
		return index.Entry{}, index.Effect{}, err
	}
	parentEntry, err := f.lookupDir(ctx, parent)
	if err != nil {
		return index.Entry{}, index.Effect{}, err
	}
	name := f.opt.Enc.FromStandardName(path.Base(remote))
	return f.s.uploadWith(ctx, parentEntry.ID, name, in, size, modTime)
}

// Mkdir creates each missing directory from the channel root to dir.
func (f *Fs) Mkdir(ctx context.Context, dir string) error {
	m := f.s.begin()
	defer f.s.end(m)
	f.s.dirMu.Lock()
	defer f.s.dirMu.Unlock()
	return f.s.mkdirLocked(ctx, m, f.indexPath(dir))
}

// mkdirLocked creates an encoded path while the caller holds dirMu.
func (s *store) mkdirLocked(ctx context.Context, m *mutation, encoded string) error {
	if encoded == "" {
		return nil
	}
	parent := record.RootID
	for name := range strings.SplitSeq(encoded, "/") {
		entry, err := s.ix().Child(ctx, parent, name)
		if err == nil {
			if entry.Kind != string(record.KindDir) {
				return fs.ErrorIsFile
			}
			parent = entry.ID
			continue
		}
		if !errors.Is(err, index.ErrNotFound) {
			return err
		}
		rec := record.Record{
			K: record.KindDir, ID: record.NewID(), Parent: parent, Name: name,
			ModTime: time.Now().UnixNano(), Nonce: record.NewNonce(),
		}
		if _, err := s.writeJournal(ctx, m, rec); err != nil {
			return err
		}
		parent = rec.ID
	}
	return nil
}

// Rmdir removes an empty directory and its Telegram records.
func (f *Fs) Rmdir(ctx context.Context, dir string) error {
	m := f.s.begin()
	defer f.s.end(m)
	f.s.dirMu.Lock()
	defer f.s.dirMu.Unlock()

	entry, err := f.lookupDir(ctx, dir)
	if err != nil {
		return err
	}
	if entry.ID == record.RootID {
		return errors.New("telegram: cannot remove the channel root")
	}
	err = f.s.removeEntities(ctx, entry.ID)
	if errors.Is(err, index.ErrNotEmpty) {
		return fs.ErrorDirectoryNotEmpty
	}
	return err
}

// mutationTarget resolves or creates the parent of an encoded destination.
func (s *store) mutationTarget(ctx context.Context, m *mutation, encoded string) (index.Entry, string, error) {
	parent, name := path.Split(encoded)
	parent = strings.TrimSuffix(parent, "/")
	if err := s.mkdirLocked(ctx, m, parent); err != nil {
		return index.Entry{}, "", err
	}
	entry, err := s.ix().Lookup(ctx, parent)
	return entry, name, err
}

func (s *store) checkFileTarget(ctx context.Context, parent, name string) error {
	entry, err := s.ix().Child(ctx, parent, name)
	if errors.Is(err, index.ErrNotFound) {
		return nil
	}
	if err == nil && entry.Kind == string(record.KindDir) {
		return fs.ErrorIsDir
	}
	return err
}

// writeJournal sends and applies a text record within the caller's mutation.
func (s *store) writeJournal(ctx context.Context, m *mutation, rec record.Record) (index.Effect, error) {
	if err := s.checkMessage(rec); err != nil {
		return index.Effect{}, err
	}
	msg, err := s.send(ctx, m, rec, nil)
	if err != nil {
		return index.Effect{}, err
	}
	return s.applySent(ctx, msg)
}

func (s *store) applySent(ctx context.Context, msg index.Msg) (index.Effect, error) {
	effect, err := s.apply(ctx, msg)
	if err != nil {
		return index.Effect{}, errors.Join(err, s.discardSent(ctx, msg.ID))
	}
	return effect, nil
}

// Copy creates a new file using the source's existing Telegram documents.
func (f *Fs) Copy(ctx context.Context, src fs.Object, remote string) (fs.Object, error) {
	o, ok := src.(*Object)
	if !ok || o.fs.s != f.s {
		return nil, fs.ErrorCantCopy
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	s := f.s
	m := s.begin()
	defer s.end(m)
	s.dirMu.Lock()
	defer s.dirMu.Unlock()

	entry, err := o.sourceEntry(ctx)
	if err != nil {
		return nil, err
	}
	parent, name, err := s.mutationTarget(ctx, m, f.indexPath(remote))
	if err != nil {
		return nil, err
	}
	if err := s.checkFileTarget(ctx, parent.ID, name); err != nil {
		return nil, err
	}
	if parent.ID == entry.Parent && name == entry.Name {
		return f.object(remote, entry), nil
	}
	fid := record.NewID()
	var effect index.Effect
	if entry.Size == 0 {
		effect, err = s.writeJournal(ctx, m, record.Record{
			K: record.KindEmpty, ID: fid, Parent: parent.ID, Name: name, ModTime: entry.ModTime,
			MD5: entry.MD5, SHA1: entry.SHA1, Nonce: record.NewNonce(),
		})
	} else {
		effect, err = s.copyParts(ctx, m, fid, entry, parent.ID, name)
	}
	if err != nil {
		return nil, err
	}
	if effect.Bound != fid {
		return nil, errors.New("telegram: copy lost its binding")
	}
	if err := s.removeEntitiesBestEffort(ctx, effect.Displaced...); err != nil {
		return nil, err
	}
	entry.ID, entry.Parent, entry.Name = fid, parent.ID, name
	return f.object(remote, entry), nil
}

func (s *store) copyParts(ctx context.Context, m *mutation, fid string, src index.Entry, parent, name string) (effect index.Effect, err error) {
	parts, err := s.ix().Parts(ctx, src.ID)
	if err != nil {
		return index.Effect{}, err
	}
	if len(parts) == 0 {
		return index.Effect{}, fmt.Errorf("%w: no parts for %q, run rclone backend fsck", ErrDataMissing, src.Name)
	}
	last := parts[len(parts)-1]
	completion := record.Record{
		K: record.KindPart, ID: fid, Index: last.Idx, Count: len(parts), Offset: last.Offset, PartSize: last.Size,
		Parent: parent, Name: name, Size: src.Size, ModTime: src.ModTime, MD5: src.MD5, SHA1: src.SHA1,
	}
	if err := s.checkCaption(completion); err != nil {
		return index.Effect{}, err
	}
	success := false
	defer s.cleanupIncompleteFile(ctx, fid, &success, &err)
	for i, part := range parts {
		rec := record.Record{K: record.KindPart, ID: fid, Index: part.Idx, Offset: part.Offset, PartSize: part.Size}
		if i == len(parts)-1 {
			rec = completion
		}
		msg, err := s.sendCopyPart(ctx, m, rec, part)
		if err != nil {
			return index.Effect{}, err
		}
		if msg.Doc == nil || msg.Doc.ID != part.Doc.ID || msg.Doc.Size != part.Size {
			return index.Effect{}, errors.Join(errors.New("telegram: copy returned an unexpected document"), s.discardSent(ctx, msg.ID))
		}
		effect, err = s.applySent(ctx, msg)
		if err != nil {
			return index.Effect{}, err
		}
	}
	if effect.Bound != fid {
		return index.Effect{}, errors.New("telegram: copy lost its binding")
	}
	success = true
	return effect, nil
}

func (s *store) sendCopyPart(ctx context.Context, m *mutation, rec record.Record, part index.Part) (index.Msg, error) {
	doc := &tg.InputDocument{ID: part.Doc.ID, AccessHash: part.Doc.AccessHash, FileReference: part.Doc.FileRef}
	media := &tg.InputMediaDocument{ID: doc}
	msg, err := s.send(ctx, m, rec, media)
	if classify(err) != classFileRef {
		return msg, err
	}
	part, err = s.refreshPart(ctx, part)
	if err != nil {
		return index.Msg{}, err
	}
	doc.FileReference = part.Doc.FileRef
	return s.send(ctx, m, rec, media)
}

// Move renames a file, replacing the destination file if it exists.
func (f *Fs) Move(ctx context.Context, src fs.Object, remote string) (fs.Object, error) {
	o, ok := src.(*Object)
	if !ok || o.fs.s != f.s {
		return nil, fs.ErrorCantMove
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	s := f.s
	m := s.begin()
	defer s.end(m)
	s.dirMu.Lock()
	defer s.dirMu.Unlock()

	entry, err := o.sourceEntry(ctx)
	if err != nil {
		return nil, err
	}
	parent, name, err := s.mutationTarget(ctx, m, f.indexPath(remote))
	if err != nil {
		return nil, err
	}
	if parent.ID == entry.Parent && name == entry.Name {
		return f.object(remote, entry), nil
	}
	if err := s.checkFileTarget(ctx, parent.ID, name); err != nil {
		return nil, err
	}
	if err := s.moveEntity(ctx, m, entry.ID, parent.ID, name); err != nil {
		return nil, err
	}
	entry.Parent, entry.Name = parent.ID, name
	return f.object(remote, entry), nil
}

func (s *store) moveEntity(ctx context.Context, m *mutation, id, parent, name string) error {
	effect, err := s.writeJournal(ctx, m, record.Record{
		K: record.KindMove, ID: id, Parent: parent, Name: name, Nonce: record.NewNonce(),
	})
	if err != nil {
		return err
	}
	if effect.Bound != id {
		return errors.New("telegram: move lost its binding")
	}
	return s.removeEntitiesBestEffort(ctx, effect.Displaced...)
}

// DirMove renames a subtree without rewriting the records of its children.
func (f *Fs) DirMove(ctx context.Context, src fs.Fs, srcRemote, dstRemote string) error {
	srcFs, ok := src.(*Fs)
	if !ok || srcFs.s != f.s {
		return fs.ErrorCantDirMove
	}
	s := f.s
	m := s.begin()
	defer s.end(m)
	s.dirMu.Lock()
	defer s.dirMu.Unlock()

	dst := f.indexPath(dstRemote)
	if _, err := s.ix().Lookup(ctx, dst); !errors.Is(err, index.ErrNotFound) {
		if err == nil {
			return fs.ErrorDirExists
		}
		return err
	}
	entry, err := srcFs.lookupDir(ctx, srcRemote)
	if err != nil {
		return err
	}
	if entry.ID == record.RootID || strings.HasPrefix(dst, srcFs.indexPath(srcRemote)+"/") {
		return fs.ErrorCantDirMove
	}
	parent, name, err := s.mutationTarget(ctx, m, dst)
	if err != nil {
		return err
	}
	return s.moveEntity(ctx, m, entry.ID, parent.ID, name)
}

// Purge removes a subtree and deletes its queued messages from Telegram.
func (f *Fs) Purge(ctx context.Context, dir string) error {
	s := f.s
	m := s.begin()
	defer s.end(m)
	s.dirMu.Lock()
	defer s.dirMu.Unlock()

	entry, err := f.lookupDir(ctx, dir)
	if errors.Is(err, fs.ErrorDirNotFound) {
		// An earlier purge can have removed the subtree and left its messages queued.
		if deleteErr := s.flushDeletes(ctx); deleteErr != nil {
			return deleteErr
		}
	}
	if err != nil {
		return err
	}
	if err := s.ix().RemoveSubtree(ctx, entry.ID); err != nil {
		return err
	}
	return s.flushDeletes(ctx)
}

// About reports the bytes and object count recorded in the index.
func (f *Fs) About(ctx context.Context) (*fs.Usage, error) {
	used, objects, err := f.s.ix().Usage(ctx)
	if err != nil {
		return nil, err
	}
	return &fs.Usage{Used: fs.NewUsageValue(used), Objects: fs.NewUsageValue(objects)}, nil
}

// Shutdown flushes the checkpoint for this shared store.
func (f *Fs) Shutdown(ctx context.Context) error {
	return f.s.saveCheckpoint(ctx, true)
}

var (
	_ fs.Fs          = (*Fs)(nil)
	_ fs.ListRer     = (*Fs)(nil)
	_ fs.PutStreamer = (*Fs)(nil)
	_ fs.Copier      = (*Fs)(nil)
	_ fs.Mover       = (*Fs)(nil)
	_ fs.DirMover    = (*Fs)(nil)
	_ fs.Purger      = (*Fs)(nil)
	_ fs.Abouter     = (*Fs)(nil)
	_ fs.Shutdowner  = (*Fs)(nil)
)
