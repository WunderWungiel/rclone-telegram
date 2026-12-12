// Package index is the local SQLite index of a telegram channel. It is
// derived entirely from the channel's records by Apply, so it can always
// be rebuilt from the channel.
package index

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/WunderWungiel/rclone-telegram/backend/telegram/record"

	_ "modernc.org/sqlite" // database/sql driver "sqlite"
)

// Errors returned by the index.
var (
	ErrNotFound     = errors.New("telegram: index: not found")
	ErrNotEmpty     = errors.New("telegram: index: directory not empty")
	ErrWrongChannel = errors.New("telegram: index: database belongs to another channel")
)

// Kinds of entities.
const (
	kindDir  = "d"
	kindFile = "f"
)

// Index is an open index database. It is safe for concurrent use.
type Index struct {
	db *sql.DB
}

// Doc is the Telegram document holding one part.
type Doc struct {
	ID, AccessHash int64
	FileRef        []byte
	DC             int
	Size           int64
}

// Msg is one channel message carrying a record. Date is unix seconds.
type Msg struct {
	ID   int
	Date int64
	Rec  record.Record
	Doc  *Doc
}

// Effect is what applying a message changed: the entity it bound, and the
// entities it pushed out of their binding.
type Effect struct {
	Bound     string
	Displaced []string
}

// Entry is a file ("f") or directory ("d"). Parent and Name are empty
// when the entity is unbound, and for the root.
type Entry struct {
	ID, Kind, Parent, Name string
	Size, ModTime          int64
	MD5, SHA1              string
}

// Part is one part of a file.
type Part struct {
	MsgID, Idx   int
	Offset, Size int64
	Doc          Doc
}

// Open opens or creates the index at path for the channel channelID.
func Open(path string, channelID int64) (*Index, error) {
	dsn, err := fileURI(path)
	if err != nil {
		return nil, fmt.Errorf("telegram: index: open: %w", err)
	}
	db, err := sql.Open("sqlite", dsn+dsnPragmas)
	if err != nil {
		return nil, fmt.Errorf("telegram: index: open: %w", err)
	}
	ix := &Index{db: db}
	if err := ix.init(context.Background(), channelID); err != nil {
		_ = db.Close()
		return nil, err
	}
	return ix, nil
}

// fileURI returns path as an SQLite file: URI, percent-escaped so that
// characters such as '?', '#' and '%' in the path are not taken as the
// start of the query or fragment.
func fileURI(path string) (string, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	p := filepath.ToSlash(abs)
	if !strings.HasPrefix(p, "/") {
		p = "/" + p // Windows: C:/x -> /C:/x
	}
	return "file://" + (&url.URL{Path: p}).EscapedPath(), nil
}

func (ix *Index) init(ctx context.Context, channelID int64) error {
	return ix.tx(ctx, func(tx *sql.Tx) error {
		for _, stmt := range schema {
			if _, err := tx.ExecContext(ctx, stmt); err != nil {
				return fmt.Errorf("telegram: index: schema: %w", err)
			}
		}
		if _, err := tx.ExecContext(ctx, `INSERT OR IGNORE INTO entities(id, kind) VALUES(?, ?)`, record.RootID, kindDir); err != nil {
			return err
		}
		ch := strconv.FormatInt(channelID, 10)
		for k, want := range map[string]string{"schema_version": schemaVersion, "channel_id": ch} {
			var got string
			err := tx.QueryRowContext(ctx, `SELECT v FROM meta WHERE k = ?`, k).Scan(&got)
			switch {
			case errors.Is(err, sql.ErrNoRows):
				if _, err := tx.ExecContext(ctx, `INSERT INTO meta(k, v) VALUES(?, ?)`, k, want); err != nil {
					return err
				}
			case err != nil:
				return err
			case got != want && k == "channel_id":
				return fmt.Errorf("%w: database has %s, config has %s", ErrWrongChannel, got, want)
			case got != want:
				return fmt.Errorf("telegram: index: unsupported schema version %s", got)
			}
		}
		return nil
	})
}

// Close closes the database.
func (ix *Index) Close() error { return ix.db.Close() }

// tx runs fn in a write transaction (BEGIN IMMEDIATE, per the DSN).
func (ix *Index) tx(ctx context.Context, fn func(*sql.Tx) error) error {
	tx, err := ix.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	if err := fn(tx); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}

// querier is satisfied by *sql.DB and *sql.Tx.
type querier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

const entryCols = `id, kind, COALESCE(parent, ''), COALESCE(name, ''), size, mtime, md5, sha1`

func scanEntry(s interface{ Scan(...any) error }) (Entry, error) {
	var e Entry
	err := s.Scan(&e.ID, &e.Kind, &e.Parent, &e.Name, &e.Size, &e.ModTime, &e.MD5, &e.SHA1)
	if errors.Is(err, sql.ErrNoRows) {
		err = ErrNotFound
	}
	return e, err
}

func queryEntries(ctx context.Context, q querier, query string, args ...any) ([]Entry, error) {
	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []Entry
	for rows.Next() {
		e, err := scanEntry(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// Lookup finds the visible entry at path, relative to the root. "" is
// the root.
func (ix *Index) Lookup(ctx context.Context, path string) (Entry, error) {
	cur, err := scanEntry(ix.db.QueryRowContext(ctx, `SELECT `+entryCols+` FROM entities WHERE id = ?`, record.RootID))
	if err != nil {
		return Entry{}, err
	}
	path = strings.Trim(path, "/")
	if path == "" {
		return cur, nil
	}
	for seg := range strings.SplitSeq(path, "/") {
		if cur.Kind != kindDir {
			return Entry{}, ErrNotFound
		}
		if cur, err = ix.Child(ctx, cur.ID, seg); err != nil {
			return Entry{}, err
		}
	}
	return cur, nil
}

// Child finds the visible entry name in the directory parentID.
func (ix *Index) Child(ctx context.Context, parentID, name string) (Entry, error) {
	return scanEntry(ix.db.QueryRowContext(ctx,
		`SELECT `+entryCols+` FROM entities WHERE parent = ? AND name = ? AND (kind = 'd' OR complete = 1)`,
		parentID, name))
}

// Children lists the visible entries of the directory dirID, by name.
func (ix *Index) Children(ctx context.Context, dirID string) ([]Entry, error) {
	return queryEntries(ctx, ix.db,
		`SELECT `+entryCols+` FROM entities WHERE parent = ? AND (kind = 'd' OR complete = 1) ORDER BY name`,
		dirID)
}

// Walk calls fn for every visible entry below dirID, depth first, with
// its path relative to dirID. A directory is visited before its
// contents. An error from fn stops the walk and is returned.
func (ix *Index) Walk(ctx context.Context, dirID string, fn func(rel string, e Entry) error) error {
	return ix.walk(ctx, dirID, "", fn)
}

func (ix *Index) walk(ctx context.Context, dirID, prefix string, fn func(string, Entry) error) error {
	children, err := ix.Children(ctx, dirID)
	if err != nil {
		return err
	}
	for _, e := range children {
		rel := prefix + e.Name
		if err := fn(rel, e); err != nil {
			return err
		}
		if e.Kind == kindDir {
			if err := ix.walk(ctx, e.ID, rel+"/", fn); err != nil {
				return err
			}
		}
	}
	return nil
}

// Parts returns the parts of the file fid, ordered by index.
func (ix *Index) Parts(ctx context.Context, fid string) ([]Part, error) {
	rows, err := ix.db.QueryContext(ctx, `
		SELECT p.msg_id, p.idx, p."offset", p.size, p.doc_id, p.access_hash, p.file_ref, p.dc_id
		FROM parts p JOIN entities e ON e.id = p.fid
		WHERE p.fid = ? AND p.idx < e.nparts ORDER BY p.idx`, fid)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []Part
	for rows.Next() {
		var p Part
		if err := rows.Scan(&p.MsgID, &p.Idx, &p.Offset, &p.Size, &p.Doc.ID, &p.Doc.AccessHash, &p.Doc.FileRef, &p.Doc.DC); err != nil {
			return nil, err
		}
		p.Doc.Size = p.Size
		out = append(out, p)
	}
	return out, rows.Err()
}

// SetFileRef stores a refreshed file reference for the part in msgID.
func (ix *Index) SetFileRef(ctx context.Context, msgID int, ref []byte) error {
	res, err := ix.db.ExecContext(ctx, `UPDATE parts SET file_ref = ? WHERE msg_id = ?`, ref, msgID)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

// Usage returns the total size and the number of complete files, bound
// or not (both occupy the channel).
func (ix *Index) Usage(ctx context.Context) (bytes, objects int64, err error) {
	err = ix.db.QueryRowContext(ctx,
		`SELECT COALESCE(SUM(size), 0), COUNT(*) FROM entities WHERE kind = 'f' AND complete = 1`).Scan(&bytes, &objects)
	return bytes, objects, err
}

// queueEntities deletes the entities ids with their parts and moves all
// their messages into pending_deletes.
func queueEntities(ctx context.Context, tx *sql.Tx, ids []string) error {
	now := time.Now().Unix()
	for _, id := range ids {
		for _, q := range []struct {
			query string
			args  []any
		}{
			{`INSERT OR IGNORE INTO pending_deletes(msg_id, queued_at) SELECT msg_id, ? FROM msgs WHERE entity = ?`, []any{now, id}},
			{`DELETE FROM msgs WHERE entity = ?`, []any{id}},
			{`DELETE FROM parts WHERE fid = ?`, []any{id}},
			{`DELETE FROM entities WHERE id = ?`, []any{id}},
		} {
			if _, err := tx.ExecContext(ctx, q.query, q.args...); err != nil {
				return err
			}
		}
	}
	return nil
}

// RemoveEntity removes a file, or an empty directory (else ErrNotEmpty),
// and queues all of its messages for deletion.
func (ix *Index) RemoveEntity(ctx context.Context, id string) error {
	if id == record.RootID {
		return errors.New("telegram: index: cannot remove the root")
	}
	return ix.tx(ctx, func(tx *sql.Tx) error {
		var kind string
		err := tx.QueryRowContext(ctx, `SELECT kind FROM entities WHERE id = ?`, id).Scan(&kind)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		if kind == kindDir {
			var n int
			if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM entities WHERE parent = ?`, id).Scan(&n); err != nil {
				return err
			}
			if n > 0 {
				return ErrNotEmpty
			}
		}
		return queueEntities(ctx, tx, []string{id})
	})
}

// RemoveSubtree removes the directory dirID and everything bound below
// it, and queues all of their messages for deletion. The root's own row
// is never removed, only its contents.
func (ix *Index) RemoveSubtree(ctx context.Context, dirID string) error {
	return ix.tx(ctx, func(tx *sql.Tx) error {
		var kind string
		err := tx.QueryRowContext(ctx, `SELECT kind FROM entities WHERE id = ?`, dirID).Scan(&kind)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		if kind != kindDir {
			return fmt.Errorf("telegram: index: %s is not a directory", dirID)
		}
		rows, err := tx.QueryContext(ctx, `
			WITH RECURSIVE sub(id) AS (
				SELECT id FROM entities WHERE parent = ?
				UNION
				SELECT e.id FROM entities e JOIN sub ON e.parent = sub.id)
			SELECT id FROM sub`, dirID)
		if err != nil {
			return err
		}
		var ids []string
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				_ = rows.Close()
				return err
			}
			ids = append(ids, id)
		}
		if err := rows.Close(); err != nil {
			return err
		}
		if err := rows.Err(); err != nil {
			return err
		}
		if dirID != record.RootID {
			ids = append(ids, dirID)
		}
		return queueEntities(ctx, tx, ids)
	})
}

func queryInts(ctx context.Context, q querier, query string, args ...any) ([]int, error) {
	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []int
	for rows.Next() {
		var n int
		if err := rows.Scan(&n); err != nil {
			return nil, err
		}
		out = append(out, n)
	}
	return out, rows.Err()
}

// QueueDelete marks one message for deletion without needing an entity, so
// that Apply skips it and a failed upload cannot be re-indexed.
func (ix *Index) QueueDelete(ctx context.Context, msgID int) error {
	return ix.tx(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx,
			`INSERT OR IGNORE INTO pending_deletes(msg_id, queued_at) VALUES(?, ?)`,
			msgID, time.Now().Unix())
		return err
	})
}

// PendingDeletes returns up to limit message ids queued for deletion,
// ascending.
func (ix *Index) PendingDeletes(ctx context.Context, limit int) ([]int, error) {
	return queryInts(ctx, ix.db, `SELECT msg_id FROM pending_deletes ORDER BY msg_id LIMIT ?`, limit)
}

// AckDeleted removes ids, deleted from the channel, from the queue.
func (ix *Index) AckDeleted(ctx context.Context, ids []int) error {
	return ix.tx(ctx, func(tx *sql.Tx) error {
		for _, id := range ids {
			if _, err := tx.ExecContext(ctx, `DELETE FROM pending_deletes WHERE msg_id = ?`, id); err != nil {
				return err
			}
		}
		return nil
	})
}

// GetMeta returns the meta value k, or ErrNotFound.
func (ix *Index) GetMeta(ctx context.Context, k string) (string, error) {
	var v string
	err := ix.db.QueryRowContext(ctx, `SELECT v FROM meta WHERE k = ?`, k).Scan(&v)
	if errors.Is(err, sql.ErrNoRows) {
		return "", ErrNotFound
	}
	return v, err
}

// SetMeta sets the meta value k.
func (ix *Index) SetMeta(ctx context.Context, k, v string) error {
	_, err := ix.db.ExecContext(ctx, `INSERT INTO meta(k, v) VALUES(?, ?) ON CONFLICT(k) DO UPDATE SET v = excluded.v`, k, v)
	return err
}

func (ix *Index) metaInt(ctx context.Context, k string) (int, error) {
	v, err := ix.GetMeta(ctx, k)
	if errors.Is(err, ErrNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	return strconv.Atoi(v)
}

// MaxApplied returns the highest message id ever applied, 0 if none.
func (ix *Index) MaxApplied(ctx context.Context) (int, error) {
	return ix.metaInt(ctx, "max_applied")
}

// Checkpoint returns the persisted checkpoint, 0 if none.
func (ix *Index) Checkpoint(ctx context.Context) (int, error) {
	return ix.metaInt(ctx, "checkpoint")
}

// SetCheckpoint persists the checkpoint.
func (ix *Index) SetCheckpoint(ctx context.Context, id int) error {
	return ix.SetMeta(ctx, "checkpoint", strconv.Itoa(id))
}

// Unbound lists the directories and complete files that are not bound
// to a name (displaced, or whose parent did not exist), by id.
func (ix *Index) Unbound(ctx context.Context) ([]Entry, error) {
	return queryEntries(ctx, ix.db,
		`SELECT `+entryCols+` FROM entities WHERE parent IS NULL AND id <> ? AND (kind = 'd' OR complete = 1) ORDER BY id`,
		record.RootID)
}

// Incomplete returns the ids of incomplete files whose newest part
// message is dated before olderThan (unix seconds), by id.
func (ix *Index) Incomplete(ctx context.Context, olderThan int64) ([]string, error) {
	rows, err := ix.db.QueryContext(ctx, `
		SELECT e.id FROM entities e JOIN msgs m ON m.entity = e.id AND m.kind = 'p'
		WHERE e.kind = 'f' AND e.complete = 0
		GROUP BY e.id HAVING MAX(m.date) < ? ORDER BY e.id`, olderThan)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, rows.Err()
}

// OwnerOf returns the entity owning the message msgID, or ErrNotFound.
func (ix *Index) OwnerOf(ctx context.Context, msgID int) (string, error) {
	var id string
	err := ix.db.QueryRowContext(ctx, `SELECT entity FROM msgs WHERE msg_id = ?`, msgID).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return "", ErrNotFound
	}
	return id, err
}

// ForEachMsg calls fn for every indexed message id, ascending. An error
// from fn stops the iteration and is returned.
func (ix *Index) ForEachMsg(ctx context.Context, fn func(id int) error) error {
	const page = 1000
	last := 0
	for {
		ids, err := queryInts(ctx, ix.db, `SELECT msg_id FROM msgs WHERE msg_id > ? ORDER BY msg_id LIMIT ?`, last, page)
		if err != nil {
			return err
		}
		for _, id := range ids {
			if err := fn(id); err != nil {
				return err
			}
		}
		if len(ids) < page {
			return nil
		}
		last = ids[len(ids)-1]
	}
}

// IntegrityCheck runs SQLite's integrity check.
func (ix *Index) IntegrityCheck(ctx context.Context) error {
	rows, err := ix.db.QueryContext(ctx, `PRAGMA integrity_check`)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	var problems []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			return err
		}
		if s != "ok" {
			problems = append(problems, s)
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if len(problems) > 0 {
		return fmt.Errorf("telegram: index: integrity check: %s", strings.Join(problems, "; "))
	}
	return nil
}

// Backup writes a consistent copy of the database to dst: VACUUM INTO
// dst.tmp, fsync, then rename over dst.
func (ix *Index) Backup(ctx context.Context, dst string) error {
	tmp := dst + ".tmp"
	if err := os.Remove(tmp); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if _, err := ix.db.ExecContext(ctx, `VACUUM INTO ?`, tmp); err != nil {
		return fmt.Errorf("telegram: index: backup: %w", err)
	}
	if err := syncPath(tmp); err != nil {
		return err
	}
	if err := os.Rename(tmp, dst); err != nil {
		return err
	}
	_ = syncPath(filepath.Dir(dst)) // best effort: not supported on every OS
	return nil
}

func syncPath(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}
