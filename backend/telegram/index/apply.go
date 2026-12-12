package index

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"

	"github.com/WunderWungiel/rclone-telegram/backend/telegram/record"
)

// ErrBadRecord is returned by Apply for a message it cannot index: a
// record that fails validation, a part without a document, or a record
// whose id names an entity of the other kind. Nothing is recorded;
// callers count such messages and go on.
var ErrBadRecord = errors.New("telegram: index: bad record")

// genesisOwner owns the genesis messages in msgs. It is not an entity,
// so no entity removal ever queues them.
const genesisOwner = "genesis"

// maxDepth bounds the walk up a parent chain.
const maxDepth = 10000

// Apply indexes one message by the design spec's rules 1-8, in one
// transaction. It is idempotent: a message already indexed, or queued
// for deletion, changes nothing and gives an empty Effect. Applied in
// ascending message id order, a set of messages always gives the same
// index; bindings are resolved by message id, so out-of-order
// application of independent mutations gives the same result too.
func (ix *Index) Apply(ctx context.Context, m Msg) (Effect, error) {
	if err := m.Rec.Validate(); err != nil {
		return Effect{}, fmt.Errorf("%w: msg %d: %v", ErrBadRecord, m.ID, err)
	}
	if m.ID <= 0 {
		return Effect{}, fmt.Errorf("%w: msg id %d", ErrBadRecord, m.ID)
	}
	if m.Rec.K == record.KindPart && m.Doc == nil {
		return Effect{}, fmt.Errorf("%w: msg %d: part without a document", ErrBadRecord, m.ID)
	}
	var eff Effect
	err := ix.tx(ctx, func(tx *sql.Tx) error {
		eff = Effect{}
		a := applier{ctx: ctx, tx: tx, m: m, eff: &eff}
		return a.apply()
	})
	if err != nil {
		return Effect{}, err
	}
	return eff, nil
}

type applier struct {
	ctx context.Context
	tx  *sql.Tx
	m   Msg
	eff *Effect
}

// entity is the row of an entity, as Apply needs it.
type entity struct {
	kind              string
	bound             bool
	version, mtVer    int
	complete          bool
	nparts, lastMsg   int
	wantParent, wantN string
}

func (a *applier) exec(query string, args ...any) error {
	_, err := a.tx.ExecContext(a.ctx, query, args...)
	return err
}

// get returns the entity id, or ok=false.
func (a *applier) get(id string) (e entity, ok bool, err error) {
	var parent sql.NullString
	err = a.tx.QueryRowContext(a.ctx, `
		SELECT kind, parent, version, mt_version, complete, nparts, last_msg,
			COALESCE(want_parent, ''), COALESCE(want_name, '')
		FROM entities WHERE id = ?`, id).Scan(
		&e.kind, &parent, &e.version, &e.mtVer, &e.complete, &e.nparts, &e.lastMsg, &e.wantParent, &e.wantN)
	if errors.Is(err, sql.ErrNoRows) {
		return e, false, nil
	}
	e.bound = parent.Valid
	return e, err == nil, err
}

func (a *applier) apply() error {
	var seen int
	err := a.tx.QueryRowContext(a.ctx, `
		SELECT (SELECT COUNT(*) FROM msgs WHERE msg_id = ?) + (SELECT COUNT(*) FROM pending_deletes WHERE msg_id = ?)`,
		a.m.ID, a.m.ID).Scan(&seen)
	if err != nil {
		return err
	}
	if seen > 0 { // rule 1
		return nil
	}
	r := a.m.Rec
	owner := r.ID
	switch r.K {
	case record.KindGenesis:
		owner = genesisOwner
		err = a.exec(`INSERT INTO meta(k, v) VALUES('genesis_msg', ?)
			ON CONFLICT(k) DO UPDATE SET v = excluded.v WHERE CAST(v AS INTEGER) > CAST(excluded.v AS INTEGER)`,
			strconv.Itoa(a.m.ID))
	case record.KindDir:
		err = a.applyDir()
	case record.KindPart:
		err = a.applyPart()
	case record.KindEmpty:
		err = a.applyEmpty()
	case record.KindMove:
		err = a.applyMove()
	case record.KindModTime:
		err = a.setModTime(r.ID, r.ModTime)
	}
	if err != nil {
		return err
	}
	// Rule 8: every applied message is owned by its entity.
	if err := a.exec(`INSERT INTO msgs(msg_id, entity, kind, date) VALUES(?, ?, ?, ?)`,
		a.m.ID, owner, string(r.K), a.m.Date); err != nil {
		return err
	}
	return a.exec(`INSERT INTO meta(k, v) VALUES('max_applied', ?)
		ON CONFLICT(k) DO UPDATE SET v = excluded.v WHERE CAST(v AS INTEGER) < CAST(excluded.v AS INTEGER)`,
		strconv.Itoa(a.m.ID))
}

func (a *applier) badKind(e entity) error {
	return fmt.Errorf("%w: msg %d: %s record for %s entity %s", ErrBadRecord, a.m.ID, a.m.Rec.K, e.kind, a.m.Rec.ID)
}

// Rule 3.
func (a *applier) applyDir() error {
	r := a.m.Rec
	e, ok, err := a.get(r.ID)
	if err != nil {
		return err
	}
	if ok && e.kind != kindDir {
		return a.badKind(e)
	}
	if !ok {
		if err := a.exec(`INSERT INTO entities(id, kind) VALUES(?, ?)`, r.ID, kindDir); err != nil {
			return err
		}
	}
	if err := a.setModTime(r.ID, r.ModTime); err != nil {
		return err
	}
	return a.bind(r.ID, r.Parent, r.Name, a.m.ID)
}

// Rule 5.
func (a *applier) applyEmpty() error {
	r := a.m.Rec
	e, ok, err := a.get(r.ID)
	if err != nil {
		return err
	}
	switch {
	case ok && e.kind != kindFile:
		return a.badKind(e)
	case ok && !e.complete:
		return nil // parts exist for this id: only record the msg
	case !ok:
		if err := a.exec(`INSERT INTO entities(id, kind, size, md5, sha1, complete) VALUES(?, ?, 0, ?, ?, 1)`,
			r.ID, kindFile, r.MD5, r.SHA1); err != nil {
			return err
		}
	}
	if err := a.setModTime(r.ID, r.ModTime); err != nil {
		return err
	}
	return a.bind(r.ID, r.Parent, r.Name, a.m.ID)
}

// Rule 4.
func (a *applier) applyPart() error {
	r := a.m.Rec
	e, ok, err := a.get(r.ID)
	if err != nil {
		return err
	}
	if ok && e.kind != kindFile {
		return a.badKind(e)
	}
	if !ok {
		if err := a.exec(`INSERT INTO entities(id, kind) VALUES(?, ?)`, r.ID, kindFile); err != nil {
			return err
		}
	}
	if e.complete {
		return nil // a duplicate or stray part of a complete file: only record the msg
	}
	// A duplicate (fid, idx): the lower msg id wins, so that ascending
	// order keeps the first one. The loser is still owned by the file.
	var other int
	err = a.tx.QueryRowContext(a.ctx, `SELECT msg_id FROM parts WHERE fid = ? AND idx = ?`, r.ID, r.Index).Scan(&other)
	switch {
	case errors.Is(err, sql.ErrNoRows):
	case err != nil:
		return err
	case other < a.m.ID:
		return nil
	default:
		if err := a.exec(`DELETE FROM parts WHERE msg_id = ?`, other); err != nil {
			return err
		}
	}
	d := a.m.Doc
	if err := a.exec(`INSERT INTO parts(msg_id, fid, idx, "offset", size, doc_id, access_hash, file_ref, dc_id)
		VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		a.m.ID, r.ID, r.Index, r.Offset, r.PartSize, d.ID, d.AccessHash, d.FileRef, d.DC); err != nil {
		return err
	}
	if r.IsLast() && (e.lastMsg == 0 || a.m.ID < e.lastMsg) {
		if err := a.exec(`UPDATE entities SET nparts = ?, last_msg = ?, want_parent = ?, want_name = ?,
			size = ?, md5 = ?, sha1 = ? WHERE id = ?`,
			r.Count, a.m.ID, r.Parent, r.Name, r.Size, r.MD5, r.SHA1, r.ID); err != nil {
			return err
		}
		if err := a.setModTime(r.ID, r.ModTime); err != nil {
			return err
		}
	}
	return a.tryComplete(r.ID)
}

// tryComplete marks the file fid complete and binds it once its last
// part is known and parts 0..n-1 are present with contiguous offsets
// summing to its size.
func (a *applier) tryComplete(fid string) error {
	e, _, err := a.get(fid)
	if err != nil || e.nparts == 0 {
		return err
	}
	var size int64
	if err := a.tx.QueryRowContext(a.ctx, `SELECT size FROM entities WHERE id = ?`, fid).Scan(&size); err != nil {
		return err
	}
	rows, err := a.tx.QueryContext(a.ctx,
		`SELECT idx, "offset", size FROM parts WHERE fid = ? AND idx < ? ORDER BY idx`, fid, e.nparts)
	if err != nil {
		return err
	}
	next, off := 0, int64(0)
	contiguous := true
	for rows.Next() {
		var idx int
		var o, s int64
		if err := rows.Scan(&idx, &o, &s); err != nil {
			_ = rows.Close()
			return err
		}
		if idx != next || o != off {
			contiguous = false
		}
		next, off = next+1, off+s
	}
	if err := rows.Close(); err != nil {
		return err
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if !contiguous || next != e.nparts || off != size {
		return nil
	}
	if err := a.exec(`UPDATE entities SET complete = 1 WHERE id = ?`, fid); err != nil {
		return err
	}
	return a.bind(fid, e.wantParent, e.wantN, e.lastMsg)
}

// Rule 6.
func (a *applier) applyMove() error {
	r := a.m.Rec
	e, ok, err := a.get(r.ID)
	if err != nil || !ok || (e.kind == kindFile && !e.complete) {
		return err
	}
	return a.bind(r.ID, r.Parent, r.Name, a.m.ID)
}

// setModTime is rule 7, also used by the records that carry a modtime.
func (a *applier) setModTime(id string, mt int64) error {
	return a.exec(`UPDATE entities SET mtime = ?, mt_version = ? WHERE id = ? AND mt_version < ?`,
		mt, a.m.ID, id, a.m.ID)
}

// bind is rule 2: bind id at (parent, name) with version v. An entity
// already bound at a version >= v is left alone.
func (a *applier) bind(id, parent, name string, v int) error {
	e, ok, err := a.get(id)
	if err != nil || !ok || v <= e.version {
		return err
	}
	ok, err = a.validParent(parent, id)
	if err != nil {
		return err
	}
	if !ok {
		return a.unbind(id, v)
	}
	var holder string
	var holderVer int
	err = a.tx.QueryRowContext(a.ctx, `SELECT id, version FROM entities WHERE parent = ? AND name = ? AND id <> ?`,
		parent, name, id).Scan(&holder, &holderVer)
	switch {
	case errors.Is(err, sql.ErrNoRows):
	case err != nil:
		return err
	case holderVer > v:
		return a.unbind(id, v) // the newer binding wins
	default:
		if err := a.exec(`UPDATE entities SET parent = NULL, name = NULL WHERE id = ?`, holder); err != nil {
			return err
		}
		a.eff.Displaced = append(a.eff.Displaced, holder)
	}
	if err := a.exec(`UPDATE entities SET parent = ?, name = ?, version = ? WHERE id = ?`, parent, name, v, id); err != nil {
		return err
	}
	a.eff.Bound = id
	return nil
}

// unbind leaves id unbound after a failed binding attempt at version v.
func (a *applier) unbind(id string, v int) error {
	return a.exec(`UPDATE entities SET parent = NULL, name = NULL, version = ? WHERE id = ?`, v, id)
}

// validParent checks that dir is a directory and that the binding makes
// no cycle. During replay, an old parent may have been deleted after a
// move. Keep children attached to their directory while it is unbound so
// that replaying its later move restores the whole subtree.
func (a *applier) validParent(dir, id string) (bool, error) {
	for range maxDepth {
		if dir == record.RootID {
			return true, nil
		}
		if dir == id {
			return false, nil
		}
		var kind string
		var parent sql.NullString
		err := a.tx.QueryRowContext(a.ctx, `SELECT kind, parent FROM entities WHERE id = ?`, dir).Scan(&kind, &parent)
		if errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		if kind != kindDir {
			return false, nil
		}
		if !parent.Valid {
			return true, nil
		}
		dir = parent.String
	}
	return false, nil
}
