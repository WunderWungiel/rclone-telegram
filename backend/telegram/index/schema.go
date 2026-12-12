package index

// schemaVersion is stored in meta.schema_version.
const schemaVersion = "1"

// dsnPragmas are applied to every connection through the DSN.
const dsnPragmas = "?_pragma=journal_mode(WAL)&_pragma=synchronous(FULL)&_pragma=busy_timeout(10000)&_pragma=foreign_keys(ON)&_txlock=immediate"

// schema is the index layout from the design spec. Beyond the spec,
// entities carries the pending binding of a file whose last part has been
// applied but which is not complete yet: nparts, last_msg (the last
// part's msg id, the version it binds at), want_parent and want_name.
var schema = []string{
	`CREATE TABLE IF NOT EXISTS meta(
		k TEXT PRIMARY KEY,
		v TEXT NOT NULL)`,
	`CREATE TABLE IF NOT EXISTS entities(
		id TEXT PRIMARY KEY,
		kind TEXT NOT NULL,
		parent TEXT,
		name TEXT,
		version INTEGER NOT NULL DEFAULT 0,
		mt_version INTEGER NOT NULL DEFAULT 0,
		mtime INTEGER NOT NULL DEFAULT 0,
		size INTEGER NOT NULL DEFAULT 0,
		md5 TEXT NOT NULL DEFAULT '',
		sha1 TEXT NOT NULL DEFAULT '',
		complete INTEGER NOT NULL DEFAULT 0,
		nparts INTEGER NOT NULL DEFAULT 0,
		last_msg INTEGER NOT NULL DEFAULT 0,
		want_parent TEXT,
		want_name TEXT)`,
	`CREATE UNIQUE INDEX IF NOT EXISTS entities_binding ON entities(parent, name) WHERE parent IS NOT NULL`,
	`CREATE TABLE IF NOT EXISTS msgs(
		msg_id INTEGER PRIMARY KEY,
		entity TEXT NOT NULL,
		kind TEXT NOT NULL,
		date INTEGER NOT NULL)`,
	`CREATE INDEX IF NOT EXISTS msgs_entity ON msgs(entity)`,
	`CREATE TABLE IF NOT EXISTS parts(
		msg_id INTEGER PRIMARY KEY,
		fid TEXT NOT NULL,
		idx INTEGER NOT NULL,
		"offset" INTEGER NOT NULL,
		size INTEGER NOT NULL,
		doc_id INTEGER NOT NULL,
		access_hash INTEGER NOT NULL,
		file_ref BLOB,
		dc_id INTEGER NOT NULL,
		UNIQUE(fid, idx))`,
	`CREATE TABLE IF NOT EXISTS pending_deletes(
		msg_id INTEGER PRIMARY KEY,
		queued_at INTEGER NOT NULL)`,
}
