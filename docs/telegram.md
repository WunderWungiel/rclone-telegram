# Telegram

Use a dedicated account. Telegram monitors third-party API usage and can
throttle or ban the account. Its flood limits vary by method (D10,
D13). Account inactivity can also lead to deletion, including loss of
the channel (D14). Telegram is not a backup provider. Follow the 3-2-1
rule by keeping three copies on two types of media, with one off-site. Ensure
you can restore independently of Telegram. [Telegram API guidance](https://core.telegram.org/api/obtaining_api_id)

## Configure a remote

1. Sign in at [my.telegram.org](https://my.telegram.org/), open **API
   development tools**, and create an application to get your own
   `api_id` and `api_hash`.
2. Run `./rclone config`, create a remote such as `mytelegram`, and
   select storage type `telegram`. Enter the ID, hash, and account
   phone number with country code. Enter Telegram's login code and, if
   prompted, your two-step verification password. rclone keeps the login
   session in the config file. The two-step password is used for login
   only. Protect the config file as an account credential.
3. Create a new private channel when prompted. To reuse an existing
   store, give the channel ID of a channel you created with this
   backend. It must still contain the backend's genesis record
   (`TestOpenRejectsNoGenesis`). Keep message auto-delete off
   (`TestOpenRejectsAutoDelete`).
4. If prompted, raise the account inactivity period to 730 days (D14).
   This is account-wide. The channel's message auto-delete setting is
   separate.
5. Check the connection with `./rclone lsd mytelegram:`. If Telegram
   revokes the session, use `./rclone config reconnect mytelegram:`,
   agree to log in again and repeat the authentication prompts. Reconnect
   retains the configured channel (`TestWizardReconnectSkipsChannel`).

## Index and single writer

By default, the database is
`telegram/<remote-name>-<channel-id>.db` under the directory containing
`rclone.conf`. Run `rclone config paths` to locate the config. Use
`db_path` or `--telegram-db-path` to choose another location. Keep the
database directory writable for SQLite's WAL and the local backups.

Use one writing rclone process per channel at a time. This includes
`serve restic`, writable mounts, maintenance jobs and CLI writes.
Concurrent operations inside one process share its store
(`TestStoreShared`). The coordination is process-local, so stop the
writer before running a separate backend repair or starting a replacement
process. Never edit or delete backend messages through a Telegram client.
Missing messages can make the corresponding files unreadable (D9).

Persist both the config directory and the index directory in Docker.
A writable bind mount of the entire config directory also persists the
default index path. Persist an explicit `db_path` on its own writable
volume if it lives elsewhere. Without a persisted index, each new
container must rescan the channel before the first listing
(`TestNewFsFreshIndexCatchesUpBeforeList`, D10).

## Recover and check the index

```console
./rclone backend backup-db mytelegram: /secure/path/telegram-index.db
./rclone backend fsck mytelegram: -o verify
./rclone backend rebuild mytelegram:
```

- **backup-db** writes a consistent SQLite snapshot. Automatic backups run
  after writes at the configured interval and on graceful shutdown,
  rotating `<db>.bak` and `<db>.bak.1` (`TestBackupDBCommand`,
  `TestAutoBackupRotates`). These files back up the index. The file
  contents still live in the channel.
- **fsck** reports SQLite integrity, unbound entities, incomplete uploads
  and pending deletes. With `-o verify` it also reports missing Telegram
  messages. The command exits nonzero when the report is not clean: an
  integrity failure, pending deletes, or missing, unbound or incomplete
  entries; the error carries the report JSON. A clean report has
  `integrity: "ok"`, `pending: 0` and no missing, unbound or incomplete
  entries. The remote portion of this check confirms message existence
  (D9). `-o fix` removes unbound and incomplete entries and drops affected
  entries or subtrees when their messages are missing. It still exits
  nonzero because the report lists the problems it found. Run it only when
  you intend to discard those entries (`TestFsckFindsAndFixes`).
- **rebuild** moves the database to `<db>.pre-rebuild-<unix>`, replays
  the channel into a new database and prints counts. If the DB is
  absent, the next access automatically replays the channel before
  serving requests. Expect roughly an hour per 100,000 messages in the
  flood-limited probe, with progress every 10,000 (D10). Rebuild
  reconstructs the files still represented in the channel
  (`TestRebuildCommand`).

Files become visible when all parts and a completion record are present.
After a crash, startup replays unapplied records and deletes unfinished
uploads whose newest part is older than `orphan_age` (24 hours by
default). A younger incomplete upload can appear in the fsck report
without appearing in file listings (`TestCrashBetweenSendAndApply`,
`TestCatchUpDeletesStaleIncomplete`).

## Crash safety

Each record is applied in a SQLite transaction (`synchronous=FULL`) before
its mutation is acknowledged. Catch-up replays the channel from the
persisted checkpoint, so a crash between posting a message and indexing it
is repaired on the next start. Three floor sources keep the checkpoint from
moving past unsettled messages: `unapplied` holds the floors of sent
message ids not yet indexed; `uncertainFloor` holds the floor of a send
whose outcome could not be found in history; and `replayFloor` holds the
on-disk checkpoint while it trails the newest applied id, until the
startup replay succeeds. Deletes are committed to `pending_deletes` before
the Telegram messages are removed and are flushed at startup and before a
rebuild closes the index. A message that was sent but must not be indexed
(such as a failed upload cleanup) is queued through `discardSent` as a
pending-delete tombstone first, so catch-up skips it and a crash cannot
resurrect it.

## Using restic and Backrest

Build and install the custom binary on the machine that runs restic.
The `rclone:` repository backend starts `rclone serve restic --stdio`
for each restic command. Use `--pack-size 128` or `RESTIC_PACK_SIZE=128`
to target 128 MiB packs and reduce the number of channel messages and
the work of a full replay (D10). Allow temporary
disk space for the pack target multiplied by the number of restic
backend connections plus one. [restic pack size guide](https://restic.readthedocs.io/en/stable/047_tuning_parameters.html#pack-size)

```sh
export RESTIC_REPOSITORY=rclone:mytelegram:restic
export RESTIC_PASSWORD_FILE=/secure/path/restic-password
export RESTIC_PACK_SIZE=128

restic -o rclone.program=/usr/local/bin/rclone-telegram init
restic -o rclone.program=/usr/local/bin/rclone-telegram backup /path/to/data
restic -o rclone.program=/usr/local/bin/rclone-telegram check --read-data
```

In Backrest, add a repository with URI `rclone:mytelegram:restic`,
set the repository password, add the repository flag
`-o rclone.program=/usr/local/bin/rclone-telegram`, and set the
repository environment variable `RESTIC_PACK_SIZE=128`. Point the
backup plan at the new repository and serialize jobs that use the same
Telegram channel. [Backrest repository setup](https://garethgeorge.github.io/backrest/introduction/getting-started)

For a Backrest container running with rclone's config under
`/root/.config/rclone`, add these volumes to your Compose service and
run `docker compose exec backrest rclone-telegram config` to set up
the remote inside the container.

```yaml
volumes:
  - ./rclone-telegram:/usr/local/bin/rclone-telegram:ro
  - ./rclone-config:/root/.config/rclone
```

Use the [trial harness](restic-trial.md) with the throwaway remote to
exercise backup, prune, data verification, crash recovery and restore.

## Limits and behaviour

| Decision | Backend behaviour |
| --- | --- |
| D1 | Files larger than `chunk_size` use multiple documents. The part size is capped by the account's limit, 2000 MiB for the probed free account. The 1024-character default caption budget also limits escaped filenames. An oversized record returns `fs.ErrorFileNameTooLong`. |
| D2 | The backend defaults to four in-flight upload pieces, sent over a pool of `upload_concurrency` connections to the home DC that shares the client's flood waiter and rate limiter. |
| D3 | The default is four concurrent download spans per file. File reads use the document's DC. |
| D4 | A rejected cached file reference is refreshed from its message once per read attempt, then reused. |
| D5 | Empty files use a text record. |
| D6 | Retries use the original random ID to reconcile an ambiguous send and avoid duplicates. |
| D7 | Retries reuse the uploaded part when Telegram still has it. If Telegram no longer accepts the part, the upload fails so the operation can be retried (`TestFailedUploadDoesNotResurrect` covers failed-upload cleanup). |
| D8 | Server-side copy posts new records referencing the existing documents. |
| D9 | Index removal is committed before the Telegram messages are deleted in batches of 100. Repeating a delete is safe. |
| D10 | Catch-up and rebuild page through history in ascending order, including across message-ID gaps. |
| D11 | Unknown-length streams upload incrementally in 512 KiB pieces. Streams up to 10 MiB use the small-upload path. |
| D12 | Optional upload verification compares SHA-256 blocks before the file is made visible. It costs approximately one extra RPC per MiB. |
| D13 | The rate limiter defaults to 50 RPCs/s with burst 32. The shared waiter observes Telegram's per-method flood waits. Waits longer than `flood_wait_max` surface as retry-after errors. |
| D14 | The wizard offers an account inactivity period of 730 days. |
| D15 | Ranged reads use aligned requests that stay within 1 MiB boundaries. |

## Development and testing

```console
CGO_ENABLED=0 go build -o rclone .
go vet ./...
go test -race ./...
```

Unit tests use an in-memory Telegram fake. Live tests are opt-in and
change data in the dedicated `TestTelegram:` remote. Run them outside
CI, with no other writer active.

```console
go test ./backend/telegram -remote TestTelegram: -v -timeout 120m
go run github.com/rclone/rclone/fstest/test_all -backends telegram
```

The Task 12 live run reported 239 passing integration checks, a passing
`test_all` run, and a 100 MiB writable mount copy, rename, readback
with matching MD5 and removal. Its final `fsck -o verify` reported SQLite integrity
OK with zero pending deletes and no missing messages. The `rclone test
info --all` run reported only `/` and NUL as needing escaping, with the
other name checks passing, so the encoder stayed unchanged.

## Options

The following option text comes from `./rclone help backend telegram`.

#### Standard options

Here are the Standard options specific to telegram (Telegram (files stored in a private channel)).

##### --telegram-api-id

Telegram API id.

Get one at https://my.telegram.org/apps.

Properties:

- Config:      api_id
- Env Var:     RCLONE_TELEGRAM_API_ID
- Type:        int
- Default:     0

##### --telegram-api-hash

Telegram API hash.

Get one at https://my.telegram.org/apps.

Properties:

- Config:      api_hash
- Env Var:     RCLONE_TELEGRAM_API_HASH
- Type:        string
- Required:    false

##### --telegram-phone

Phone number of the Telegram account, with country code.

Properties:

- Config:      phone
- Env Var:     RCLONE_TELEGRAM_PHONE
- Type:        string
- Required:    false

##### --telegram-channel-id

Id of the channel that holds the files.

Set by rclone config.

Properties:

- Config:      channel_id
- Env Var:     RCLONE_TELEGRAM_CHANNEL_ID
- Type:        int64
- Default:     0

#### Advanced options

Here are the Advanced options specific to telegram (Telegram (files stored in a private channel)).

##### --telegram-session

Login session.

Set automatically by rclone config.

Properties:

- Config:      session
- Env Var:     RCLONE_TELEGRAM_SESSION
- Type:        string
- Required:    false

##### --telegram-channel-access-hash

Access hash of the channel.

Set automatically by rclone config.

Properties:

- Config:      channel_access_hash
- Env Var:     RCLONE_TELEGRAM_CHANNEL_ACCESS_HASH
- Type:        int64
- Default:     0

##### --telegram-db-path

Path of the local index database.

Leave empty to store it in the telegram subdirectory next to the rclone config file.

Properties:

- Config:      db_path
- Env Var:     RCLONE_TELEGRAM_DB_PATH
- Type:        string
- Required:    false

##### --telegram-chunk-size

Size of one part of a file.

Files larger than this are split into parts.

Properties:

- Config:      chunk_size
- Env Var:     RCLONE_TELEGRAM_CHUNK_SIZE
- Type:        SizeSuffix
- Default:     1Gi

##### --telegram-upload-concurrency

Number of upload pieces sent in parallel.

Properties:

- Config:      upload_concurrency
- Env Var:     RCLONE_TELEGRAM_UPLOAD_CONCURRENCY
- Type:        int
- Default:     4

##### --telegram-download-concurrency

Number of parts downloaded in parallel per file.

Properties:

- Config:      download_concurrency
- Env Var:     RCLONE_TELEGRAM_DOWNLOAD_CONCURRENCY
- Type:        int
- Default:     4

##### --telegram-verify-uploads

Verify each uploaded part against Telegram's SHA-256 hashes.

This costs one upload.getFileHashes call per MiB uploaded.

Properties:

- Config:      verify_uploads
- Env Var:     RCLONE_TELEGRAM_VERIFY_UPLOADS
- Type:        bool
- Default:     false

##### --telegram-flood-wait-max

Longest Telegram flood wait to sit out.

A longer wait fails the operation with a retry-after error.

Properties:

- Config:      flood_wait_max
- Env Var:     RCLONE_TELEGRAM_FLOOD_WAIT_MAX
- Type:        Duration
- Default:     10m0s

##### --telegram-orphan-age

Age after which parts of an unfinished upload are deleted.

Properties:

- Config:      orphan_age
- Env Var:     RCLONE_TELEGRAM_ORPHAN_AGE
- Type:        Duration
- Default:     1d

##### --telegram-db-backup-interval

How often to back up the index database to `<db>.bak` next to it.

Properties:

- Config:      db_backup_interval
- Env Var:     RCLONE_TELEGRAM_DB_BACKUP_INTERVAL
- Type:        Duration
- Default:     1h0m0s

##### --telegram-encoding

The encoding for the backend.

See the [encoding section in the overview](/overview/#encoding) for more info.

Properties:

- Config:      encoding
- Env Var:     RCLONE_TELEGRAM_ENCODING
- Type:        Encoding
- Default:     Slash,InvalidUtf8,Dot

##### --telegram-description

Description of the remote.

Properties:

- Config:      description
- Env Var:     RCLONE_TELEGRAM_DESCRIPTION
- Type:        string
- Required:    false

## API notes

These notes record how Telegram's API really behaves, as measured by
`cmd/telegram-probe` on 2026-12-12 against the throwaway `TestTelegram`
account (not Premium, home DC 4) over a home line of roughly 3–5 MiB/s.
Each run worked in its own channel `rclone-probe-<unix>`, which was
deleted at the end. Sanitised answers are in
`backend/telegram/testdata/`; the raw ones stay in the gitignored
`testdata-raw/`.

Runs:

- `run-1797084984`: Q1–Q10 (interrupted during the Q10 throughput loop
  after 1695 of 2000 pages, cleanup ran).
- `run-1797092405`: `-only 6,10,11,12,14,15 -pages 20` (Q6 with a resend
  after delete, Q10 on a channel with gaps).
- `run-1797093826`: `-only 13`.
- `run-1797093902`: `-only 4,7 -slow`.

### Limits (Q1)

`help.getAppConfig`: `upload_max_fileparts_default` 4000,
`upload_max_fileparts_premium` 8000, so one part is at most 4000 × 512 KiB
= 2000 MiB (4000 MiB with Premium). `caption_length_limit_default` 1024,
`caption_length_limit_premium` 4096; `help.getAppConfig` gives
`message_length_limit_default` 4096 and `message_length_limit_premium`
8192. A caption of
exactly 1024 characters was accepted and one of 1025 was refused with
`400 MEDIA_CAPTION_TOO_LONG`. Records are ASCII, so characters = bytes.

With every numeric field at its worst case, a last-part record leaves
**473 bytes** of name (after JSON escaping) within 1024 characters, and a
text record (`mv`, `d`, `e`) leaves 2916 bytes within 4096.

### Throughput (Q2, Q3)

Upload of a 256 MiB part in 512 KiB pieces (`saveBigFilePart`):

| pieces in flight | one connection | pool of 4 connections |
|---|---|---|
| 1 | 2.0 MiB/s | 2.0 MiB/s |
| 2 | 3.2 MiB/s | 3.4 MiB/s |
| 4 | 3.0 MiB/s | 4.5 MiB/s |
| 8 | 3.1 MiB/s | 5.1 MiB/s |

No flood waits, and no `FLOOD_PREMIUM_WAIT`, in 2 GiB of uploads.

Download of the same document with 1 MiB `upload.getFile` spans through
`client.FileDC` (8-connection pool): 2.3, 3.3, 3.6 and 2.4 MiB/s at 1, 2,
4 and 8 spans in flight, every copy MD5-exact, no flood waits. The
documents live on DC 4, the account's home DC, so no authorization
export was needed; `getFile` on the main connection works too.

The line, not Telegram, is probably the ceiling here: the figures pick
the defaults but are not an upper bound.

### File references (Q4)

`file_reference` is 33 bytes starting with `0x06`. Re-reading the
message gave a different reference in one run and the same one in
another. On a fresh document `getFile` accepted the right reference, a
corrupted one and an empty one alike, so the server doesn't check it
while it is fresh. After 1 hour (`-slow`) the original reference still
read the document, although re-reading the message by then gave a
different reference. The expiry error could not be provoked; Telegram
documents it as `FILE_REFERENCE_EXPIRED` (400).

### Empty files (Q5)

`saveFilePart` with 0 bytes: `400 FILE_PART_EMPTY`. `sendMedia` of that
file (`parts=1`): `400 FILE_PART_0_MISSING`. `sendMedia` with `parts=0`:
`400 FILE_PARTS_INVALID`. A 0-byte document can't be posted.

### Duplicate random_id (Q6)

A second `sendMessage` or `sendMedia` with a random_id that was already
used **succeeds** and adds no message. Its answer is the updates of the
**original** message (`updateMessageID` with the original id and
`updateNewChannelMessage` with the original text), even when the second
request carries a different text. Once the original message has been
deleted, the same random_id gives **`500 RANDOM_ID_DUPLICATE`** (code
500, not 400).

### Reusing an uploaded file (Q7)

A second `sendMedia` of an `InputFileBig` that was already sent works at
once and makes a new document (a different document id): the upload is
not used up by the first send. After 10 minutes (`-slow`), the sent
`InputFileBig` could be sent again (again a new document), and one that
was uploaded and never sent could still be sent.

### Server-side copy (Q8)

`sendMedia` with `inputMediaDocument` (id, access hash and file
reference of an existing document) and a new caption gives a new message
with **the same document id** and size, in 132 ms, with no upload. The
copy stays readable, byte-exact, after the source message is deleted.

### Deletes (Q9)

`channels.deleteMessages` with 100 ids: ok, `pts_count` 100. With 101 ids
(20 real, 81 that never existed): ok, `pts_count` 20. Ids that are already
deleted, or never existed, are accepted silently. `channels.getMessages`
of deleted ids gives `messageEmpty`.

### History paging (Q10)

Recipe for ascending paging after message id `last` (start with 0):

```
messages.getHistory(offset_id = last+1, add_offset = -L, limit = L, min_id = last)
```

The page comes back newest first; sort it ascending, apply it, set
`last` to its highest id, and stop at the first empty page. It
enumerated the channel exactly: 169 of 169 messages, with every third of
250 records deleted (84 gaps), at L = 7 (26 pages) and L = 100 (3
pages), and 9 of 9 in the first run. The channel-creation service
message (id 1) is part of the history and must be skipped as a
non-record.

Throughput: 1695 pages of `limit=100` in 1 h 45 min (0.27 pages/s, 40
`FLOOD_WAIT`s of up to 29 s on `messages.getHistory`), about **1 h 2 min
per 100 000 messages**. The channel held only about 9 messages, so the
pages were small and this is a flood-limited estimate. Right after that
run the account was still throttled: 20 pages took 6 min.

### Streaming upload (Q11)

`saveBigFilePart` with `file_total_parts = -1` on every piece but the
last (which gives the real count) is accepted, and so is `-1` on every
piece including the last; `sendMedia` with the real `parts` then gives a
byte-exact document (12 MiB, 24 pieces, sent in order).

### File hashes (Q12)

`upload.getFileHashes` works on our documents (through the file DC): each
call returns 8 SHA-256 hashes of 128 KiB blocks, so it covers 1 MiB.
12 MiB took 12 calls in 1 s, no flood waits, every hash matched. A 1 GiB
part needs 1024 calls.

### Request rates (Q13)

200 `sendMessage` with 16 in flight: done in 63 s (3.2/s), with 27
`FLOOD_WAIT`s of 3–16 s, the first ones after a burst of about 20. 200
`channels.getMessages` with 16 in flight: 1.2 s (171/s), no flood waits.
The uploads and downloads above never flooded. Telegram's limits are per
method.

### Account TTL (Q14)

`account.getAccountTTL` returned 730 days. `setAccountTTL` was not
called (the probe is read only there). TDLib documents the range as
30–730 days.

### getFile alignment (Q15)

20 random ranges of the 256 MiB document (small, up to 3 MiB, to the end
of the file, and just before a 1 MiB boundary), read through the read
planner of the design: 1097 spans, all 20 ranges byte-exact, with
`precise=true` and with `precise=false`. Spans the planner never makes:

| span | answer |
|---|---|
| limit 12 KiB, `precise=false` | `400 LIMIT_INVALID` |
| limit 12 KiB, `precise=true` | ok |
| offset 4 KiB, limit 8 KiB, `precise=false` | ok |
| offset 1 MiB − 4 KiB, limit 8 KiB (crosses 1 MiB), `precise=true` | `400 LIMIT_INVALID` |
| offset 100, `precise=true` | `400 OFFSET_INVALID` |

### Decisions

Later tasks say "per Dn" and implement the branch named here.

| D | Observed | Branch taken |
|---|---|---|
| D1 | Parts: 4000 × 512 KiB = 2000 MiB (8000 with Premium). Caption limit 1024 (4096 Premium), message limit 4096; 1024 accepted, 1025 → `MEDIA_CAPTION_TOO_LONG`. | `chunk_size` is clamped to `upload_max_fileparts × 512 KiB` of the account (default 1 GiB stays). The caption budget is always `caption_length_limit_default` (1024), even with Premium, which can lapse; text records use `message_length_limit_default` (4096). An encoded record over its limit → `fs.ErrorFileNameTooLong` before sending (worst case leaves 473 name bytes for a last part). |
| D2 | Upload of 256 MiB: one connection tops out at ~3 MiB/s from 2 pieces in flight; a pool of 4 reaches 4.5 (4 in flight) and 5.1 MiB/s (8). No flood or premium flood waits. | `upload_concurrency` default 4. Upload pieces go through a pool of 4 connections to the home DC (`client.Pool(4)`, wrapped in the same waiter and rate limiter), shared by the store. |
| D3 | Download: 2.3 / 3.3 / 3.6 / 2.4 MiB/s at 1 / 2 / 4 / 8 spans; documents on the home DC 4; no flood waits. | `download_concurrency` default 4; `FilePoolSize` = `download_concurrency`; reads go through `client.FileDC(doc.dc_id)` (R6), which handles another DC if it ever happens. |
| D4 | `file_reference` is 33 bytes (`0x06…`); a re-read may or may not change it; a fresh document's `getFile` accepted wrong and empty references; the original reference still worked after 1 h (the message then carried a new one). No expiry error could be provoked. | Cache `file_ref` in `parts` (it is needed for Copy, D8) and use it; on `FILE_REFERENCE_EXPIRED`/`_INVALID` refetch the message once with `channels.getMessages`, store the new reference and retry (Review Focus 5). Never refresh pre-emptively. |
| D5 | 0 bytes: `FILE_PART_EMPTY` on upload, `FILE_PART_0_MISSING`/`FILE_PARTS_INVALID` on send. | Confirmed: empty files are an `e` record with no data message. |
| D6 | A reused random_id succeeds and answers with the **original** message (its id and text), adding none, even with a different text. After the original is deleted: `500 RANDOM_ID_DUPLICATE`. | `send` keeps one random_id across retries, and a retry after an ambiguous error is itself the lookup: the answer's message (matched by `updateMessageID.random_id`) is used, after checking its text is the record sent (a mismatch is a random_id collision → error). `RANDOM_ID_DUPLICATE` means the message was posted and is gone: look it up from the floor as the spec says, and if it isn't there, fail the send (no blind resend). It must be matched by type before the code ≥ 500 transient rule in `classify`. The fake answers this way. |
| D7 | An `InputFileBig` can be sent again at once and after 10 min, whether or not it was sent before; each send makes a new document. | `send` reuses the part's `InputFile` on every retry of `sendMedia` (no re-upload). Only if the answer says the upload is gone (`FILE_PARTS_INVALID`, `FILE_PART_*_MISSING`) is the part uploaded again, once. A reused random_id makes the reuse safe (D6): it never creates a second message. |
| D8 | **PASS.** `inputMediaDocument` + new caption → new message, same document id and size, 132 ms; the copy survives deleting the source. | Copy is server-side: per part, `sendMedia(inputMediaDocument)` with the stored doc id, access hash and file reference, and a new record caption under a new file id; last part last. |
| D9 | 100 ids per call accepted (101 too); missing or already-deleted ids accepted silently; deleted ids read as `messageEmpty`. | Delete batches of 100 (`maxDeleteIDs`). Re-deleting a batch after a crash is harmless, so `AckDeleted` follows each successful call. `messageEmpty` for an indexed message → `ErrDataMissing`. |
| D10 | **PASS.** `offset_id=last+1, add_offset=-L, limit=L, min_id=last` enumerates exactly, across 84 gaps, newest-first per page. 0.27 pages/s with 40 `FLOOD_WAIT`s ≤ 29 s (channel of ~9 messages, so a flood-limited estimate). | Catch-up and rebuild page with that recipe at L = 100, sort each page ascending, stop at an empty page, skip non-record and service messages. The waiter sits out the `getHistory` waits (all below `flood_wait_max`). Expect about 1 h per 100 000 messages, and say so in the rebuild docs and the NOTICE progress lines. |
| D11 | `file_total_parts=-1` until the last piece (or on every piece) is accepted and gives a byte-exact document. | PutStream streams: read up to 10 MiB into memory; if the stream ends there, it is a normal small upload. Otherwise `saveBigFilePart` with `file_total_parts=-1` on every piece but the last of each part, which carries the real count. No spooling to disk. |
| D12 | `getFileHashes` works: 8 SHA-256 hashes of 128 KiB per call (1 MiB/call), ~12 calls/s, all matched. | `verify_uploads` exists (Advanced, default false). When set, the upload computes SHA-256 per 128 KiB block and compares it with `getFileHashes` for every part before the completion record; the help says it costs one call per MiB. |
| D13 | `sendMessage` floods after ~20 in a burst and sustains ~3.2/s; `getMessages` 171/s and transfers at line speed never flood; `getHistory` floods. Limits are per method. | `defaultRateInterval` = 20 ms (50 requests/s), `defaultRateBurst` = 32: a safety net that doesn't cap transfers on a fast line. Per-method pacing is the floodwait.Waiter's job. |
| D14 | `getAccountTTL` = 730 days (so 730 is a value Telegram holds); `setAccountTTL` not called. TDLib documents 30–730. | `maxTTLDays` = 730. |
| D15 | The planner's spans read 20 random ranges byte-exact with `precise` true and false. `1 MiB % limit != 0` needs `precise`; crossing 1 MiB and unaligned offsets are refused either way. | Planner confirmed as written. Keep `precise=true` (and `cdn_supported=false`): not needed by the planner's power-of-two spans, but harmless and safe if a span size ever changes. |
