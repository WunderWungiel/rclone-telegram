# Telegram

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
