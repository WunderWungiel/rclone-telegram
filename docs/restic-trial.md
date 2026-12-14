# Telegram restic trial

Use the throwaway `TestTelegram:` account and reserve
`TestTelegram:restic-trial` for the harness. A successful run that
initializes the repository purges that directory unless `KEEP_REPO=1`
is set. Failed runs keep the repository and logs for investigation.
Use a scratch directory on disk with room for at least twice the input
size, plus restic's temporary packs, caches, and any restores you keep.

## Run the trials

Build the custom rclone binary first. The harness requires Bash, GNU
coreutils, `flock`, `jq`, and restic. It generates incompressible data
in a mix of small and large files, makes an incremental backup after
rewriting about 5% of the files, and uses a 128 MiB restic pack target.
It creates its own SQLite database at `$TRIAL_DIR/telegram.db`.

```sh
CGO_ENABLED=0 go build -o rclone .
TRIAL_DIR=/path/to/scratch/trial scripts/restic-trial.sh 1G
```

The default phases run init, initial and incremental backup, snapshots,
the crash and rebuild drills, restore, prune, repository check and
`check --read-data`. The crash drill adds 1 GiB of new data, kills
`rclone serve restic` with SIGKILL after a random 30–120 seconds on
each of three backup attempts, and unlocks after each interruption.
It then completes the backup and checks a 10% data subset. Each
interrupted attempt has an expected nonzero exit. The drill requires
evidence of all three signals and the final backup and check to pass.

The rebuild drill moves the trial database and any WAL or shared-memory
sidecars out of the way, then runs `restic snapshots` and verifies it
returns at least one snapshot. The rclone log records the elapsed time
of the replay and the number of messages scanned, including non-record
messages. The restore phase compares the restored tree with the source
byte for byte.

For the 50 GiB soak, use a fresh scratch directory and keep the
repository for two follow-up rounds. `backup2` changes the files on
each round. The first round reads all packs, and the follow-up rounds
each read a 10% sample.

```sh
export TRIAL_DIR=/path/to/scratch/soak
KEEP_REPO=1 scripts/restic-trial.sh 50G
for round in 2 3; do
  REUSE_SRC=1 KEEP_REPO=1 READ_DATA_SUBSET=10% PHASES=backup2,prune,check,readdata \
    scripts/restic-trial.sh 0 || exit
done
```

Run the drills again on the kept soak repository and check Telegram's
index after the crash. A crash can leave incomplete entries younger
than `orphan_age`.

```sh
REUSE_SRC=1 KEEP_REPO=1 PHASES=crash,check scripts/restic-trial.sh 0
./rclone backend fsck TestTelegram: -o verify --telegram-db-path "$TRIAL_DIR/telegram.db"
REUSE_SRC=1 KEEP_REPO=1 PHASES=rebuild,check,restore scripts/restic-trial.sh 0
./rclone purge TestTelegram:restic-trial --telegram-db-path "$TRIAL_DIR/telegram.db"
./rclone backend fsck TestTelegram: -o verify --telegram-db-path "$TRIAL_DIR/telegram.db"
```

Examine the fsck JSON for integrity, pending deletes, unbound entries,
incomplete entries and missing messages. `fsck` exits nonzero when any of
those findings is present. If the post-crash report lists
incomplete entries, compare their newest part timestamps with the
configured `orphan_age`. This query prints the age of each in seconds.

```sh
sqlite3 "$TRIAL_DIR/telegram.db" "
  SELECT e.id, unixepoch('now') - MAX(m.date) AS age_seconds
  FROM entities e JOIN msgs m ON m.entity = e.id AND m.kind = 'p'
  WHERE e.kind = 'f' AND e.complete = 0 GROUP BY e.id;
"
```

After purge, expect integrity
`ok`, zero pending deletes, and no missing or unbound entries. Recent
incomplete uploads can outlive a directory purge until `orphan_age`
expires. A clean final report has no incomplete entries.

## Environment options

| Variable | Purpose |
| --- | --- |
| `TRIAL_DIR` | Required scratch directory. Reuse it for later rounds against the same trial repository. |
| `RCLONE_BIN`, `RESTIC_BIN` | Binaries or paths. Defaults are `./rclone` and `restic`. |
| `REMOTE` | Defaults to `TestTelegram:restic-trial`. Use the absolute `$TRIAL_DIR/repo` path to smoke-test ordinary phases locally. |
| `KEEP_REPO` | Preserve a newly initialized repository after success. Follow-up runs without `init` always keep it. |
| `REUSE_SRC` | Keep the existing source tree. Pass size `0` for follow-up runs. |
| `PHASES` | Comma-separated selection from `init,backup,backup2,snapshots,crash,rebuild,restore,prune,check,readdata`. Phases execute in the specified order. |
| `READ_DATA_SUBSET` | Optional subset for `readdata`, such as `10%`. The default reads every pack. |
| `RESTIC_FLAGS` | Additional whitespace-separated restic flags, such as `--pack-size 64`. |
| Arguments after size | Additional rclone flags passed as separate arguments. Set Telegram credentials with `rclone config` so they stay out of the command line and debug logs. |

Invocations using the same scratch directory wait for its lock before
starting. Each creates a distinct `run.*` directory with per-phase
logs. Summaries record elapsed seconds, Telegram RPC attempts, flood
waits, waits logged at NOTICE level (30 seconds and above), rclone
ERROR lines and the phase exit status. RPC counts cover requests with a
method name passing the rate limiter, including retries. Rebuild
seconds per 10,000 messages can be estimated as
`elapsed_ms * 10 / messages`; record the sample size alongside the
estimate.

## Results

The local smoke test used restic 0.19.1 with the custom rclone build.
The 32 MiB backup, incremental backup, prune, and full-data check
passed, and the restore matched the source.

### Live 1 GiB pilot

The pilot used the backend's normal pacing and restic 0.19.1 on
`TestTelegram:restic-trial`. Three SIGKILLs interrupted active pack
uploads, and each interruption was followed by a successful unlock.
The test adds 1 GiB of new data for the interrupted backup, so the
recovery and restore exercise roughly 2 GiB of files.

| Phase | Seconds | RPC attempts | Flood waits | NOTICE waits | rclone ERROR lines | Exit |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Init | 6 | 18 | 0 | 0 | 0 | 0 |
| First backup | 675 | 2095 | 0 | 0 | 0 | 0 |
| Incremental backup (42 of 822 files changed) | 91 | 372 | 0 | 0 | 0 | 0 |
| Snapshots | 2 | 12 | 0 | 0 | 0 | 0 |
| First interruption | 61 | 218 | 0 | 0 | 0 | 1 (SIGKILL) |
| Unlock | 2 | 12 | 0 | 0 | 0 | 0 |
| Second interruption | 75 | 308 | 0 | 0 | 0 | 1 (SIGKILL) |
| Unlock | 3 | 12 | 0 | 0 | 0 | 0 |
| Third interruption | 120 | 456 | 0 | 0 | 0 | 1 (SIGKILL) |
| Unlock | 2 | 12 | 0 | 0 | 0 | 0 |
| Resumed backup | 279 | 2084 | 0 | 0 | 0 | 0 |
| Crash recovery data check (10%) | 52 | 152 | 0 | 0 | 0 | 0 |
| Snapshots after index loss | 2 | 13 | 0 | 0 | 0 | 0 |
| Restore | 373 | 2534 | 0 | 0 | 2 | 0 |
| Forget and prune | 114 | 589 | 0 | 0 | 0 | 0 |
| Repository check | 3 | 16 | 0 | 0 | 0 | 0 |
| Full-data check | 391 | 2147 | 0 | 0 | 1 | 0 |
| Purge | 1 | 8 | 0 | 0 | 0 | 0 |

The first backup averaged 3.1 RPC attempts per second and the second
averaged 4.1. The busiest one-second log buckets had 20 and 8 attempts,
respectively.

The resumed backup saved a snapshot and the 10% data check reported
no errors. Automatic rebuild scanned 81 messages in 625 ms, equivalent
to about 77 seconds per 10,000 messages at the pilot's observed rate.
The small sample had no history flood waits.

The 2 GiB restore matched the source byte for byte. Two GET responses
during restore and one during the full-data check ended early with
`result lost: engine closed after acknowledge: context canceled`.
Restic retried all three reads successfully. Prune and the repository
check passed. The full-data check read all 20 packs and reported no
integrity errors. The final purge succeeded, and `fsck -o verify`
reported integrity `ok`, zero pending deletes, and no missing,
unbound or incomplete entries.

### 50 GiB soak

Round 1 generated 40,936 files totaling 50 GiB. The initial backup
averaged 4.6 RPC attempts per second with a peak of 32 in one logged
second. Its 164 waits were on `upload.saveBigFilePart` and lasted up to
7 seconds. The restore and full-data check waited on `upload.getFile`
for up to 10 and 13 seconds, respectively.

| Round 1 phase | Seconds | RPC attempts | Flood waits | NOTICE waits | rclone ERROR lines | Exit |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `init` | 6 | 18 | 0 | 0 | 0 | 0 |
| `backup` | 22547 | 103708 | 164 | 0 | 0 | 0 |
| `backup2` | 1185 | 5621 | 4 | 0 | 0 | 0 |
| `snapshots` | 2 | 12 | 0 | 0 | 0 | 0 |
| `crash-1` | 104 | 571 | 4 | 0 | 0 | 1 (SIGKILL) |
| `crash-1-unlock` | 1 | 11 | 0 | 0 | 0 | 0 |
| `crash-2` | 74 | 466 | 3 | 0 | 0 | 1 (SIGKILL) |
| `crash-2-unlock` | 2 | 12 | 0 | 0 | 0 | 0 |
| `crash-3` | 37 | 239 | 1 | 0 | 0 | 1 (SIGKILL) |
| `crash-3-unlock` | 2 | 11 | 0 | 0 | 0 | 0 |
| `crash` | 403 | 2084 | 0 | 0 | 0 | 0 |
| `crash-read` | 674 | 5738 | 0 | 0 | 0 | 0 |
| `rebuild` | 6 | 20 | 0 | 0 | 0 | 0 |
| `restore` | 7016 | 63053 | 986 | 0 | 21 | 0 |
| `prune` | 99 | 556 | 0 | 0 | 0 | 0 |
| `check` | 4 | 26 | 0 | 0 | 0 | 0 |
| `readdata` (all packs) | 19427 | 59978 | 2753 | 0 | 13 | 0 |

Automatic rebuild scanned 706 messages in 4,267 ms, equivalent to
about 60 seconds per 10,000 messages at this observed rate. The
51 GiB restore matched the source byte for byte. The restore and
full-data check logged 21 and 13 short GET responses, respectively, with
`result lost: engine closed after acknowledge: context canceled`.
Restic retried the reads successfully and verified all 430 packs.

| Round 2 phase | Seconds | RPC attempts | Flood waits | NOTICE waits | rclone ERROR lines | Exit |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `backup2` (2,047 files changed) | 736 | 4560 | 190 | 0 | 0 | 0 |
| `prune` | 1041 | 8406 | 0 | 0 | 0 | 0 |
| `check` | 5 | 23 | 0 | 0 | 0 | 0 |
| `readdata` (10% sample) | 607 | 6053 | 0 | 0 | 7 | 0 |

| Round 3 phase | Seconds | RPC attempts | Flood waits | NOTICE waits | rclone ERROR lines | Exit |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `backup2` (2,047 files changed) | 691 | 8201 | 0 | 0 | 0 | 0 |
| `prune` | 3253 | 26799 | 180 | 0 | 0 | 0 |
| `check` | 4 | 23 | 0 | 0 | 0 | 0 |
| `readdata` (10% sample) | 585 | 5559 | 0 | 0 | 3 | 0 |

Rounds 2 and 3 each verified 43 sampled packs. Restic retried the seven
interrupted GET responses in round 2 and the three in round 3
successfully. Round 3's prune repacked 88 packs.

### Final recovery drills

| Phase | Seconds | RPC attempts | Flood waits | NOTICE waits | rclone ERROR lines | Exit |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `crash-1` | 97 | 410 | 0 | 0 | 0 | 1 (SIGKILL) |
| `crash-1-unlock` | 2 | 12 | 0 | 0 | 0 | 0 |
| `crash-2` | 54 | 258 | 4 | 0 | 0 | 1 (SIGKILL) |
| `crash-2-unlock` | 1 | 11 | 0 | 0 | 0 | 0 |
| `crash-3` | 31 | 107 | 4 | 0 | 0 | 1 (SIGKILL) |
| `crash-3-unlock` | 2 | 11 | 0 | 0 | 0 | 0 |
| `crash` | 457 | 2156 | 75 | 0 | 0 | 0 |
| `crash-read` | 3374 | 6142 | 421 | 0 | 1 | 0 |
| `check` | 5 | 34 | 0 | 0 | 0 | 0 |
| `rebuild` | 7 | 19 | 0 | 0 | 0 | 0 |
| `check` | 4 | 26 | 0 | 0 | 0 | 0 |

After the three interrupted uploads and the successful recovery backup,
`fsck -o verify` reported integrity `ok`, zero pending deletes, and no
missing, unbound or incomplete entries. During the recovery data check,
`upload.getFile` waits lasted up to 14 seconds. Restic retried the single
short GET response and its 10% check passed.

The rebuild scanned 699 messages in 5,117 ms, equivalent to about
73 seconds per 10,000 messages at this observed rate. Snapshots and
the subsequent repository check passed. 

A stale restic lock from the stopped run was removed, and the final restore was rerun; it matched the source byte for byte in 19383 seconds and the repository check passed in 7 seconds. The purge then succeeded, and `fsck -o verify` reported integrity `ok`, zero pending deletes, and no missing, unbound or incomplete entries.
