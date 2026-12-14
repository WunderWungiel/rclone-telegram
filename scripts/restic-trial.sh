#!/usr/bin/env bash
# Usage: TRIAL_DIR=/path/to/scratch scripts/restic-trial.sh SIZE [rclone flags...]
# SIZE uses IEC suffixes (e.g. 1G). Allow at least twice SIZE plus temporary space.
# See docs/restic-trial.md for phases, environment variables and cleanup.
set -euo pipefail
umask 077

die() { echo "$*" >&2; exit 1; }

[[ $# -ge 1 && -n ${TRIAL_DIR:-} ]] || die "Usage: TRIAL_DIR=/path/to/scratch $0 SIZE [rclone flags...]"
SIZE=$(numfmt --from=iec "$1")
shift
for flag; do
	case "${flag%%=*}" in
		--telegram-api-hash|--telegram-phone|--telegram-session)
			die "Configure Telegram credentials with rclone config before running the trial."
			;;
	esac
done
RESTIC_BIN=${RESTIC_BIN:-restic}
RCLONE_BIN=$(realpath -- "$(command -v "${RCLONE_BIN:-./rclone}")")
command -v "$RESTIC_BIN" >/dev/null
PHASES=${PHASES:-init,backup,backup2,snapshots,crash,rebuild,restore,prune,check,readdata}
read -r -a RESTIC_EXTRA <<<"${RESTIC_FLAGS:-}"
IFS=, read -r -a SELECTED <<<"$PHASES"
for name in "${SELECTED[@]}"; do
	case "$name" in
		init|backup|backup2|snapshots|crash|rebuild|restore|prune|check|readdata) ;;
		*) die "Unknown phase: $name" ;;
	esac
done

mkdir -p -- "$TRIAL_DIR"
TRIAL_DIR=$(realpath -- "$TRIAL_DIR")
REMOTE=${REMOTE:-TestTelegram:restic-trial}
SRC=$TRIAL_DIR/src
DB=$TRIAL_DIR/telegram.db
case "$REMOTE" in
	TestTelegram:restic-trial) ;;
	"$TRIAL_DIR/repo") ;; # Local smoke test.
	*) die "Use TestTelegram:restic-trial or the local trial directory's repo path." ;;
esac
RCLONE_FLAGS=("$@" --telegram-db-path "$DB")
exec {trial_lock}>"$TRIAL_DIR/.lock"
flock "$trial_lock" || die "Could not lock the trial directory $TRIAL_DIR"

RUN=$(mktemp -d -- "$TRIAL_DIR/run.XXXXXX")
mkdir -p -- "$TRIAL_DIR/tmp"
export TMPDIR="$TRIAL_DIR/tmp"
export RESTIC_PASSWORD=trial RESTIC_REPOSITORY="rclone:$REMOTE"
unset RESTIC_REPOSITORY_FILE RTG_TRIAL_KILL_AFTER
echo "logs: $RUN"

# Restic appends the repository to rclone.args. Keep extra flags in this
# exec wrapper so arguments containing spaces survive restic's parsing.
WRAPPER=$RUN/rclone
{
	printf '#!/usr/bin/env bash\ncd -- %q || exit\ncommand=(' "$PWD"
	printf ' %q' "$RCLONE_BIN" "${RCLONE_FLAGS[@]}" -vv
	cat <<'SH'
 "$@")
command+=(--log-file "$RTG_TRIAL_RCLONE_LOG")
if [[ -n ${RTG_TRIAL_KILL_AFTER:-} ]]; then
	exec env LC_ALL=C timeout --verbose --foreground --signal=KILL "$RTG_TRIAL_KILL_AFTER" "${command[@]}"
fi
exec "${command[@]}"
SH
} >"$WRAPPER"
chmod +x -- "$WRAPPER"
RESTIC_BIN=$(realpath -- "$(command -v "$RESTIC_BIN")")

want() { [[ ",$PHASES," == *",$1,"* ]]; }

gen_data() {
	local small=$((SIZE * 4 / 10)) done=0 n=0 size dir
	[[ ! -e "$SRC" && ! -L "$SRC" ]] || die "Source already exists. Set REUSE_SRC=1 to keep it."
	mkdir -p -- "$SRC/small" "$SRC/large"
	while ((done < SIZE)); do
		if ((done < small)); then
			size=$((4096 + (RANDOM * 32768 + RANDOM) % (1048576 - 4096)))
			dir=$SRC/small/d$((n / 100))
			mkdir -p -- "$dir"
		else
			size=$((52428800 + (RANDOM * 32768 + RANDOM) % 471859200))
			dir=$SRC/large
		fi
		if ((size > SIZE - done)); then size=$((SIZE - done)); fi
		head -c "$size" /dev/urandom >"$dir/f$n.bin"
		done=$((done + size))
		n=$((n + 1))
	done
	echo "generated $n files, $done bytes in $SRC"
}

change_data() {
	local file size
	local -a files
	find "$SRC" -type f -print0 | shuf -z >"$RUN/change-order"
	mapfile -d '' -t files <"$RUN/change-order"
	((${#files[@]} > 0)) || die "No source files to change"
	files=("${files[@]:0:$(( (${#files[@]} + 19) / 20 ))}")
	for file in "${files[@]}"; do
		size=$(stat -c %s -- "$file")
		head -c "$size" /dev/urandom >"$file"
	done
	echo "changed ${#files[@]} files"
}

summarize() {
	local name=$1 start=$2 code=$3 log=$RUN/$1.rclone.log
	local rpc waits notices errors
	rpc=$(grep -c 'telegram: RPC ' "$log" 2>/dev/null || true)
	waits=$(grep -c 'telegram: flood wait of ' "$log" 2>/dev/null || true)
	notices=$(grep -c 'NOTICE.*telegram: flood wait of ' "$log" 2>/dev/null || true)
	errors=$(grep -c 'ERROR[[:space:]]*:' "$log" 2>/dev/null || true)
	printf 'phase=%s seconds=%s rpc=%s flood_waits=%s flood_notices=%s errors=%s exit=%s\n' \
		"$name" "$((SECONDS - start))" "${rpc:-0}" "${waits:-0}" "${notices:-0}" "${errors:-0}" "$code"
	grep -E 'NOTICE.*telegram: flood wait of |ERROR[[:space:]]*:' "$log" 2>/dev/null || true
}

phase() {
	local name=$1 start=$SECONDS code=0
	shift
	(
		cd -- "$RUN" || exit
		RTG_TRIAL_RCLONE_LOG="$RUN/$name.rclone.log" "$RESTIC_BIN" \
			--cache-dir "$TRIAL_DIR/cache" --pack-size 128 "${RESTIC_EXTRA[@]}" \
			--repo "$RESTIC_REPOSITORY" -o rclone.program=./rclone -o 'rclone.args=serve restic --stdio' "$@"
	) >"$RUN/$name.restic.log" 2>&1 || code=$?
	summarize "$name" "$start" "$code"
	if ((code != 0)); then tail -n 15 "$RUN/$name.restic.log" >&2; fi
	return "$code"
}

crash() {
	local attempt delay name
	# Add enough new, incompressible data to exercise uploads after an
	# otherwise deduplicated incremental backup.
	head -c 1073741824 /dev/urandom >"$SRC/crash-${RUN##*.}.bin"
	for attempt in 1 2 3; do
		delay=$((30 + RANDOM % 91))
		name=crash-$attempt
		echo "$name: sending SIGKILL to rclone after ${delay}s"
		if RTG_TRIAL_KILL_AFTER=$delay phase "$name" backup "$SRC"; then
			die "$name: backup finished before SIGKILL"
		fi
		grep -q 'sending signal KILL' "$RUN/$name.restic.log" ||
			die "$name: rclone did not reach the SIGKILL deadline"
		if [[ "$REMOTE" == TestTelegram:* ]]; then
			grep -q 'telegram: RPC upload.saveBigFilePart' "$RUN/$name.rclone.log" ||
				die "$name: no pack upload began before SIGKILL"
		fi
		phase "$name-unlock" unlock
	done
	phase crash backup "$SRC"
	phase crash-read check --read-data-subset=10%
}

rebuild() {
	local old_db=$RUN/pre-rebuild file
	[[ -f "$DB" ]] || die "Trial index missing at $DB"
	mkdir -- "$old_db"
	for file in "$DB" "$DB-wal" "$DB-shm"; do
		if [[ -e "$file" ]]; then mv -- "$file" "$old_db/"; fi
	done
	phase rebuild snapshots --json
	jq -e 'length > 0' "$RUN/rebuild.restic.log" >/dev/null ||
		die "Rebuilt repository returned no snapshots"
	grep -F 'telegram: rebuilt index from ' "$RUN/rebuild.rclone.log" ||
		die "Rebuild did not report a full history scan"
}

verify_restore() {
	local target=$RUN/restore
	phase restore restore "latest:$SRC" --target "$target"
	diff -qr -- "$SRC" "$target" || die "Restore differs from source"
	echo "restore: identical to source"
}

if want backup || want backup2 || want crash || want restore; then
	if [[ -n ${REUSE_SRC:-} ]]; then
		[[ -d "$SRC" && ! -L "$SRC" ]] || die "REUSE_SRC requires $SRC"
	else
		((SIZE > 0)) || die "Source size must be positive without REUSE_SRC"
		gen_data
	fi
fi

read_data=--read-data
if [[ -n ${READ_DATA_SUBSET:-} ]]; then read_data=--read-data-subset=$READ_DATA_SUBSET; fi
for name in "${SELECTED[@]}"; do
	case "$name" in
		init|snapshots|check) phase "$name" "$name" ;;
		backup) phase backup backup "$SRC" ;;
		backup2) change_data; phase backup2 backup "$SRC" ;;
		crash) crash ;;
		rebuild) rebuild ;;
		restore) verify_restore ;;
		prune) phase prune forget --keep-last 1 --prune ;;
		readdata) phase readdata check "$read_data" ;;
	esac
done

if want init && [[ -z ${KEEP_REPO:-} ]]; then
	start=$SECONDS
	code=0
	"$RCLONE_BIN" purge "$REMOTE" "${RCLONE_FLAGS[@]}" -vv \
		--log-file "$RUN/purge.rclone.log" >"$RUN/purge.log" 2>&1 || code=$?
	summarize purge "$start" "$code"
	exit "$code"
fi
