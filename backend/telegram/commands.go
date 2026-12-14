package telegram

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/gotd/td/tg"
	"github.com/rclone/rclone/fs"

	"github.com/WunderWungiel/rclone-telegram/backend/telegram/index"
	"github.com/WunderWungiel/rclone-telegram/backend/telegram/record"
)

// verifyBatch is how many message ids one channels.getMessages call checks.
const verifyBatch = 100

// fsckReport is the result of the fsck command.
type fsckReport struct {
	Integrity  string   `json:"integrity"`
	Unbound    []string `json:"unbound,omitempty"`
	Incomplete []string `json:"incomplete,omitempty"`
	Pending    int      `json:"pending"`
	Missing    []int    `json:"missing,omitempty"`
	Fixed      int      `json:"fixed"`
}

// problemError returns an error when the report is not clean, so fsck exits
// nonzero on findings. The error carries the JSON report for CLI users.
func (r fsckReport) problemError() error {
	if r.Integrity == "ok" && r.Pending == 0 && len(r.Unbound) == 0 &&
		len(r.Incomplete) == 0 && len(r.Missing) == 0 {
		return nil
	}
	data, err := json.Marshal(r)
	if err != nil {
		return fmt.Errorf("telegram: fsck found problems")
	}
	return fmt.Errorf("telegram: fsck found problems: %s", data)
}

// Command runs a backend-specific command.
func (f *Fs) Command(ctx context.Context, name string, arg []string, opt map[string]string) (any, error) {
	switch name {
	case "rebuild":
		return f.s.rebuild(ctx)
	case "fsck":
		report, err := f.s.fsck(ctx, optBool(opt, "verify"), optBool(opt, "fix"))
		if err != nil {
			return nil, err
		}
		if err := report.problemError(); err != nil {
			return report, err
		}
		return report, nil
	case "backup-db":
		if len(arg) != 1 {
			return nil, errors.New("telegram: backup-db needs exactly one destination path")
		}
		if err := f.s.ix().Backup(ctx, arg[0]); err != nil {
			return nil, err
		}
		return map[string]string{"path": arg[0]}, nil
	default:
		return nil, fs.ErrorCommandNotFound
	}
}

// optBool reads a flag-style backend option: a bare -o flag has an empty
// value and means true.
func optBool(opt map[string]string, key string) bool {
	value, ok := opt[key]
	if !ok {
		return false
	}
	switch strings.ToLower(value) {
	case "false", "0", "no", "off":
		return false
	}
	return true
}

// rebuild moves the index aside and replays the whole channel into a fresh
// one, returning the counts from the replay.
func (s *store) rebuild(ctx context.Context) (map[string]int, error) {
	s.replayMu.Lock()
	defer s.replayMu.Unlock()
	s.backupWG.Wait()

	// Deletes queued by earlier best-effort removals must reach Telegram
	// before the old index is closed, or a replay would resurrect them.
	if err := s.flushDeletes(ctx); err != nil {
		return nil, err
	}
	if err := s.ix().Close(); err != nil {
		return nil, err
	}
	oldPath := s.dbPath + ".pre-rebuild-" + strconv.FormatInt(time.Now().Unix(), 10)
	if err := os.Rename(s.dbPath, oldPath); err != nil {
		return nil, errors.Join(err, s.reopen(ctx))
	}
	for _, ext := range []string{"-wal", "-shm"} {
		if err := os.Rename(s.dbPath+ext, oldPath+ext); err != nil && !errors.Is(err, os.ErrNotExist) {
			fs.Debugf(s.name, "telegram: moving %s%s: %v", s.dbPath, ext, err)
		}
	}
	idx, err := index.Open(s.dbPath, s.opt.ChannelID)
	if err != nil {
		return nil, err
	}
	s.idx.Store(idx)

	s.mu.Lock()
	s.maxApplied = 0
	s.checkpoint = 0
	s.unapplied = make(map[int]int)
	s.uncertainFloor = nil
	s.replayFloor = nil
	s.lastCheckpoint = time.Time{}
	s.mu.Unlock()

	stats, err := s.catchUpLocked(ctx, 0)
	if err != nil {
		return nil, err
	}
	return s.rebuildStats(ctx, stats)
}

// reopen restores s.idx after a failed rebuild, so the store stays usable.
func (s *store) reopen(ctx context.Context) error {
	idx, err := index.Open(s.dbPath, s.opt.ChannelID)
	if err != nil {
		return err
	}
	s.idx.Store(idx)
	return nil
}

func (s *store) rebuildStats(ctx context.Context, stats CatchUpStats) (map[string]int, error) {
	_, files, err := s.ix().Usage(ctx)
	if err != nil {
		return nil, err
	}
	unbound, err := s.ix().Unbound(ctx)
	if err != nil {
		return nil, err
	}
	incomplete, err := s.ix().Incomplete(ctx, math.MaxInt64)
	if err != nil {
		return nil, err
	}
	dirs := 0
	err = s.ix().Walk(ctx, record.RootID, func(_ string, entry index.Entry) error {
		if entry.Kind == string(record.KindDir) {
			dirs++
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	for _, entry := range unbound {
		if entry.Kind == string(record.KindDir) {
			dirs++
		}
	}
	return map[string]int{
		"messages":           stats.Messages,
		"applied":            stats.Applied,
		"non_records":        stats.NonRecords,
		"incomplete_deleted": stats.IncompleteDeleted,
		"files":              int(files),
		"dirs":               dirs,
		"unbound":            len(unbound),
		"incomplete":         len(incomplete),
	}, nil
}

// fsck checks the index and, with fix, removes what cannot be rebuilt from
// the channel.
func (s *store) fsck(ctx context.Context, verify, fix bool) (fsckReport, error) {
	var report fsckReport
	if err := s.ix().IntegrityCheck(ctx); err != nil {
		report.Integrity = err.Error()
	} else {
		report.Integrity = "ok"
	}

	unbound, err := s.ix().Unbound(ctx)
	if err != nil {
		return report, err
	}
	report.Unbound = make([]string, 0, len(unbound))
	for _, entry := range unbound {
		report.Unbound = append(report.Unbound, entry.ID)
	}

	incomplete, err := s.ix().Incomplete(ctx, math.MaxInt64)
	if err != nil {
		return report, err
	}
	report.Incomplete = incomplete

	pending, err := s.ix().PendingDeletes(ctx, math.MaxInt32)
	if err != nil {
		return report, err
	}
	report.Pending = len(pending)

	// fix needs the missing list too, since it drops the owners of missing
	// messages.
	if verify || fix {
		report.Missing, err = s.missingMessages(ctx)
		if err != nil {
			return report, err
		}
	}
	if !fix {
		return report, nil
	}
	report.Fixed, err = s.fixFsck(ctx, unbound, incomplete, report.Missing)
	return report, err
}

// missingMessages returns the indexed message ids that channels.getMessages
// no longer finds, in ascending order.
func (s *store) missingMessages(ctx context.Context) ([]int, error) {
	var missing []int
	batch := make([]int, 0, verifyBatch)
	check := func() error {
		if len(batch) == 0 {
			return nil
		}
		ids := batch
		batch = nil
		var messages []tg.MessageClass
		if err := s.pacer.Call(func() (bool, error) {
			var err error
			messages, err = s.api.GetMessages(ctx, ids)
			return shouldRetry(ctx, err)
		}); err != nil {
			return err
		}
		for _, raw := range messages {
			if _, ok := raw.(*tg.MessageEmpty); ok {
				missing = append(missing, raw.GetID())
			}
		}
		return nil
	}
	err := s.ix().ForEachMsg(ctx, func(id int) error {
		batch = append(batch, id)
		if len(batch) >= verifyBatch {
			return check()
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if err := check(); err != nil {
		return nil, err
	}
	return missing, nil
}

// fixFsck removes the entities fsck found unrepairable and returns how many
// entities it removed.
func (s *store) fixFsck(ctx context.Context, unbound []index.Entry, incomplete []string, missing []int) (int, error) {
	removed := make(map[string]struct{})
	fix := func(id string) error {
		if _, ok := removed[id]; ok {
			return nil
		}
		ok, err := s.removeForFsck(ctx, id)
		if err != nil {
			return err
		}
		if ok {
			removed[id] = struct{}{}
		}
		return nil
	}
	for _, entry := range unbound {
		if err := fix(entry.ID); err != nil {
			return 0, err
		}
	}
	for _, id := range incomplete {
		if err := fix(id); err != nil {
			return 0, err
		}
	}
	for _, msgID := range missing {
		owner, err := s.ix().OwnerOf(ctx, msgID)
		if errors.Is(err, index.ErrNotFound) {
			continue
		}
		if err != nil {
			return 0, err
		}
		if err := fix(owner); err != nil {
			return 0, err
		}
	}
	if err := s.flushDeletes(ctx); err != nil {
		return 0, err
	}
	return len(removed), nil
}

// removeForFsck removes one entity, taking a whole subtree for a directory
// that still has children. It reports whether an entity was removed.
func (s *store) removeForFsck(ctx context.Context, id string) (bool, error) {
	err := s.ix().RemoveEntity(ctx, id)
	switch {
	case err == nil:
		return true, nil
	case errors.Is(err, index.ErrNotFound):
		return false, nil
	case errors.Is(err, index.ErrNotEmpty):
		if err := s.ix().RemoveSubtree(ctx, id); err != nil {
			if errors.Is(err, index.ErrNotFound) {
				return false, nil
			}
			return false, err
		}
		return true, nil
	default:
		return false, err
	}
}

var _ fs.Commander = (*Fs)(nil)
