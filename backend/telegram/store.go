package telegram

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gotd/td/tg"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config"
	"github.com/rclone/rclone/fs/config/configmap"
	"github.com/rclone/rclone/fs/fserrors"
	"github.com/rclone/rclone/lib/atexit"
	"golang.org/x/sync/singleflight"

	"github.com/WunderWungiel/rclone-telegram/backend/telegram/index"
	"github.com/WunderWungiel/rclone-telegram/backend/telegram/record"
)

const (
	checkpointEvery = 10 * time.Second
	historyPageSize = 100
)

type mutation struct{ floor int }

type store struct {
	idx    atomic.Pointer[index.Index]
	api    tgAPI
	opt    Options
	name   string
	limits Limits
	pacer  *fs.Pacer
	dirMu  sync.Mutex

	dbPath   string
	openGate chan struct{}
	opened   bool // Protected by openGate.
	exit     atexit.FnHandle
	stopOnce sync.Once
	stopErr  error

	replayMu       sync.RWMutex // Replay and orphan cleanup run between live mutations.
	deleteMu       sync.Mutex   // Prevent a history page from racing with delete and ack.
	mu             sync.Mutex
	active         map[*mutation]struct{}
	unapplied      map[int]int // sent message ID → mutation floor
	uncertainFloor *int        // a send may have committed without a usable reply
	replayFloor    *int        // bound from disk until the initial replay succeeds
	maxApplied     int
	checkpoint     int
	lastCheckpoint time.Time

	backupMu      sync.Mutex // Serializes backup scheduling and the .bak rotation.
	backupWG      sync.WaitGroup
	backupRunning bool
	lastBackup    time.Time
}

// ix returns the current index. Safe to read while a rebuild swaps the
// index out from under the store.
func (s *store) ix() *index.Index { return s.idx.Load() }

var (
	storesMu    sync.Mutex
	stores      = make(map[string]*store)
	storeStarts singleflight.Group

	newAPI = func(ctx context.Context, name string, opt *Options, m configmap.Mapper) (tgAPI, error) {
		conn := newLiveConn(name, opt, m)
		api, err := conn.API(ctx)
		if err != nil {
			_ = conn.Close()
		}
		return api, err
	}
)

func getStore(ctx context.Context, name string, opt *Options, m configmap.Mapper) (*store, error) {
	dbPath := opt.DBPath
	if dbPath == "" {
		dbPath = filepath.Join(filepath.Dir(config.GetConfigPath()), "telegram",
			name+"-"+strconv.FormatInt(opt.ChannelID, 10)+".db")
	}
	dbPath, err := filepath.Abs(dbPath)
	if err != nil {
		return nil, err
	}
	value, err, _ := storeStarts.Do(dbPath, func() (any, error) {
		storesMu.Lock()
		s := stores[dbPath]
		storesMu.Unlock()
		if s != nil {
			return s, nil
		}

		opts := *opt
		api, err := newAPI(ctx, name, &opts, m)
		if err != nil {
			return nil, err
		}
		s, err = newStoreWith(ctx, name, &opts, api, dbPath)
		if err != nil {
			return nil, errors.Join(err, closeStoreAPI(api))
		}
		s.exit = atexit.Register(func() {
			if err := s.shutdown(); err != nil {
				fs.Errorf(s.name, "telegram: closing store: %v", err)
			}
		})
		storesMu.Lock()
		stores[dbPath] = s
		storesMu.Unlock()
		return s, nil
	})
	if err != nil {
		return nil, err
	}
	s := value.(*store)
	if s.opt.ChannelID != opt.ChannelID {
		return nil, index.ErrWrongChannel
	}
	return s, nil
}

func newStoreWith(ctx context.Context, name string, opt *Options, api tgAPI, dbPath string) (*store, error) {
	if err := os.MkdirAll(filepath.Dir(dbPath), 0700); err != nil {
		return nil, err
	}
	// SQLite inherits the database permissions for its journal files.
	f, err := os.OpenFile(dbPath, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err := f.Close(); err != nil {
		return nil, err
	}
	idx, err := index.Open(dbPath, opt.ChannelID)
	if err != nil {
		return nil, err
	}
	checkpoint, err := idx.Checkpoint(ctx)
	if err != nil {
		return nil, errors.Join(err, idx.Close())
	}
	maxApplied, err := idx.MaxApplied(ctx)
	if err != nil {
		return nil, errors.Join(err, idx.Close())
	}
	s := &store{
		api: api, opt: *opt, name: name, pacer: fs.NewPacer(ctx, nil),
		dbPath: dbPath, openGate: make(chan struct{}, 1),
		active: make(map[*mutation]struct{}), unapplied: make(map[int]int),
		maxApplied: maxApplied, checkpoint: checkpoint, lastBackup: time.Now(),
	}
	s.idx.Store(idx)
	if checkpoint < maxApplied {
		s.replayFloor = &checkpoint
	}
	return s, nil
}

func closeStoreAPI(api tgAPI) error {
	if live, ok := api.(*liveAPI); ok {
		return live.conn.Close()
	}
	return nil
}

func (s *store) close() error {
	err := s.shutdown()
	atexit.Unregister(s.exit)
	storesMu.Lock()
	if stores[s.dbPath] == s {
		delete(stores, s.dbPath)
	}
	storesMu.Unlock()
	return err
}

func (s *store) shutdown() error {
	s.stopOnce.Do(func() {
		err := s.saveCheckpoint(context.Background(), true)
		s.backupWG.Wait()
		if backupErr := s.backupIndex(context.Background(), s.ix()); backupErr != nil {
			fs.Errorf(s.name, "telegram: backing up index: %v", backupErr)
		}
		s.stopErr = errors.Join(err, s.ix().Close(), closeStoreAPI(s.api))
	})
	return s.stopErr
}

func (s *store) begin() *mutation {
	s.replayMu.RLock()
	s.mu.Lock()
	defer s.mu.Unlock()
	m := &mutation{floor: s.maxApplied}
	s.active[m] = struct{}{}
	return m
}

func (s *store) end(m *mutation) {
	defer s.replayMu.RUnlock()
	s.mu.Lock()
	delete(s.active, m)
	s.mu.Unlock()
	if err := s.saveCheckpoint(context.Background(), false); err != nil {
		fs.Errorf(s.name, "telegram: saving checkpoint: %v", err)
	}
	s.maybeBackup(context.Background())
}

func (s *store) checkpointValue() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.checkpointLocked()
}

func (s *store) checkpointLocked() int {
	value := s.maxApplied
	for m := range s.active {
		value = min(value, m.floor)
	}
	for _, floor := range s.unapplied {
		value = min(value, floor)
	}
	for _, floor := range []*int{s.uncertainFloor, s.replayFloor} {
		if floor != nil {
			value = min(value, *floor)
		}
	}
	return value
}

func (s *store) saveCheckpoint(ctx context.Context, force bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	value := s.checkpointLocked()
	if value == s.checkpoint || (!force && time.Since(s.lastCheckpoint) < checkpointEvery) {
		return nil
	}
	if err := s.ix().SetCheckpoint(ctx, value); err != nil {
		return err
	}
	s.checkpoint = value
	s.lastCheckpoint = time.Now()
	return nil
}

func (s *store) apply(ctx context.Context, m index.Msg) (index.Effect, error) {
	effect, err := s.ix().Apply(ctx, m)
	if err != nil {
		return index.Effect{}, err
	}
	s.mu.Lock()
	s.maxApplied = max(s.maxApplied, m.ID)
	delete(s.unapplied, m.ID)
	s.mu.Unlock()
	return effect, nil
}

// CatchUpStats describes a history scan.
type CatchUpStats struct {
	Messages, Applied, NonRecords, IncompleteDeleted int
}

func (s *store) historyPage(ctx context.Context, last int) ([]tg.MessageClass, error) {
	var page []tg.MessageClass
	err := s.pacer.Call(func() (bool, error) {
		var err error
		page, err = s.api.GetHistory(ctx, &tg.MessagesGetHistoryRequest{
			OffsetID: last + 1, AddOffset: -historyPageSize, Limit: historyPageSize, MinID: last,
		})
		return shouldRetry(ctx, err)
	})
	if err != nil {
		return nil, err
	}
	slices.SortFunc(page, func(a, b tg.MessageClass) int { return a.GetID() - b.GetID() })
	return page, nil
}

func (s *store) catchUp(ctx context.Context, from int) (CatchUpStats, error) {
	s.replayMu.Lock()
	defer s.replayMu.Unlock()
	return s.catchUpLocked(ctx, from)
}

func (s *store) catchUpLocked(ctx context.Context, from int) (CatchUpStats, error) {
	stats, err := s.replayHistory(ctx, max(0, from-1))
	if err != nil {
		return stats, err
	}
	incomplete, err := s.ix().Incomplete(ctx, time.Now().Add(-time.Duration(s.opt.OrphanAge)).Unix())
	if err != nil {
		return stats, err
	}
	if err := s.removeEntities(ctx, incomplete...); err != nil {
		return stats, err
	}
	stats.IncompleteDeleted = len(incomplete)

	s.mu.Lock()
	if s.replayFloor != nil && from <= *s.replayFloor+1 {
		s.replayFloor = nil
	}
	if s.uncertainFloor != nil && from <= *s.uncertainFloor+1 {
		s.uncertainFloor = nil
	}
	s.mu.Unlock()
	if err := s.saveCheckpoint(ctx, true); err != nil {
		return stats, err
	}
	return stats, s.ix().SetMeta(ctx, "synced_at", time.Now().UTC().Format(time.RFC3339))
}

func (s *store) replayHistory(ctx context.Context, last int) (CatchUpStats, error) {
	s.deleteMu.Lock()
	defer s.deleteMu.Unlock()
	var stats CatchUpStats
	for {
		page, err := s.historyPage(ctx, last)
		if err != nil || len(page) == 0 {
			return stats, err
		}
		for _, raw := range page {
			if raw.GetID() <= last {
				return stats, fmt.Errorf("telegram: history did not advance past message %d", last)
			}
			last = raw.GetID()
			stats.Messages++
			if msg, ok := toIndexMsg(raw); ok {
				if _, err := s.apply(ctx, msg); err != nil {
					return stats, err
				}
				stats.Applied++
			} else {
				stats.NonRecords++
				fs.Debugf(s.name, "telegram: skipping non-record message %d", last)
			}
			if stats.Messages%10000 == 0 {
				fs.Logf(s.name, "telegram: scanned %d messages (%d records), allow about an hour per 100,000 messages",
					stats.Messages, stats.Applied)
			}
		}
	}
}

func (s *store) removeEntities(ctx context.Context, ids ...string) error {
	for _, id := range ids {
		// A prior attempt may have removed the entity and left its
		// messages queued when the Telegram request failed.
		if err := s.ix().RemoveEntity(ctx, id); err != nil && !errors.Is(err, index.ErrNotFound) {
			return errors.Join(err, s.flushDeletes(ctx))
		}
	}
	return s.flushDeletes(ctx)
}

// removeEntitiesBestEffort removes displaced entities from the index and
// queues their messages. A failed Telegram delete is retried later; it must
// not turn a committed overwrite into an error.
func (s *store) removeEntitiesBestEffort(ctx context.Context, ids ...string) error {
	if len(ids) == 0 {
		return nil
	}
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
	defer cancel()
	for _, id := range ids {
		if err := s.ix().RemoveEntity(cleanupCtx, id); err != nil && !errors.Is(err, index.ErrNotFound) {
			return err
		}
	}
	if err := s.flushDeletes(cleanupCtx); err != nil {
		fs.Errorf(s.name, "telegram: queued deletions are not flushed yet: %v", err)
	}
	return nil
}

func (s *store) flushDeletes(ctx context.Context) error {
	s.deleteMu.Lock()
	defer s.deleteMu.Unlock()
	for {
		ids, err := s.ix().PendingDeletes(ctx, maxDeleteIDs)
		if err != nil || len(ids) == 0 {
			return err
		}
		if err := s.pacer.Call(func() (bool, error) {
			return shouldRetry(ctx, s.api.DeleteMessages(ctx, ids))
		}); err != nil {
			return err
		}
		if err := s.ix().AckDeleted(ctx, ids); err != nil {
			return err
		}
	}
}

// maybeBackup starts a background copy of the index to <db>.bak when the
// configured interval has passed since the last one. Only one backup runs at
// a time; a zero interval backs up after every write.
func (s *store) maybeBackup(ctx context.Context) {
	interval := time.Duration(s.opt.DBBackupInterval)
	s.backupMu.Lock()
	if s.backupRunning || (interval > 0 && time.Since(s.lastBackup) < interval) {
		s.backupMu.Unlock()
		return
	}
	s.backupRunning = true
	s.lastBackup = time.Now()
	ix := s.ix()
	s.backupWG.Add(1)
	s.backupMu.Unlock()

	go func() {
		defer s.backupWG.Done()
		defer func() {
			s.backupMu.Lock()
			s.backupRunning = false
			s.backupMu.Unlock()
		}()
		if err := s.backupIndex(context.WithoutCancel(ctx), ix); err != nil {
			fs.Errorf(s.name, "telegram: backing up index: %v", err)
		}
	}()
}

// waitBackups waits for the running background backup, if any.
func (s *store) waitBackups() {
	s.backupWG.Wait()
}

// backupIndex rotates <db>.bak to <db>.bak.1 and writes a fresh backup to
// <db>.bak.
func (s *store) backupIndex(ctx context.Context, ix *index.Index) error {
	dst := s.dbPath + ".bak"
	if err := os.Remove(dst + ".1"); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := os.Rename(dst, dst+".1"); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return ix.Backup(ctx, dst)
}

// ensureOpen lets all filesystems share one successful startup replay.
func (s *store) ensureOpen(ctx context.Context) error {
	select {
	case s.openGate <- struct{}{}:
		defer func() { <-s.openGate }()
	case <-ctx.Done():
		return ctx.Err()
	}
	if s.opened {
		return nil
	}
	if err := s.open(ctx); err != nil {
		return err
	}
	s.opened = true
	return nil
}

func (s *store) open(ctx context.Context) error {
	s.replayMu.Lock()
	defer s.replayMu.Unlock()
	if err := s.pacer.Call(func() (bool, error) {
		info, err := s.api.ChannelInfo(ctx)
		if err == nil && info.TTLPeriod != 0 {
			err = fmt.Errorf("%w: auto-delete is on", ErrChannel)
		}
		return shouldRetry(ctx, err)
	}); err != nil {
		return err
	}
	if err := s.pacer.Call(func() (bool, error) {
		var err error
		s.limits, err = s.api.AppConfig(ctx)
		return shouldRetry(ctx, err)
	}); err != nil {
		return err
	}
	if err := s.checkGenesis(ctx); err != nil {
		return err
	}
	if err := s.flushDeletes(ctx); err != nil {
		return err
	}
	checkpoint, err := s.ix().Checkpoint(ctx)
	if err != nil {
		return err
	}
	from := checkpoint + 1
	syncedAt, err := s.ix().GetMeta(ctx, "synced_at")
	if err != nil && !errors.Is(err, index.ErrNotFound) {
		return err
	}
	if syncedAt == "" {
		from = 0
	}
	start := time.Now()
	stats, err := s.catchUpLocked(ctx, from)
	if from == 0 && err == nil {
		fs.Infof(s.name, "telegram: rebuilt index from %d messages in %d ms", stats.Messages, time.Since(start).Milliseconds())
	}
	return err
}

func (s *store) checkGenesis(ctx context.Context) error {
	ids := make([]int, genesisScanIDs)
	for i := range ids {
		ids[i] = i + 1
	}
	var messages []tg.MessageClass
	if err := s.pacer.Call(func() (bool, error) {
		var err error
		messages, err = s.api.GetMessages(ctx, ids)
		return shouldRetry(ctx, err)
	}); err != nil {
		return err
	}
	for _, raw := range messages {
		if m, ok := toIndexMsg(raw); ok && m.Rec.K == record.KindGenesis {
			return nil
		}
	}
	return fserrors.FatalError(fserrors.NoRetryError(fmt.Errorf("%w: channel has no genesis record", ErrChannel)))
}
