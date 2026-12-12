package telegram

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/gotd/contrib/middleware/floodwait"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config"
	"github.com/rclone/rclone/fs/config/configfile"
	"github.com/rclone/rclone/fs/fserrors"
)

// probeFloodMax is the longest flood wait the probe sits out. A longer
// one is returned as an error, so the probe stops instead of waiting.
const probeFloodMax = 60 * time.Second

// probeFilePoolSize is the number of connections per DC of the probe's
// file pools: the highest download concurrency it measures.
const probeFilePoolSize = 8

// FloodWaitSeen is a flood wait the probe's waiter saw.
type FloodWaitSeen struct {
	Method   string        `json:"method"`
	Type     string        `json:"type"`
	Duration time.Duration `json:"duration"`
	At       time.Time     `json:"at"`
}

// ProbeClient is the Telegram client of the one-off cmd/telegram-probe.
//
// It uses the session of a configured remote, read from the config file
// and never written back: its mapper's Set is a no-op. Unlike the
// backend's client it has no rate limiter, so the probe sees Telegram's
// own limits, and its flood waiter sits out waits of at most
// probeFloodMax.
type ProbeClient struct {
	conn   *liveConn
	client *telegram.Client
	waiter *floodwait.Waiter

	mu     sync.Mutex
	floods []FloodWaitSeen
	pools  []telegram.CloseInvoker
}

// readOnlyMapper reads a remote's options from the config file and drops
// every write.
type readOnlyMapper struct {
	remote string
}

// Get implements configmap.Getter.
func (m readOnlyMapper) Get(key string) (string, bool) {
	return config.FileGetValue(m.remote, key)
}

// Set implements configmap.Setter. It does nothing: the probe never
// writes the config.
func (m readOnlyMapper) Set(key, value string) {}

// NewProbeClient connects with the session of remote and waits until the
// client is logged in.
func NewProbeClient(ctx context.Context, remote string) (*ProbeClient, error) {
	configfile.Install()
	m := readOnlyMapper{remote: remote}
	if typ, _ := m.Get("type"); typ != "telegram" {
		return nil, fmt.Errorf("remote %q is not a telegram remote in the rclone config", remote)
	}
	opt := &Options{
		FloodWaitMax:        fs.Duration(probeFloodMax),
		DownloadConcurrency: probeFilePoolSize,
	}
	var err error
	if opt.APIID, err = strconv.Atoi(get(m, "api_id")); err != nil {
		return nil, errors.New("telegram probe: api_id is not a number")
	}
	opt.APIHash = get(m, "api_hash")
	if opt.ChannelID, err = strconv.ParseInt(orZero(get(m, "channel_id")), 10, 64); err != nil {
		return nil, errors.New("telegram probe: channel_id is not a number")
	}
	if opt.ChannelAccessHash, err = strconv.ParseInt(orZero(get(m, "channel_access_hash")), 10, 64); err != nil {
		return nil, errors.New("telegram probe: channel_access_hash is not a number")
	}
	p := &ProbeClient{}
	p.conn = newLiveConn(remote, opt, m)
	p.conn.connect = p.connect
	client, err := p.conn.ready(ctx)
	if err != nil {
		_ = p.conn.Close()
		return nil, err
	}
	p.client = client
	return p, nil
}

func get(m readOnlyMapper, key string) string {
	v, _ := m.Get(key)
	return v
}

func orZero(s string) string {
	if s == "" {
		return "0"
	}
	return s
}

// connect runs one client like liveConn.runClient, but with only the
// flood waiter as middleware.
func (p *ProbeClient) connect(ctx context.Context, ready func(*telegram.Client)) error {
	c := p.conn
	waiter := floodwait.NewWaiter().WithMaxWait(probeFloodMax).WithCallback(p.onFlood)
	client := telegram.NewClient(c.opt.APIID, c.opt.APIHash, telegram.Options{
		NoUpdates:      true,
		SessionStorage: mapperSession{m: c.m},
		Middlewares:    []telegram.Middleware{waiter},
		FilePoolSize:   probeFilePoolSize,
	})
	p.mu.Lock()
	p.waiter = waiter
	p.mu.Unlock()
	return waiter.Run(ctx, func(ctx context.Context) error {
		return client.Run(ctx, func(ctx context.Context) error {
			status, err := client.Auth().Status(ctx)
			if err != nil {
				return fmt.Errorf("telegram: auth status: %w", err)
			}
			if !status.Authorized {
				return fserrors.FatalError(authError(c.name, errors.New("not logged in")))
			}
			ready(client)
			<-ctx.Done()
			return ctx.Err()
		})
	})
}

// onFlood records a flood wait.
func (p *ProbeClient) onFlood(ctx context.Context, wait floodwait.FloodWait) {
	typ := ""
	if rpcErr, ok := tgerr.As(wait.Err); ok {
		typ = rpcErr.Type
	}
	p.mu.Lock()
	p.floods = append(p.floods, FloodWaitSeen{Method: wait.Name, Type: typ, Duration: wait.Duration, At: time.Now()})
	p.mu.Unlock()
	logFloodWait("telegram probe", wait)
}

// FloodWaits returns the flood waits seen so far.
func (p *ProbeClient) FloodWaits() []FloodWaitSeen {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]FloodWaitSeen(nil), p.floods...)
}

// API returns the API over the client's main connection.
func (p *ProbeClient) API() *tg.Client {
	return p.client.API()
}

// Client returns the gotd client.
func (p *ProbeClient) Client() *telegram.Client {
	return p.client
}

// Pool returns the API over a pool of n connections to the home DC,
// through the flood waiter. It is closed by Close.
func (p *ProbeClient) Pool(n int64) (*tg.Client, error) {
	pool, err := p.client.Pool(n)
	if err != nil {
		return nil, err
	}
	p.mu.Lock()
	p.pools = append(p.pools, pool)
	waiter := p.waiter
	p.mu.Unlock()
	return tg.NewClient(waiter.Handle(pool)), nil
}

// FileDC returns the API of the file pool of data center dc, as the
// backend's downloads use it.
func (p *ProbeClient) FileDC(ctx context.Context, dc int) (*tg.Client, error) {
	inv, err := p.client.FileDC(ctx, dc)
	if err != nil {
		return nil, err
	}
	return tg.NewClient(inv), nil
}

// CreateChannel creates a private broadcast channel, as the config
// wizard does. It is not retried.
func (p *ProbeClient) CreateChannel(ctx context.Context, title, about string) (id, accessHash int64, err error) {
	return (&liveAuth{client: p.client, api: p.client.API()}).CreateChannel(ctx, title, about)
}

// PostGenesis posts the genesis record to a channel, as the config
// wizard does.
func (p *ProbeClient) PostGenesis(ctx context.Context, id, accessHash int64) error {
	return (&liveAuth{client: p.client, api: p.client.API()}).PostGenesis(ctx, id, accessHash)
}

// Close closes the pools and stops the client.
func (p *ProbeClient) Close() {
	p.mu.Lock()
	pools := p.pools
	p.pools = nil
	p.mu.Unlock()
	for _, pool := range pools {
		_ = pool.Close()
	}
	_ = p.conn.Close()
}
