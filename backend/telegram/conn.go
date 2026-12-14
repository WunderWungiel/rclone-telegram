package telegram

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gotd/contrib/middleware/floodwait"
	"github.com/gotd/contrib/middleware/ratelimit"
	"github.com/gotd/td/bin"
	"github.com/gotd/td/session"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/tg"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config/configmap"
	"github.com/rclone/rclone/fs/fserrors"
	"golang.org/x/time/rate"
)

const (
	// Request rate of the ratelimit middleware, per D13: a safety net
	// over all methods (50 requests/s, bursts of 32). Telegram's limits
	// are per method (sendMessage floods after a burst of about 20 and
	// sustains about 3/s; 170 getMessages/s and upload pieces at full
	// line speed didn't flood), so the floodwait.Waiter does the pacing.
	defaultRateInterval = 20 * time.Millisecond
	defaultRateBurst    = 32

	// maxStartFailures is how many consecutive failed starts make API
	// calls fail instead of waiting for the next start.
	maxStartFailures = 5
	// Backoff between starts: retryDelay doubled per failure, at most
	// maxRetryDelay.
	defaultRetryDelay = time.Second
	maxRetryDelay     = time.Minute

	// floodNoticeWait is the shortest flood wait logged at NOTICE level.
	floodNoticeWait = 30 * time.Second

	// maxDeleteIDs is the most ids one channels.deleteMessages call
	// sends (D9: 100 is accepted).
	maxDeleteIDs = 100
)

var errConnClosed = errors.New("telegram: connection closed")

// uploadHandle is the invoker upload pieces go through for one running
// client: a pool of connections to its DC, wrapped in the client's
// middleware chain (per D2).
type uploadHandle struct {
	client *telegram.Client
	inv    tg.Invoker
}

// newMiddlewares returns the middleware chain of the client, in order:
// the flood waiter (which must be Run around the client), then the rate
// limiter and the debug log of RPC attempts.
func newMiddlewares(opt *Options, onWait func(context.Context, floodwait.FloodWait)) (*floodwait.Waiter, []telegram.Middleware) {
	waiter := floodwait.NewWaiter().WithMaxWait(time.Duration(opt.FloodWaitMax)).WithCallback(onWait)
	limiter := ratelimit.New(rate.Every(defaultRateInterval), defaultRateBurst)
	logRPC := telegram.MiddlewareFunc(func(next tg.Invoker) telegram.InvokeFunc {
		return func(ctx context.Context, input bin.Encoder, output bin.Decoder) error {
			// Requests may contain credentials or file data. Log only the method.
			if method, ok := input.(interface{ TypeName() string }); ok {
				fs.Debugf(nil, "telegram: RPC %s", method.TypeName())
			}
			return next.Invoke(ctx, input, output)
		}
	})
	return waiter, []telegram.Middleware{waiter, limiter, logRPC}
}

// mapperSession stores gotd's session in the remote's config, base64
// encoded, as the session option.
type mapperSession struct {
	m configmap.Mapper
}

var _ session.Storage = mapperSession{}

// LoadSession implements session.Storage.
func (s mapperSession) LoadSession(ctx context.Context) ([]byte, error) {
	value, ok := s.m.Get("session")
	if !ok || value == "" {
		return nil, session.ErrNotFound
	}
	data, err := base64.StdEncoding.DecodeString(value)
	if err != nil {
		// Don't show the value: it is the session.
		return nil, errors.New("telegram: the session option is not valid base64")
	}
	return data, nil
}

// StoreSession implements session.Storage. It writes only when the
// session changed.
func (s mapperSession) StoreSession(ctx context.Context, data []byte) error {
	value := base64.StdEncoding.EncodeToString(data)
	if old, ok := s.m.Get("session"); ok && old == value {
		return nil
	}
	s.m.Set("session", value)
	fs.Debugf(nil, "telegram: session saved (%d bytes)", len(data))
	return nil
}

// liveConn is the long-lived gotd client of one remote. It connects on
// the first API call, in a background goroutine, and restarts the client
// with backoff when it stops.
type liveConn struct {
	name string
	opt  *Options
	m    configmap.Mapper
	api  *liveAPI

	// connect runs one client until ctx is done or it fails, calling
	// ready once the client can be used. Replaced in tests.
	connect    func(ctx context.Context, ready func(*telegram.Client)) error
	retryDelay time.Duration

	mu       sync.Mutex
	started  bool
	closed   bool
	cancel   context.CancelFunc
	done     chan struct{} // closed when the run goroutine returns
	changed  chan struct{} // closed and replaced on each state change
	client   *telegram.Client
	failures int   // consecutive failed starts
	lastErr  error // error of the last failed start
	fatal    bool  // lastErr won't go away by restarting

	// upload is the invoker upload pieces go through for the running
	// client, or nil when only its main connection is available.
	upload atomic.Pointer[uploadHandle]
}

// newLiveConn returns the connection of remote name. Nothing happens
// until the first API call.
func newLiveConn(name string, opt *Options, m configmap.Mapper) *liveConn {
	c := &liveConn{
		name:       name,
		opt:        opt,
		m:          m,
		retryDelay: defaultRetryDelay,
		changed:    make(chan struct{}),
	}
	c.connect = c.runClient
	c.api = &liveAPI{
		conn:    c,
		peer:    &tg.InputPeerChannel{ChannelID: opt.ChannelID, AccessHash: opt.ChannelAccessHash},
		channel: &tg.InputChannel{ChannelID: opt.ChannelID, AccessHash: opt.ChannelAccessHash},
	}
	return c
}

// API returns the Telegram API, connecting first if needed. It waits
// until the client is ready or ctx is done.
func (c *liveConn) API(ctx context.Context) (tgAPI, error) {
	if _, err := c.ready(ctx); err != nil {
		return nil, err
	}
	return c.api, nil
}

// ready returns the running client, starting it if needed and waiting
// for it.
func (c *liveConn) ready(ctx context.Context) (*telegram.Client, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.started && !c.closed {
		c.started = true
		runCtx, cancel := context.WithCancel(context.Background())
		c.cancel = cancel
		c.done = make(chan struct{})
		go c.run(runCtx)
	}
	for {
		switch {
		case c.closed:
			return nil, errConnClosed
		case c.client != nil:
			return c.client, nil
		case c.fatal || c.failures >= maxStartFailures:
			return nil, c.lastErr
		}
		changed := c.changed
		c.mu.Unlock()
		select {
		case <-changed:
			c.mu.Lock()
		case <-ctx.Done():
			c.mu.Lock()
			return nil, ctx.Err()
		}
	}
}

// notify wakes up the callers waiting in ready. Must hold c.mu.
func (c *liveConn) notify() {
	close(c.changed)
	c.changed = make(chan struct{})
}

// setClient records the running client, or nil when it stopped.
func (c *liveConn) setClient(client *telegram.Client) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.client = client
	if client != nil {
		c.failures, c.lastErr, c.fatal = 0, nil, false
	}
	c.notify()
}

// setFailure records a failed start.
func (c *liveConn) setFailure(err error, fatal bool) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.failures++
	c.lastErr, c.fatal = err, fatal
	c.notify()
	return c.failures
}

// run keeps the client running until ctx is done.
func (c *liveConn) run(ctx context.Context) {
	defer close(c.done)
	for {
		err := c.connect(ctx, c.setClient)
		c.setClient(nil)
		if ctx.Err() != nil {
			return
		}
		if err == nil {
			err = errors.New("telegram: client stopped")
		}
		// A dead session doesn't come back by restarting.
		fatal := fserrors.IsFatalError(err)
		if classify(err) == classAuth {
			fatal = true
			if !errors.Is(err, ErrAuth) {
				err = authError(c.name, err)
			}
		}
		if fatal {
			fs.Errorf(c.name, "telegram: can't connect: %v", err)
			c.setFailure(err, fatal)
			return
		}
		n := c.setFailure(err, fatal)
		fs.Debugf(c.name, "telegram: connection stopped (failure %d): %v", n, err)
		delay := c.retryDelay << min(n-1, 16)
		delay = min(delay, maxRetryDelay)
		timer := time.NewTimer(delay)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return
		}
	}
}

// newGotdClient builds the gotd client of a remote: session in the
// remote's config, flood waiter and rate limiter. Run the client inside
// waiter.Run. The middlewares are returned to wrap invokers that don't
// go through the client itself, such as the upload pool.
func newGotdClient(opt *Options, m configmap.Mapper, onWait func(context.Context, floodwait.FloodWait)) (*floodwait.Waiter, []telegram.Middleware, *telegram.Client) {
	waiter, middlewares := newMiddlewares(opt, onWait)
	client := telegram.NewClient(opt.APIID, opt.APIHash, telegram.Options{
		NoUpdates:      true,
		SessionStorage: mapperSession{m: m},
		Middlewares:    middlewares,
		FilePoolSize:   int64(max(opt.DownloadConcurrency, 1)),
	})
	return waiter, middlewares, client
}

// wrapInvoker wraps inv in mws, the first middleware outermost, the
// same order gotd attaches them to the client.
func wrapInvoker(inv tg.Invoker, mws []telegram.Middleware) tg.Invoker {
	for i := len(mws) - 1; i >= 0; i-- {
		inv = mws[i].Handle(inv)
	}
	return inv
}

// uploadPool builds the invoker upload pieces go through for the
// running client: n connections to its DC sharing the primary session,
// wrapped in the client's middleware chain — the same flood waiter and
// rate limiter as the main connection (D2).
func uploadPool(client *telegram.Client, mws []telegram.Middleware, n int) (tg.Invoker, error) {
	pool, err := client.Pool(int64(n))
	if err != nil {
		return nil, err
	}
	return wrapInvoker(pool, mws), nil
}

// runClient runs one gotd client inside the flood waiter, until ctx is
// done or the client fails.
func (c *liveConn) runClient(ctx context.Context, ready func(*telegram.Client)) error {
	waiter, mws, client := newGotdClient(c.opt, c.m, c.logFlood)
	return waiter.Run(ctx, func(ctx context.Context) error {
		return client.Run(ctx, func(ctx context.Context) error {
			status, err := client.Auth().Status(ctx)
			if err != nil {
				return fmt.Errorf("telegram: auth status: %w", err)
			}
			if !status.Authorized {
				return fserrors.FatalError(authError(c.name, errors.New("not logged in")))
			}
			c.setUpload(client, mws)
			ready(client)
			<-ctx.Done()
			return ctx.Err()
		})
	})
}

// setUpload records the invoker upload pieces go through while client
// runs: a pool of opt.UploadConcurrency connections to its DC (D2). A
// client that can't build its pool uploads over its main connection.
func (c *liveConn) setUpload(client *telegram.Client, mws []telegram.Middleware) {
	inv, err := uploadPool(client, mws, max(c.opt.UploadConcurrency, 1))
	if err != nil {
		fs.Debugf(c.name, "telegram: uploading over the main connection: %v", err)
		inv = nil
	}
	c.upload.Store(&uploadHandle{client: client, inv: inv})
}

// logFlood logs a flood wait: at NOTICE level when it is long.
func (c *liveConn) logFlood(ctx context.Context, wait floodwait.FloodWait) {
	logFloodWait(c.name, wait)
}

// logFloodWait logs a flood wait of remote name.
func logFloodWait(name string, wait floodwait.FloodWait) {
	if wait.Duration >= floodNoticeWait {
		fs.Logf(name, "telegram: flood wait of %v on %s", wait.Duration, wait.Name)
		return
	}
	fs.Debugf(name, "telegram: flood wait of %v on %s", wait.Duration, wait.Name)
}

// Close stops the client and waits for it.
func (c *liveConn) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	c.notify()
	started := c.started
	c.mu.Unlock()
	if started {
		c.cancel()
		<-c.done
	}
	return nil
}

// liveAPI implements tgAPI over the running client of conn.
type liveAPI struct {
	conn    *liveConn
	peer    *tg.InputPeerChannel
	channel *tg.InputChannel
}

var _ tgAPI = (*liveAPI)(nil)

// raw returns the API over the client's main connection.
func (a *liveAPI) raw(ctx context.Context) (*tg.Client, error) {
	client, err := a.conn.ready(ctx)
	if err != nil {
		return nil, err
	}
	return client.API(), nil
}

// upload returns the API upload pieces go through: the pool of the
// running client when it has one, else its main connection (D2).
func (a *liveAPI) upload(ctx context.Context) (*tg.Client, error) {
	client, err := a.conn.ready(ctx)
	if err != nil {
		return nil, err
	}
	if h := a.conn.upload.Load(); h != nil && h.client == client && h.inv != nil {
		return tg.NewClient(h.inv), nil
	}
	return client.API(), nil
}

// wrap marks a dead session or channel in err.
func (a *liveAPI) wrap(err error) error {
	switch classify(err) {
	case classAuth:
		if !errors.Is(err, ErrAuth) {
			return authError(a.conn.name, err)
		}
	case classChannel:
		if !errors.Is(err, ErrChannel) {
			return channelError(a.channel.ChannelID, err)
		}
	}
	return err
}

// SaveFilePart implements tgAPI.
func (a *liveAPI) SaveFilePart(ctx context.Context, req *tg.UploadSaveFilePartRequest) error {
	api, err := a.upload(ctx)
	if err != nil {
		return err
	}
	ok, err := api.UploadSaveFilePart(ctx, req)
	if err != nil {
		return a.wrap(err)
	}
	if !ok {
		return fmt.Errorf("telegram: file part %d not saved", req.FilePart)
	}
	return nil
}

// SaveBigFilePart implements tgAPI.
func (a *liveAPI) SaveBigFilePart(ctx context.Context, req *tg.UploadSaveBigFilePartRequest) error {
	api, err := a.upload(ctx)
	if err != nil {
		return err
	}
	ok, err := api.UploadSaveBigFilePart(ctx, req)
	if err != nil {
		return a.wrap(err)
	}
	if !ok {
		return fmt.Errorf("telegram: big file part %d not saved", req.FilePart)
	}
	return nil
}

// SendMedia implements tgAPI.
func (a *liveAPI) SendMedia(ctx context.Context, req *tg.MessagesSendMediaRequest) (tg.UpdatesClass, error) {
	api, err := a.raw(ctx)
	if err != nil {
		return nil, err
	}
	req.Peer = a.peer
	updates, err := api.MessagesSendMedia(ctx, req)
	return updates, a.wrap(err)
}

// SendMessage implements tgAPI.
func (a *liveAPI) SendMessage(ctx context.Context, req *tg.MessagesSendMessageRequest) (tg.UpdatesClass, error) {
	api, err := a.raw(ctx)
	if err != nil {
		return nil, err
	}
	req.Peer = a.peer
	updates, err := api.MessagesSendMessage(ctx, req)
	return updates, a.wrap(err)
}

// messagesOf returns the messages of a messages.Messages answer.
func messagesOf(res tg.MessagesMessagesClass) ([]tg.MessageClass, error) {
	modified, ok := res.AsModified()
	if !ok {
		return nil, fmt.Errorf("telegram: unexpected answer %T", res)
	}
	return modified.GetMessages(), nil
}

// GetHistory implements tgAPI.
func (a *liveAPI) GetHistory(ctx context.Context, req *tg.MessagesGetHistoryRequest) ([]tg.MessageClass, error) {
	api, err := a.raw(ctx)
	if err != nil {
		return nil, err
	}
	req.Peer = a.peer
	res, err := api.MessagesGetHistory(ctx, req)
	if err != nil {
		return nil, a.wrap(err)
	}
	return messagesOf(res)
}

// GetMessages implements tgAPI.
func (a *liveAPI) GetMessages(ctx context.Context, ids []int) ([]tg.MessageClass, error) {
	api, err := a.raw(ctx)
	if err != nil {
		return nil, err
	}
	input := make([]tg.InputMessageClass, len(ids))
	for i, id := range ids {
		input[i] = &tg.InputMessageID{ID: id}
	}
	res, err := api.ChannelsGetMessages(ctx, &tg.ChannelsGetMessagesRequest{Channel: a.channel, ID: input})
	if err != nil {
		return nil, a.wrap(err)
	}
	return messagesOf(res)
}

// DeleteMessages implements tgAPI.
func (a *liveAPI) DeleteMessages(ctx context.Context, ids []int) error {
	api, err := a.raw(ctx)
	if err != nil {
		return err
	}
	for len(ids) > 0 {
		n := min(len(ids), maxDeleteIDs)
		_, err := api.ChannelsDeleteMessages(ctx, &tg.ChannelsDeleteMessagesRequest{Channel: a.channel, ID: ids[:n]})
		if err != nil {
			return a.wrap(err)
		}
		ids = ids[n:]
	}
	return nil
}

// GetFile implements tgAPI. gotd caches one pool per DC (of
// download_concurrency connections, through the middlewares) and uses
// the main session on the home DC.
func (a *liveAPI) GetFile(ctx context.Context, dc int, req *tg.UploadGetFileRequest) ([]byte, error) {
	client, err := a.conn.ready(ctx)
	if err != nil {
		return nil, err
	}
	inv, err := client.FileDC(ctx, dc)
	if err != nil {
		return nil, a.wrap(err)
	}
	res, err := tg.NewClient(inv).UploadGetFile(ctx, req)
	if err != nil {
		return nil, a.wrap(err)
	}
	file, ok := res.(*tg.UploadFile)
	if !ok {
		return nil, fmt.Errorf("telegram: unexpected answer %T to upload.getFile", res)
	}
	return file.Bytes, nil
}

// GetFileHashes implements tgAPI.
func (a *liveAPI) GetFileHashes(ctx context.Context, dc int, req *tg.UploadGetFileHashesRequest) ([]tg.FileHash, error) {
	client, err := a.conn.ready(ctx)
	if err != nil {
		return nil, err
	}
	inv, err := client.FileDC(ctx, dc)
	if err != nil {
		return nil, a.wrap(err)
	}
	hashes, err := tg.NewClient(inv).UploadGetFileHashes(ctx, req)
	if err != nil {
		return nil, a.wrap(err)
	}
	return hashes, nil
}

// AppConfig implements tgAPI.
func (a *liveAPI) AppConfig(ctx context.Context) (Limits, error) {
	limits := Limits{
		MaxParts:        defaultMaxParts,
		MaxPartsPremium: defaultMaxPartsPremium,
		CaptionMax:      defaultCaptionMax,
		MessageMax:      defaultMessageMax,
	}
	api, err := a.raw(ctx)
	if err != nil {
		return limits, err
	}
	res, err := api.HelpGetAppConfig(ctx, 0)
	if err != nil {
		return limits, a.wrap(err)
	}
	applyAppConfig(res, &limits)
	full, err := api.UsersGetFullUser(ctx, &tg.InputUserSelf{})
	if err != nil {
		return limits, a.wrap(err)
	}
	for _, u := range full.Users {
		if user, ok := u.(*tg.User); ok && user.Self {
			limits.Premium = user.Premium
		}
	}
	return limits, nil
}

// applyAppConfig copies the account limits from help.getAppConfig. Captions
// and messages deliberately use the default limits even for Premium, because
// Premium can lapse.
func applyAppConfig(res tg.HelpAppConfigClass, limits *Limits) {
	cfg, ok := res.(*tg.HelpAppConfig)
	if !ok {
		return
	}
	obj, ok := cfg.Config.(*tg.JSONObject)
	if !ok {
		return
	}
	for _, kv := range obj.Value {
		n, ok := kv.Value.(*tg.JSONNumber)
		if !ok || n.Value <= 0 {
			continue
		}
		switch kv.Key {
		case "upload_max_fileparts_default":
			limits.MaxParts = int(n.Value)
		case "upload_max_fileparts_premium":
			limits.MaxPartsPremium = int(n.Value)
		case "caption_length_limit_default":
			limits.CaptionMax = int(n.Value)
		case "message_length_limit_default":
			limits.MessageMax = int(n.Value)
		}
	}
}

// ChannelInfo implements tgAPI.
func (a *liveAPI) ChannelInfo(ctx context.Context) (ChannelInfo, error) {
	var info ChannelInfo
	api, err := a.raw(ctx)
	if err != nil {
		return info, err
	}
	full, err := api.ChannelsGetFullChannel(ctx, a.channel)
	if err != nil {
		return info, a.wrap(err)
	}
	if cf, ok := full.FullChat.(*tg.ChannelFull); ok {
		info.TTLPeriod, _ = cf.GetTTLPeriod()
	}
	for _, chat := range full.Chats {
		if ch, ok := chat.(*tg.Channel); ok && ch.ID == a.channel.ChannelID {
			info.Creator = ch.Creator
		}
	}
	top, err := a.GetHistory(ctx, &tg.MessagesGetHistoryRequest{Limit: 1})
	if err != nil {
		return info, err
	}
	if len(top) > 0 {
		info.TopMsgID = top[0].GetID()
	}
	return info, nil
}
