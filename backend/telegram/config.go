package telegram

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/WunderWungiel/rclone-telegram/backend/telegram/record"
	"github.com/gotd/contrib/middleware/floodwait"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/telegram/auth"
	"github.com/gotd/td/telegram/query/dialogs"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config/configmap"
	"github.com/rclone/rclone/fs/config/configstruct"
	"github.com/rclone/rclone/fs/config/obscure"
)

// maxTTLDays is the longest account self-destruct period Telegram
// accepts (D14: 730 days, 24 months).
const maxTTLDays = 730

// wizardFloodMax is the longest flood wait the wizard sits out; longer
// ones return an error asking the user to retry later.
const wizardFloodMax = 2 * time.Minute

// genesisScanIDs is how many of the oldest message ids HasGenesis reads.
const genesisScanIDs = 20

// errPasswordNeeded is returned by authAPI.SignIn when the account has a
// 2FA password.
var errPasswordNeeded = errors.New("telegram: 2FA password needed")

// authAPI is what the config wizard needs from Telegram.
type authAPI interface {
	// SendCode asks Telegram to send a login code and returns its hash.
	SendCode(ctx context.Context, phone string) (hash string, err error)
	// SignIn logs in with the code. It returns errPasswordNeeded when a
	// 2FA password is needed too.
	SignIn(ctx context.Context, phone, hash, code string) error
	// CheckPassword completes a login with the 2FA password.
	CheckPassword(ctx context.Context, pw string) error
	CreateChannel(ctx context.Context, title, about string) (id, accessHash int64, err error)
	// ResolveChannel finds a channel of the account and says if the
	// account created it.
	ResolveChannel(ctx context.Context, id int64) (accessHash int64, creator bool, err error)
	PostGenesis(ctx context.Context, id, accessHash int64) error
	HasGenesis(ctx context.Context, id, accessHash int64) (bool, error)
	AccountTTLDays(ctx context.Context) (int, error)
	SetAccountTTLDays(ctx context.Context, days int) error
}

// newAuthAPI opens the authAPI of a wizard run and returns it with the
// function that closes it. Replaced in tests.
var newAuthAPI = newLiveAuth

// wizardConns holds the authAPI of each remote being configured. The
// login needs the same connection from SendCode to SignIn, so it lives
// across the wizard's states, and is closed when the wizard ends.
var wizardConns = struct {
	sync.Mutex
	m map[string]*wizardConn
}{m: map[string]*wizardConn{}}

type wizardConn struct {
	api   authAPI
	close func()
	// scratch is the session storage of the wizard's client. The remote's
	// own session is replaced only by commitSession, after a login.
	scratch configmap.Simple
}

// wizardAPI returns the authAPI of remote name, opening it if needed.
// The client works on a scratch copy of the session: empty for a fresh
// login, else a copy of the current one.
func wizardAPI(ctx context.Context, name string, opt *Options, m configmap.Mapper, fresh bool) (authAPI, error) {
	wizardConns.Lock()
	defer wizardConns.Unlock()
	if c, ok := wizardConns.m[name]; ok {
		return c.api, nil
	}
	scratch := configmap.Simple{}
	if v, ok := m.Get("session"); ok && v != "" && !fresh {
		scratch["session"] = v
	}
	api, closeAPI, err := newAuthAPI(ctx, opt, scratch)
	if err != nil {
		return nil, err
	}
	wizardConns.m[name] = &wizardConn{api: api, close: closeAPI, scratch: scratch}
	return api, nil
}

// commitSession stores the session of the wizard's client in the remote.
// It is called only after a successful login.
func commitSession(name string, m configmap.Mapper) error {
	wizardConns.Lock()
	defer wizardConns.Unlock()
	c := wizardConns.m[name]
	if c == nil || c.scratch["session"] == "" {
		return errors.New("telegram: no session after login")
	}
	m.Set("session", c.scratch["session"])
	return nil
}

// closeWizard closes the connection of remote name, if any.
func closeWizard(name string) {
	wizardConns.Lock()
	c := wizardConns.m[name]
	delete(wizardConns.m, name)
	wizardConns.Unlock()
	if c != nil && c.close != nil {
		c.close()
	}
}

// configWizard implements RegInfo.Config. States:
//
//	""               send the code, ask code
//	code,<hash>[,r]  sign in (r: the code was already sent again once)
//	password         2FA
//	channel          ask: new channel or existing
//	channel_new      create the channel, or ask channel_id
//	channel_id       check an existing channel
//	ttl              ask to raise the account TTL
//	ttl_set          raise it
//
// The phone code hash travels in the state. The code and the password
// travel only in in.Result, and are never stored or logged.
func configWizard(ctx context.Context, name string, m configmap.Mapper, in fs.ConfigIn) (*fs.ConfigOut, error) {
	out, err := wizardStep(ctx, name, m, in)
	if out == nil || err != nil {
		closeWizard(name)
	}
	return out, err
}

func wizardStep(ctx context.Context, name string, m configmap.Mapper, in fs.ConfigIn) (*fs.ConfigOut, error) {
	opt := new(Options)
	if err := configstruct.Set(m, opt); err != nil {
		return nil, err
	}
	opt.FloodWaitMax = fs.Duration(wizardFloodMax)
	state, arg, _ := strings.Cut(in.State, ",")

	if state == "" || state == "relogin" {
		if opt.APIID == 0 || opt.APIHash == "" || opt.Phone == "" {
			return nil, errors.New("telegram: api_id, api_hash and phone must be set")
		}
		if state == "" {
			if v, _ := m.Get("session"); v != "" {
				return fs.ConfigConfirm("relogin", false, "relogin",
					"This remote is already logged in.\n\nLog in again? (the current session is kept until the new login succeeds)")
			}
		} else if in.Result != "true" {
			return afterLogin(opt)
		}
		closeWizard(name)
		api, err := wizardAPI(ctx, name, opt, m, true)
		if err != nil {
			return nil, err
		}
		return sendCode(ctx, api, opt.Phone, "")
	}
	api, err := wizardAPI(ctx, name, opt, m, false)
	if err != nil {
		return nil, err
	}

	switch state {
	case "code":
		hash, resent, _ := strings.Cut(arg, ",")
		err := api.SignIn(ctx, opt.Phone, hash, in.Result)
		switch {
		case err == nil:
			return loggedIn(name, m, opt)
		case errors.Is(err, errPasswordNeeded):
			return fs.ConfigPassword("password", "password", "Two-step verification password (not stored).")
		case tgerr.Is(err, "PHONE_CODE_INVALID"):
			return askCode(in.State, "wrong code, try again")
		case tgerr.Is(err, "PHONE_CODE_EXPIRED") && resent == "":
			return sendCode(ctx, api, opt.Phone, "r")
		case tgerr.Is(err, "PHONE_CODE_EXPIRED"):
			return nil, errors.New("telegram: the login code expired again, run the config again")
		}
		return nil, wizardErr("sign in", err)

	case "password":
		// rclone's interactive config obscures password answers.
		pw, rerr := obscure.Reveal(in.Result)
		if rerr != nil {
			pw = in.Result // plain text, from rc or a script
		}
		if pw == "" {
			out, _ := fs.ConfigPassword("password", "password", "Two-step verification password (not stored).")
			out.Error = "the password can't be empty"
			return out, nil
		}
		err := api.CheckPassword(ctx, pw)
		switch {
		case err == nil:
			return loggedIn(name, m, opt)
		case errors.Is(err, auth.ErrPasswordInvalid), tgerr.Is(err, "PASSWORD_HASH_INVALID"):
			out, _ := fs.ConfigPassword("password", "password", "Two-step verification password (not stored).")
			out.Error = "wrong password, try again"
			return out, nil
		}
		return nil, wizardErr("password check", err)

	case "channel":
		return fs.ConfigConfirm("channel_new", true, "channel",
			"Create a new private channel for the files?\n\nAnswer no to use an existing channel that this remote already created.")

	case "channel_new":
		if in.Result != "false" {
			return createChannel(ctx, name, api, m)
		}
		return askChannelID("")

	case "channel_id":
		return useChannel(ctx, api, m, in.Result)

	case "ttl":
		return askTTL(ctx, api)

	case "ttl_set":
		if in.Result == "true" {
			if err := api.SetAccountTTLDays(ctx, maxTTLDays); err != nil {
				return nil, fmt.Errorf("telegram: set account TTL: %w", err)
			}
		}
		return nil, nil
	}
	return nil, fmt.Errorf("telegram: unknown config state %q", in.State)
}

// sendCode sends a login code and asks for it. resent is "r" for the
// one allowed second send.
func sendCode(ctx context.Context, api authAPI, phone, resent string) (*fs.ConfigOut, error) {
	hash, err := api.SendCode(ctx, phone)
	if err != nil {
		return nil, wizardErr("send code", err)
	}
	state := "code," + hash
	msg := ""
	if resent != "" {
		state += "," + resent
		msg = "the code expired, a new one was sent"
	}
	return askCode(state, msg)
}

func askCode(state, msg string) (*fs.ConfigOut, error) {
	out, _ := fs.ConfigInput(state, "code", "Login code that Telegram sent to your account.")
	out.Error = msg
	return out, nil
}

// wizardErr wraps err of an RPC of the wizard. A flood wait that was too
// long to sit out tells the user to retry later.
func wizardErr(what string, err error) error {
	if classify(err) == classFlood {
		return fmt.Errorf("telegram: %s: Telegram asks to wait %v before trying again, wait and run the config again (%w)", what, floodWait(err), err)
	}
	return fmt.Errorf("telegram: %s: %w", what, err)
}

// loggedIn stores the new session and moves on.
func loggedIn(name string, m configmap.Mapper, opt *Options) (*fs.ConfigOut, error) {
	if err := commitSession(name, m); err != nil {
		return nil, err
	}
	return afterLogin(opt)
}

// afterLogin moves on to the channel, unless one is set already.
func afterLogin(opt *Options) (*fs.ConfigOut, error) {
	if opt.ChannelID != 0 {
		return fs.ConfigGoto("ttl")
	}
	return fs.ConfigGoto("channel")
}

// createChannel makes the channel and its genesis record. Creating is
// never retried: a second call would make a second channel.
func createChannel(ctx context.Context, name string, api authAPI, m configmap.Mapper) (*fs.ConfigOut, error) {
	id, hash, err := api.CreateChannel(ctx, "rclone "+name,
		"Storage of the rclone remote "+name+". Do not post here.")
	if err != nil {
		return nil, fmt.Errorf("telegram: create channel: %w", err)
	}
	if err := api.PostGenesis(ctx, id, hash); err != nil {
		return nil, fmt.Errorf("telegram: channel %d was created but posting its genesis record failed (%w): delete that channel in Telegram and run the config again", id, err)
	}
	setChannel(m, id, hash)
	return fs.ConfigGoto("ttl")
}

func setChannel(m configmap.Mapper, id, hash int64) {
	m.Set("channel_id", strconv.FormatInt(id, 10))
	m.Set("channel_access_hash", strconv.FormatInt(hash, 10))
}

func askChannelID(reason string) (*fs.ConfigOut, error) {
	out, _ := fs.ConfigInput("channel_id", "channel_id", "Id of an existing channel that this backend created.")
	out.Error = reason
	return out, nil
}

// useChannel checks an existing channel and stores it.
func useChannel(ctx context.Context, api authAPI, m configmap.Mapper, answer string) (*fs.ConfigOut, error) {
	id, err := parseChannelID(answer)
	if err != nil {
		return askChannelID(err.Error())
	}
	hash, creator, err := api.ResolveChannel(ctx, id)
	if err != nil {
		return askChannelID(fmt.Sprintf("can't open channel %d: %v", id, err))
	}
	if !creator {
		return askChannelID(fmt.Sprintf("you are not the creator of channel %d", id))
	}
	ok, err := api.HasGenesis(ctx, id, hash)
	if err != nil {
		return askChannelID(fmt.Sprintf("can't read channel %d: %v", id, err))
	}
	if !ok {
		return askChannelID(fmt.Sprintf("channel %d has no genesis record, so it isn't a store of this backend", id))
	}
	setChannel(m, id, hash)
	return fs.ConfigGoto("ttl")
}

// parseChannelID accepts a bare channel id or the -100 prefixed form.
func parseChannelID(s string) (int64, error) {
	s = strings.TrimSpace(s)
	id, err := strconv.ParseInt(s, 10, 64)
	if err != nil || id == 0 {
		return 0, errors.New("the channel id must be a number")
	}
	if id < 0 {
		rest, ok := strings.CutPrefix(strconv.FormatInt(-id, 10), "100")
		if !ok || rest == "" {
			return 0, errors.New("the channel id must be a number")
		}
		id, _ = strconv.ParseInt(rest, 10, 64)
	}
	return id, nil
}

// askTTL offers to raise the account self-destruct period, which
// otherwise deletes an idle account and its channels.
func askTTL(ctx context.Context, api authAPI) (*fs.ConfigOut, error) {
	days, err := api.AccountTTLDays(ctx)
	if err != nil {
		return nil, fmt.Errorf("telegram: get account TTL: %w", err)
	}
	if days >= maxTTLDays {
		return nil, nil
	}
	return fs.ConfigConfirm("ttl_set", true, "account_ttl", fmt.Sprintf(
		"Telegram deletes an account, with its channels, after %d days without a login.\n\nRaise this to the maximum of %d days?",
		days, maxTTLDays))
}

// liveAuth implements authAPI over a gotd client that stays connected
// until closed.
type liveAuth struct {
	client *telegram.Client
	api    *tg.Client
}

// newLiveAuth connects a gotd client with the remote's session storage
// and middlewares, and returns it with its close function. One client
// serves all wizard states, so SendCode and SignIn share a connection.
func newLiveAuth(ctx context.Context, opt *Options, m configmap.Mapper) (authAPI, func(), error) {
	waiter, _, client := newGotdClient(opt, m, func(_ context.Context, w floodwait.FloodWait) { logFloodWait("telegram login", w) })
	runCtx, cancel := context.WithCancel(context.Background())
	ready := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- waiter.Run(runCtx, func(ctx context.Context) error {
			return client.Run(ctx, func(ctx context.Context) error {
				close(ready)
				<-ctx.Done()
				return ctx.Err()
			})
		})
	}()
	closeFn := func() {
		cancel()
		if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
			fs.Errorf(nil, "telegram: closing login connection: %v", err)
		}
	}
	select {
	case <-ready:
	case err := <-done:
		cancel()
		return nil, nil, fmt.Errorf("telegram: connect: %w", err)
	case <-ctx.Done():
		closeFn()
		return nil, nil, ctx.Err()
	}
	return &liveAuth{client: client, api: client.API()}, closeFn, nil
}

var _ authAPI = (*liveAuth)(nil)

// SendCode implements authAPI.
func (l *liveAuth) SendCode(ctx context.Context, phone string) (string, error) {
	sent, err := l.client.Auth().SendCode(ctx, phone, auth.SendCodeOptions{})
	if err != nil {
		return "", err
	}
	s, ok := sent.(*tg.AuthSentCode)
	if !ok {
		return "", fmt.Errorf("unexpected answer %T", sent)
	}
	return s.PhoneCodeHash, nil
}

// SignIn implements authAPI.
func (l *liveAuth) SignIn(ctx context.Context, phone, hash, code string) error {
	_, err := l.client.Auth().SignIn(ctx, phone, code, hash)
	if errors.Is(err, auth.ErrPasswordAuthNeeded) {
		return errPasswordNeeded
	}
	return err
}

// CheckPassword implements authAPI.
func (l *liveAuth) CheckPassword(ctx context.Context, pw string) error {
	_, err := l.client.Auth().Password(ctx, pw)
	return err
}

// CreateChannel implements authAPI. It makes a private broadcast channel.
func (l *liveAuth) CreateChannel(ctx context.Context, title, about string) (int64, int64, error) {
	res, err := l.api.ChannelsCreateChannel(ctx, &tg.ChannelsCreateChannelRequest{
		Broadcast: true,
		Title:     title,
		About:     about,
	})
	if err != nil {
		return 0, 0, err
	}
	var chats []tg.ChatClass
	switch u := res.(type) {
	case *tg.Updates:
		chats = u.Chats
	case *tg.UpdatesCombined:
		chats = u.Chats
	}
	for _, c := range chats {
		if ch, ok := c.(*tg.Channel); ok {
			return ch.ID, ch.AccessHash, nil
		}
	}
	return 0, 0, errors.New("the new channel is missing from the answer")
}

// ResolveChannel implements authAPI. It looks the channel up in the
// account's dialogs, since the access hash isn't known yet.
func (l *liveAuth) ResolveChannel(ctx context.Context, id int64) (int64, bool, error) {
	var hash int64
	var creator, found bool
	err := dialogs.NewQueryBuilder(l.api).GetDialogs().BatchSize(100).ForEach(ctx, func(ctx context.Context, e dialogs.Elem) error {
		if p, ok := e.Peer.(*tg.InputPeerChannel); ok && p.ChannelID == id {
			hash, found = p.AccessHash, true
			if ch, ok := e.Entities.Channels()[id]; ok {
				creator = ch.Creator
			}
			return errStopDialogs
		}
		return nil
	})
	if err != nil && !errors.Is(err, errStopDialogs) {
		return 0, false, err
	}
	if !found {
		return 0, false, errors.New("not found among your chats")
	}
	return hash, creator, nil
}

var errStopDialogs = errors.New("stop")

// PostGenesis implements authAPI.
func (l *liveAuth) PostGenesis(ctx context.Context, id, accessHash int64) error {
	text, err := record.Encode(record.Record{K: record.KindGenesis, Nonce: record.NewNonce()})
	if err != nil {
		return err
	}
	var rid [8]byte
	if _, err := rand.Read(rid[:]); err != nil {
		return err
	}
	_, err = l.api.MessagesSendMessage(ctx, &tg.MessagesSendMessageRequest{
		Peer:     &tg.InputPeerChannel{ChannelID: id, AccessHash: accessHash},
		Message:  text,
		RandomID: int64(binary.LittleEndian.Uint64(rid[:])),
	})
	return err
}

// HasGenesis implements authAPI. Genesis is the first message the
// backend posts, so only the oldest ids are read.
func (l *liveAuth) HasGenesis(ctx context.Context, id, accessHash int64) (bool, error) {
	ids := make([]tg.InputMessageClass, genesisScanIDs)
	for i := range ids {
		ids[i] = &tg.InputMessageID{ID: i + 1}
	}
	res, err := l.api.ChannelsGetMessages(ctx, &tg.ChannelsGetMessagesRequest{
		Channel: &tg.InputChannel{ChannelID: id, AccessHash: accessHash},
		ID:      ids,
	})
	if err != nil {
		return false, err
	}
	msgs, err := messagesOf(res)
	if err != nil {
		return false, err
	}
	for _, msg := range msgs {
		if m, ok := msg.(*tg.Message); ok {
			if r, err := record.Decode(m.Message); err == nil && r.K == record.KindGenesis {
				return true, nil
			}
		}
	}
	return false, nil
}

// AccountTTLDays implements authAPI.
func (l *liveAuth) AccountTTLDays(ctx context.Context) (int, error) {
	ttl, err := l.api.AccountGetAccountTTL(ctx)
	if err != nil {
		return 0, err
	}
	return ttl.Days, nil
}

// SetAccountTTLDays implements authAPI.
func (l *liveAuth) SetAccountTTLDays(ctx context.Context, days int) error {
	_, err := l.api.AccountSetAccountTTL(ctx, tg.AccountDaysTTL{Days: days})
	return err
}
