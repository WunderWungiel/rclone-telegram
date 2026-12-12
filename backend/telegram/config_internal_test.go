package telegram

import (
	"context"
	"errors"
	"testing"

	"github.com/gotd/td/tgerr"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config/configmap"
	"github.com/rclone/rclone/fs/config/obscure"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	testCode     = "24680"
	testPassword = "hunter2-secret"
)

// fakeAuth is a scripted authAPI.
type fakeAuth struct {
	m configmap.Mapper

	sendCodes, signIns, passwords       int
	creates, resolves, geneses, hasGens int
	setTTLs                             int
	lastTTL                             int
	lastCode, lastPassword              string
	hashes                              []string

	sendErr      error
	signInErrs   []error // consumed one per SignIn call
	passwordErrs []error
	createErr    error
	creator      bool
	hasGenesis   bool
	ttl          int
}

func newFakeAuth(m configmap.Mapper) *fakeAuth {
	return &fakeAuth{m: m, creator: true, hasGenesis: true, ttl: maxTTLDays}
}

func (f *fakeAuth) SendCode(ctx context.Context, phone string) (string, error) {
	f.sendCodes++
	h := "hash" + string(rune('0'+f.sendCodes))
	f.hashes = append(f.hashes, h)
	if f.sendErr != nil {
		return "", f.sendErr
	}
	return h, nil
}

func (f *fakeAuth) SignIn(ctx context.Context, phone, hash, code string) error {
	f.signIns++
	f.lastCode = code
	if len(f.signInErrs) > 0 {
		err := f.signInErrs[0]
		f.signInErrs = f.signInErrs[1:]
		if err != nil {
			return err
		}
	}
	f.m.Set("session", "c2Vzc2lvbg==")
	return nil
}

func (f *fakeAuth) CheckPassword(ctx context.Context, pw string) error {
	f.passwords++
	f.lastPassword = pw
	if len(f.passwordErrs) > 0 {
		err := f.passwordErrs[0]
		f.passwordErrs = f.passwordErrs[1:]
		return err
	}
	return nil
}

func (f *fakeAuth) CreateChannel(ctx context.Context, title, about string) (int64, int64, error) {
	f.creates++
	if f.createErr != nil {
		return 0, 0, f.createErr
	}
	return 4242, 9999, nil
}

func (f *fakeAuth) ResolveChannel(ctx context.Context, id int64) (int64, bool, error) {
	f.resolves++
	return 5555, f.creator, nil
}

func (f *fakeAuth) PostGenesis(ctx context.Context, id, hash int64) error {
	f.geneses++
	return nil
}

func (f *fakeAuth) HasGenesis(ctx context.Context, id, hash int64) (bool, error) {
	f.hasGens++
	return f.hasGenesis, nil
}

func (f *fakeAuth) AccountTTLDays(ctx context.Context) (int, error) { return f.ttl, nil }

func (f *fakeAuth) SetAccountTTLDays(ctx context.Context, days int) error {
	f.setTTLs++
	f.lastTTL = days
	return nil
}

// wizardRun is the outcome of driving the wizard to its end.
type wizardRun struct {
	m      configmap.Simple
	api    *fakeAuth
	asked  []string // names of the options asked
	errors []string // ConfigOut.Error texts shown
	closes int
	err    error
}

// runWizard installs api as the authAPI and drives the wizard, answering
// each question from answers (by option name; a missing name is "").
func runWizard(t *testing.T, m configmap.Simple, api *fakeAuth, answers map[string][]string) *wizardRun {
	t.Helper()
	run := &wizardRun{m: m, api: api}
	closeWizard("TestRemote") // a test that stopped midway leaves its client
	t.Cleanup(func() { closeWizard("TestRemote") })
	plain := len(answers["plain"]) > 0
	old := newAuthAPI
	newAuthAPI = func(ctx context.Context, opt *Options, mm configmap.Mapper) (authAPI, func(), error) {
		// The wizard's client keeps its session in mm, not in the remote.
		api.m = mm
		if v, _ := mm.Get("session"); v == "" {
			mm.Set("session", "c2Vzc2lvbg==") // gotd stores the key on connect
		}
		return api, func() { run.closes++ }, nil
	}
	t.Cleanup(func() { newAuthAPI = old })

	in := fs.ConfigIn{}
	for i := 0; i < 50; i++ {
		out, err := configWizard(context.Background(), "TestRemote", m, in)
		if err != nil {
			run.err = err
			return run
		}
		if out == nil {
			return run
		}
		if out.Error != "" {
			run.errors = append(run.errors, out.Error)
		}
		if out.Option != nil {
			run.asked = append(run.asked, out.Option.Name)
			q := answers[out.Option.Name]
			if len(q) == 0 {
				return run // the script has no answer: stop here
			}
			ans := q[0]
			if out.Option.IsPassword && !plain {
				ans = obscure.MustObscure(ans) // as rclone's interactive config does
			}
			answers[out.Option.Name] = q[1:]
			in = fs.ConfigIn{State: out.State, Result: ans}
		} else {
			in = fs.ConfigIn{State: out.State, Result: out.Result}
		}
	}
	t.Fatal("wizard did not finish")
	return nil
}

func baseMap() configmap.Simple {
	return configmap.Simple{"api_id": "1234", "api_hash": "abcdef", "phone": "+10000000000"}
}

func TestWizardHappyPathNewChannel(t *testing.T) {
	m := baseMap()
	api := newFakeAuth(m)
	run := runWizard(t, m, api, map[string][]string{
		"code":    {testCode},
		"channel": {"true"},
	})
	require.NoError(t, run.err)
	assert.Equal(t, []string{"code", "channel"}, run.asked[:2])
	assert.NotEmpty(t, m["session"])
	assert.Equal(t, "4242", m["channel_id"])
	assert.Equal(t, "9999", m["channel_access_hash"])
	assert.Equal(t, 1, api.creates)
	assert.Equal(t, 1, api.geneses)
	assert.Equal(t, testCode, api.lastCode)
	for k, v := range m {
		assert.NotEqual(t, testCode, v, k)
		assert.NotEqual(t, "hash1", v, k)
	}
	assert.Equal(t, 1, run.closes)
}

func TestWizard2FA(t *testing.T) {
	m := baseMap()
	api := newFakeAuth(m)
	api.signInErrs = []error{errPasswordNeeded}
	run := runWizard(t, m, api, map[string][]string{
		"code":     {testCode},
		"password": {testPassword},
		"channel":  {"true"},
	})
	require.NoError(t, run.err)
	assert.Contains(t, run.asked, "password")
	assert.Equal(t, 1, api.passwords)
	assert.Equal(t, testPassword, api.lastPassword)
	for k, v := range m {
		assert.NotContains(t, v, testPassword, k)
	}
}

func TestWizardWrongPasswordReasks(t *testing.T) {
	m := baseMap()
	api := newFakeAuth(m)
	api.signInErrs = []error{errPasswordNeeded}
	api.passwordErrs = []error{tgerr.New(400, "PASSWORD_HASH_INVALID")}
	run := runWizard(t, m, api, map[string][]string{
		"code":     {testCode},
		"password": {"bad", testPassword},
		"channel":  {"true"},
	})
	require.NoError(t, run.err)
	assert.Equal(t, 2, api.passwords)
	assert.Len(t, run.errors, 1)
}

func TestWizardWrongCodeReasks(t *testing.T) {
	m := baseMap()
	api := newFakeAuth(m)
	api.signInErrs = []error{tgerr.New(400, "PHONE_CODE_INVALID")}
	run := runWizard(t, m, api, map[string][]string{
		"code":    {"00000", testCode},
		"channel": {"true"},
	})
	require.NoError(t, run.err)
	assert.Equal(t, 2, api.signIns)
	assert.Equal(t, 1, api.sendCodes)
	require.Len(t, run.errors, 1)
	assert.Contains(t, run.errors[0], "wrong code")
}

func TestWizardExpiredCodeResendsOnce(t *testing.T) {
	m := baseMap()
	api := newFakeAuth(m)
	api.signInErrs = []error{tgerr.New(400, "PHONE_CODE_EXPIRED")}
	run := runWizard(t, m, api, map[string][]string{
		"code":    {"11111", testCode},
		"channel": {"true"},
	})
	require.NoError(t, run.err)
	assert.Equal(t, 2, api.sendCodes)
	assert.Equal(t, 2, api.signIns)

	// A second expiry is an error, not a third SendCode.
	m = baseMap()
	api = newFakeAuth(m)
	api.signInErrs = []error{tgerr.New(400, "PHONE_CODE_EXPIRED"), tgerr.New(400, "PHONE_CODE_EXPIRED")}
	run = runWizard(t, m, api, map[string][]string{"code": {"1", "2"}})
	require.Error(t, run.err)
	assert.Equal(t, 2, api.sendCodes)
	assert.Equal(t, 1, run.closes)
}

func TestWizardCreateChannelNotRetried(t *testing.T) {
	m := baseMap()
	api := newFakeAuth(m)
	api.createErr = tgerr.New(500, "RPC_CALL_FAIL")
	run := runWizard(t, m, api, map[string][]string{
		"code":    {testCode},
		"channel": {"true"},
	})
	require.Error(t, run.err)
	assert.Equal(t, 1, api.creates)
	assert.Equal(t, 0, api.geneses)
	assert.Empty(t, m["channel_id"])
	assert.Equal(t, 1, run.closes)
}

func TestWizardExistingChannelNeedsGenesis(t *testing.T) {
	m := baseMap()
	api := newFakeAuth(m)
	api.hasGenesis = false
	run := runWizard(t, m, api, map[string][]string{
		"code":       {testCode},
		"channel":    {"false"},
		"channel_id": {"123"},
	})
	require.NoError(t, run.err)
	assert.Equal(t, []string{"code", "channel", "channel_id", "channel_id"}, run.asked)
	require.NotEmpty(t, run.errors)
	assert.Contains(t, run.errors[0], "genesis")
	assert.Empty(t, m["channel_id"])
	assert.Equal(t, 0, api.creates)
}

func TestWizardExistingChannelNotCreator(t *testing.T) {
	m := baseMap()
	api := newFakeAuth(m)
	api.creator = false
	run := runWizard(t, m, api, map[string][]string{
		"code":       {testCode},
		"channel":    {"false"},
		"channel_id": {"123"},
	})
	require.NotEmpty(t, run.errors)
	assert.Contains(t, run.errors[0], "creator")
	assert.Empty(t, m["channel_id"])
}

func TestWizardExistingChannelAccepted(t *testing.T) {
	m := baseMap()
	api := newFakeAuth(m)
	run := runWizard(t, m, api, map[string][]string{
		"code":       {testCode},
		"channel":    {"false"},
		"channel_id": {"123"},
	})
	require.NoError(t, run.err)
	assert.Equal(t, "123", m["channel_id"])
	assert.Equal(t, "5555", m["channel_access_hash"])
	assert.Equal(t, 0, api.creates)
}

func TestWizardReconnectSkipsChannel(t *testing.T) {
	m := baseMap()
	m["channel_id"] = "4242"
	m["channel_access_hash"] = "9999"
	api := newFakeAuth(m)
	run := runWizard(t, m, api, map[string][]string{"code": {testCode}})
	require.NoError(t, run.err)
	assert.Equal(t, 0, api.creates)
	assert.Equal(t, 0, api.geneses)
	assert.NotContains(t, run.asked, "channel")
	assert.Equal(t, "4242", m["channel_id"])
}

func TestWizardTTLRaised(t *testing.T) {
	for _, tc := range []struct {
		answer string
		sets   int
	}{{"true", 1}, {"false", 0}} {
		m := baseMap()
		m["channel_id"] = "4242"
		api := newFakeAuth(m)
		api.ttl = 180
		run := runWizard(t, m, api, map[string][]string{
			"code":        {testCode},
			"account_ttl": {tc.answer},
		})
		require.NoError(t, run.err)
		assert.Equal(t, tc.sets, api.setTTLs, tc.answer)
		if tc.sets > 0 {
			assert.Equal(t, maxTTLDays, api.lastTTL)
		}
	}
}

func TestWizardTTLAlreadyMax(t *testing.T) {
	m := baseMap()
	m["channel_id"] = "4242"
	api := newFakeAuth(m)
	run := runWizard(t, m, api, map[string][]string{"code": {testCode}})
	require.NoError(t, run.err)
	assert.NotContains(t, run.asked, "account_ttl")
	assert.Equal(t, 0, api.setTTLs)
}

func TestErrPasswordNeededIsDistinct(t *testing.T) {
	assert.False(t, errors.Is(errPasswordNeeded, ErrAuth))
}

func TestWizardPlainPasswordWorks(t *testing.T) {
	m := baseMap()
	api := newFakeAuth(m)
	api.signInErrs = []error{errPasswordNeeded}
	run := runWizard(t, m, api, map[string][]string{
		"code":     {testCode},
		"password": {testPassword},
		"channel":  {"true"},
		"plain":    {"1"},
	})
	require.NoError(t, run.err)
	assert.Equal(t, testPassword, api.lastPassword)
}

func TestWizardEmptyPasswordNotSent(t *testing.T) {
	m := baseMap()
	api := newFakeAuth(m)
	api.signInErrs = []error{errPasswordNeeded}
	run := runWizard(t, m, api, map[string][]string{
		"code":     {testCode},
		"password": {""},
	})
	require.NoError(t, run.err)
	assert.Equal(t, 0, api.passwords)
	require.Len(t, run.errors, 1)
	assert.Contains(t, run.errors[0], "empty")
}

func TestWizardReloginNoKeepsSession(t *testing.T) {
	m := baseMap()
	m["session"] = "b2xk"
	m["channel_id"] = "4242"
	api := newFakeAuth(m)
	run := runWizard(t, m, api, map[string][]string{"relogin": {"false"}})
	require.NoError(t, run.err)
	assert.Equal(t, "b2xk", m["session"])
	assert.Equal(t, 0, api.sendCodes)
	assert.Equal(t, 1, run.closes)
}

func TestWizardReloginAbortKeepsSession(t *testing.T) {
	m := baseMap()
	m["session"] = "b2xk"
	api := newFakeAuth(m)
	api.sendErr = errors.New("boom")
	run := runWizard(t, m, api, map[string][]string{"relogin": {"true"}})
	require.Error(t, run.err)
	assert.Equal(t, "b2xk", m["session"])

	// Abort at the code prompt: the wizard just stops asking.
	m = baseMap()
	m["session"] = "b2xk"
	api = newFakeAuth(m)
	runWizard(t, m, api, map[string][]string{"relogin": {"true"}})
	assert.Equal(t, "b2xk", m["session"])
}

func TestWizardReloginStoresNewSession(t *testing.T) {
	m := baseMap()
	m["session"] = "b2xk"
	m["channel_id"] = "4242"
	api := newFakeAuth(m)
	run := runWizard(t, m, api, map[string][]string{
		"relogin": {"true"},
		"code":    {testCode},
	})
	require.NoError(t, run.err)
	assert.Equal(t, "c2Vzc2lvbg==", m["session"])
}

func TestWizardFloodTellsToWait(t *testing.T) {
	m := baseMap()
	api := newFakeAuth(m)
	api.sendErr = tgerr.New(420, "FLOOD_WAIT_900")
	run := runWizard(t, m, api, nil)
	require.Error(t, run.err)
	assert.Contains(t, run.err.Error(), "wait")
}
