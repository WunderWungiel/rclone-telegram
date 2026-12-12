package telegram

import (
	"context"
	"testing"

	"github.com/gotd/td/tg"
	"github.com/rclone/rclone/fs"
	"github.com/stretchr/testify/require"

	"github.com/WunderWungiel/rclone-telegram/backend/telegram/record"
)

type sendRecorder struct {
	*fakeTG
	randomIDs []int64
}

func (a *sendRecorder) SendMessage(ctx context.Context, req *tg.MessagesSendMessageRequest) (tg.UpdatesClass, error) {
	a.randomIDs = append(a.randomIDs, req.RandomID)
	return a.fakeTG.SendMessage(ctx, req)
}

func storeMedia(t *testing.T, fake *fakeTG) *tg.InputMediaUploadedDocument {
	t.Helper()
	require.NoError(t, fake.SaveFilePart(t.Context(), &tg.UploadSaveFilePartRequest{
		FileID: 1, Bytes: []byte("a"),
	}))
	return &tg.InputMediaUploadedDocument{File: &tg.InputFile{ID: 1, Parts: 1, Name: "part"}}
}

func TestSendSetsStableRandomID(t *testing.T) {
	opt := storeOptions(t)
	api := &sendRecorder{fakeTG: newFakeTG(t)}
	api.failNext[mSendMessage] = []error{tgErr(500, "RPC_CALL_FAIL", 0)}
	s := testStore(t, t.Context(), &opt, api)
	m := s.begin()
	defer s.end(m)
	msg, err := s.send(t.Context(), m, storeDir("dir"), nil)
	require.NoError(t, err)
	require.Len(t, api.randomIDs, 2)
	require.Equal(t, api.randomIDs[0], api.randomIDs[1])
	require.Len(t, api.msgs, 1)
	require.Equal(t, 1, msg.ID)
}

func TestSendAmbiguousNoDuplicate(t *testing.T) {
	for _, retries := range []int{1, 2} {
		t.Run(map[int]string{1: "history fallback", 2: "same random ID"}[retries], func(t *testing.T) {
			ctx, ci := fs.AddConfig(t.Context())
			ci.LowLevelRetries = retries
			ci.MaxConnections = 1
			opt := storeOptions(t)
			fake := newFakeTG(t)
			fake.dropReplyNext[mSendMedia] = 1
			s := testStore(t, ctx, &opt, fake)
			m := s.begin()
			defer s.end(m)
			rec := record.Record{K: record.KindPart, ID: record.NewID(), PartSize: 1}
			msg, err := s.send(ctx, m, rec, storeMedia(t, fake))
			require.NoError(t, err)
			require.NotNil(t, msg.Doc)
			require.Equal(t, int64(1), msg.Doc.Size)
			require.Equal(t, 1, msg.ID)
			require.Len(t, fake.msgs, 1)
			text, err := record.Encode(rec)
			require.NoError(t, err)
			require.Equal(t, text, fake.msgs[msg.ID].text)
			require.Equal(t, retries, fake.calls[mSendMedia])
		})
	}
}

type deletedSendReply struct {
	*fakeTG
}

func (a *deletedSendReply) SendMessage(ctx context.Context, req *tg.MessagesSendMessageRequest) (tg.UpdatesClass, error) {
	updates, err := a.fakeTG.SendMessage(ctx, req)
	if err == errFakeTransport {
		id := a.randomIDs[req.RandomID]
		if err := a.DeleteMessages(ctx, []int{id}); err != nil {
			return nil, err
		}
	}
	return updates, err
}

func TestSendDuplicateAfterDeletionStops(t *testing.T) {
	ctx, ci := fs.AddConfig(t.Context())
	ci.LowLevelRetries = 4
	opt := storeOptions(t)
	api := &deletedSendReply{fakeTG: newFakeTG(t)}
	api.dropReplyNext[mSendMessage] = 1
	s := testStore(t, ctx, &opt, api)
	m := s.begin()
	defer s.end(m)
	_, err := s.send(ctx, m, storeDir("dir"), nil)
	require.ErrorContains(t, err, "RANDOM_ID_DUPLICATE")
	require.Equal(t, 2, api.calls[mSendMessage])
	require.Equal(t, 1, api.calls[mGetHistory])
	require.Empty(t, api.msgs)
}
