package telegram

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"time"

	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"

	"github.com/WunderWungiel/rclone-telegram/backend/telegram/index"
	"github.com/WunderWungiel/rclone-telegram/backend/telegram/record"
)

func (s *store) send(ctx context.Context, m *mutation, rec record.Record, media tg.InputMediaClass) (index.Msg, error) {
	text, err := record.Encode(rec)
	if err != nil {
		return index.Msg{}, err
	}
	var bytes [8]byte
	if _, err := rand.Read(bytes[:]); err != nil {
		return index.Msg{}, err
	}
	randomID := int64(binary.LittleEndian.Uint64(bytes[:]))

	var updates tg.UpdatesClass
	var ambiguous, duplicate bool
	err = s.pacer.Call(func() (bool, error) {
		var err error
		if media == nil {
			updates, err = s.api.SendMessage(ctx, &tg.MessagesSendMessageRequest{
				RandomID: randomID, Message: text,
			})
		} else {
			updates, err = s.api.SendMedia(ctx, &tg.MessagesSendMediaRequest{
				RandomID: randomID, Message: text, Media: media,
			})
		}
		duplicate = tgerr.Is(err, "RANDOM_ID_DUPLICATE")
		ambiguous = ambiguous || classify(err) == classTransient ||
			errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled)
		if duplicate {
			return false, err
		}
		// D6: a retry with the same random ID returns the original message.
		return shouldRetry(ctx, err)
	})
	var msg index.Msg
	var found bool
	if err == nil {
		msg, found, err = sentRecordFromUpdates(updates, randomID, text)
		if err != nil {
			return index.Msg{}, err
		}
	}

	if !found && (err == nil || ambiguous || duplicate) {
		// Leave the pacer slot before looking up history. The same pacer
		// can be configured to allow just one connection.
		lookupCtx := ctx
		if ctx.Err() != nil {
			// Telegram may have committed the record before cancellation.
			// Return its ID so the caller can settle it before unlocking.
			var cancel context.CancelFunc
			lookupCtx, cancel = context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
			defer cancel()
		}
		var lookupErr error
		msg, found, lookupErr = s.findSent(lookupCtx, m.floor, text)
		if lookupErr != nil {
			err = errors.Join(err, lookupErr)
		}
		if !found {
			s.mu.Lock()
			floor := m.floor
			if s.uncertainFloor != nil {
				floor = min(floor, *s.uncertainFloor)
			}
			s.uncertainFloor = &floor
			s.mu.Unlock()
			if err == nil {
				err = fmt.Errorf("telegram: sent record could not be found")
			}
		}
	}
	if !found {
		return index.Msg{}, err
	}
	s.mu.Lock()
	s.unapplied[msg.ID] = m.floor
	s.mu.Unlock()
	return msg, nil
}

// sentRecordFromUpdates matches the message ID Telegram assigned to this random ID.
// Some replies provide only part of the update, which the caller resolves
// through history.
func sentRecordFromUpdates(answer tg.UpdatesClass, randomID int64, text string) (index.Msg, bool, error) {
	var updates []tg.UpdateClass
	switch u := answer.(type) {
	case interface{ GetUpdates() []tg.UpdateClass }:
		updates = u.GetUpdates()
	case *tg.UpdateShort:
		updates = []tg.UpdateClass{u.Update}
	}
	var id int
	for _, update := range updates {
		if u, ok := update.(*tg.UpdateMessageID); ok && u.RandomID == randomID {
			id = u.ID
			break
		}
	}
	for _, update := range updates {
		u, ok := update.(*tg.UpdateNewChannelMessage)
		if !ok {
			continue
		}
		m, ok := u.Message.(*tg.Message)
		if !ok {
			continue
		}
		if id != 0 && m.ID == id && m.Message != text {
			return index.Msg{}, false, fmt.Errorf("telegram: random_id collision for message %d", id)
		}
		if (id == 0 || m.ID == id) && m.Message == text {
			msg, ok := toIndexMsg(m)
			return msg, ok, nil
		}
	}
	return index.Msg{}, false, nil
}

func (s *store) findSent(ctx context.Context, floor int, text string) (index.Msg, bool, error) {
	for {
		page, err := s.historyPage(ctx, floor)
		if err != nil || len(page) == 0 {
			return index.Msg{}, false, err
		}
		for _, raw := range page {
			if m, ok := raw.(*tg.Message); ok && m.Message == text {
				msg, ok := toIndexMsg(m)
				return msg, ok, nil
			}
		}
		last := page[len(page)-1].GetID()
		if last <= floor {
			return index.Msg{}, false, fmt.Errorf("telegram: history did not advance past message %d", floor)
		}
		floor = last
	}
}

func toIndexMsg(raw tg.MessageClass) (index.Msg, bool) {
	m, ok := raw.(*tg.Message)
	if !ok {
		return index.Msg{}, false
	}
	rec, err := record.Decode(m.Message)
	if err != nil {
		return index.Msg{}, false
	}
	msg := index.Msg{ID: m.ID, Date: int64(m.Date), Rec: rec}
	if media, ok := m.Media.(*tg.MessageMediaDocument); ok {
		if doc, ok := media.Document.(*tg.Document); ok {
			msg.Doc = &index.Doc{
				ID: doc.ID, AccessHash: doc.AccessHash, FileRef: doc.FileReference, DC: doc.DCID, Size: doc.Size,
			}
		}
	}
	return msg, true
}
