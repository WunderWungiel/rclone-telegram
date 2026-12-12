package telegram

import (
	"context"

	"github.com/gotd/td/tg"
)

// tgAPI is every Telegram call the backend makes. The channel is bound
// into the implementation: requests that name a peer have it replaced by
// the channel.
//
// The live implementation is liveAPI (conn.go); unit tests use fakeTG.
type tgAPI interface {
	// SaveFilePart uploads a piece of a file of at most 10 MiB.
	SaveFilePart(ctx context.Context, req *tg.UploadSaveFilePartRequest) error
	// SaveBigFilePart uploads a piece of a larger file.
	SaveBigFilePart(ctx context.Context, req *tg.UploadSaveBigFilePartRequest) error
	// SendMedia posts a message with media to the channel.
	SendMedia(ctx context.Context, req *tg.MessagesSendMediaRequest) (tg.UpdatesClass, error)
	// SendMessage posts a text message to the channel.
	SendMessage(ctx context.Context, req *tg.MessagesSendMessageRequest) (tg.UpdatesClass, error)
	// GetHistory returns a page of the channel's messages, newest first.
	GetHistory(ctx context.Context, req *tg.MessagesGetHistoryRequest) ([]tg.MessageClass, error)
	// GetMessages returns the channel's messages by id. A deleted id
	// gives a *tg.MessageEmpty.
	GetMessages(ctx context.Context, ids []int) ([]tg.MessageClass, error)
	// DeleteMessages deletes the channel's messages by id.
	DeleteMessages(ctx context.Context, ids []int) error
	// GetFile reads a span of a document stored on data center dc.
	GetFile(ctx context.Context, dc int, req *tg.UploadGetFileRequest) ([]byte, error)
	// GetFileHashes returns SHA-256 hashes of 128 KiB blocks of a document.
	GetFileHashes(ctx context.Context, dc int, req *tg.UploadGetFileHashesRequest) ([]tg.FileHash, error)
	// AppConfig returns the account's limits.
	AppConfig(ctx context.Context) (Limits, error)
	// ChannelInfo returns facts about the channel.
	ChannelInfo(ctx context.Context) (ChannelInfo, error)
}

// Limits are the account's limits, from help.getAppConfig.
type Limits struct {
	MaxParts        int  // upload_max_fileparts_default
	MaxPartsPremium int  // upload_max_fileparts_premium
	CaptionMax      int  // caption_length_limit_default
	MessageMax      int  // message_length_limit_default
	Premium         bool // the account has Telegram Premium
}

// Default limits, used where help.getAppConfig doesn't say.
const (
	defaultMaxParts        = 4000
	defaultMaxPartsPremium = 8000
	defaultCaptionMax      = 1024
	defaultMessageMax      = 4096
)

// ChannelInfo is what the backend needs to know about its channel.
type ChannelInfo struct {
	TTLPeriod int  // auto-delete period in seconds, 0 if off
	Creator   bool // the account created the channel
	TopMsgID  int  // id of the newest message, 0 if none
}
