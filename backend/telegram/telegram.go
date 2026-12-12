// Package telegram provides an rclone backend that stores files as
// documents in a private Telegram channel, through a user account.
//
// Every message the backend posts is a record (see package record), so the
// channel can always be re-indexed from scratch.
package telegram

import (
	"context"
	"errors"
	"time"

	"github.com/rclone/rclone/backend/overview"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config"
	"github.com/rclone/rclone/fs/config/configmap"
	"github.com/rclone/rclone/lib/encoder"
)

const (
	defaultChunkSize   = 1 << 30
	defaultConcurrency = 4
	defaultEncoding    = encoder.Base | encoder.EncodeInvalidUtf8
)

// Register with Fs
func init() {
	fs.Register(&fs.RegInfo{
		Name:        "telegram",
		Description: "Telegram (files stored in a private channel)",
		NewFs:       NewFs,
		Config:      configWizard,
		Overview: &overview.BackendConfig{
			Backend:          "telegram",
			Name:             "Telegram",
			Tier:             "Tier 4",
			Maintainers:      "Third party",
			FeaturesScore:    1,
			IntegrationTests: "Not yet",
			DataIntegrity:    "Hash",
			Performance:      "Medium",
			Adoption:         "Experimental",
			Docs:             "Partial",
			Security:         "Medium",
			Virtual:          false,
			Remote:           "TestTelegram:",
			Hashes:           []string{"md5", "sha1"},
			Precision:        1,
		},
		Options: []fs.Option{{
			Name:    "api_id",
			Help:    "Telegram API id.\n\nGet one at https://my.telegram.org/apps.",
			Default: 0,
		}, {
			Name:      "api_hash",
			Help:      "Telegram API hash.\n\nGet one at https://my.telegram.org/apps.",
			Sensitive: true,
		}, {
			Name:      "phone",
			Help:      "Phone number of the Telegram account, with country code.",
			Sensitive: true,
		}, {
			Name:      "session",
			Help:      "Login session.\n\nSet automatically by rclone config.",
			Advanced:  true,
			Sensitive: true,
		}, {
			Name:    "channel_id",
			Help:    "Id of the channel that holds the files.\n\nSet by rclone config.",
			Default: int64(0),
		}, {
			Name:     "channel_access_hash",
			Help:     "Access hash of the channel.\n\nSet automatically by rclone config.",
			Default:  int64(0),
			Advanced: true,
		}, {
			Name:     "db_path",
			Help:     "Path of the local index database.\n\nLeave empty to use the default location in the rclone cache directory.",
			Default:  "",
			Advanced: true,
		}, {
			Name:     "chunk_size",
			Help:     "Size of one part of a file.\n\nFiles larger than this are split into parts.",
			Default:  fs.SizeSuffix(defaultChunkSize),
			Advanced: true,
		}, {
			Name:     "upload_concurrency",
			Help:     "Number of parts uploaded in parallel per file.",
			Default:  defaultConcurrency,
			Advanced: true,
		}, {
			Name:     "download_concurrency",
			Help:     "Number of parts downloaded in parallel per file.",
			Default:  defaultConcurrency,
			Advanced: true,
		}, {
			Name:     "flood_wait_max",
			Help:     "Longest Telegram flood wait to sit out.\n\nA longer wait fails the operation with a retry-after error.",
			Default:  fs.Duration(10 * time.Minute),
			Advanced: true,
		}, {
			Name:     "orphan_age",
			Help:     "Age after which parts of an unfinished upload are deleted.",
			Default:  fs.Duration(24 * time.Hour),
			Advanced: true,
		}, {
			Name:     "db_backup_interval",
			Help:     "How often to back up the index database to the channel.",
			Default:  fs.Duration(time.Hour),
			Advanced: true,
		}, {
			Name:     config.ConfigEncoding,
			Help:     config.ConfigEncodingHelp,
			Advanced: true,
			Default:  defaultEncoding,
		}},
	})
}

// Options defines the configuration for this backend
type Options struct {
	APIID               int                  `config:"api_id"`
	APIHash             string               `config:"api_hash"`
	Phone               string               `config:"phone"`
	Session             string               `config:"session"`
	ChannelID           int64                `config:"channel_id"`
	ChannelAccessHash   int64                `config:"channel_access_hash"`
	DBPath              string               `config:"db_path"`
	ChunkSize           fs.SizeSuffix        `config:"chunk_size"`
	UploadConcurrency   int                  `config:"upload_concurrency"`
	DownloadConcurrency int                  `config:"download_concurrency"`
	FloodWaitMax        fs.Duration          `config:"flood_wait_max"`
	OrphanAge           fs.Duration          `config:"orphan_age"`
	DBBackupInterval    fs.Duration          `config:"db_backup_interval"`
	Enc                 encoder.MultiEncoder `config:"encoding"`
}

// NewFs constructs an Fs from the path, container:path
func NewFs(ctx context.Context, name, root string, m configmap.Mapper) (fs.Fs, error) {
	return nil, errors.New("telegram: not implemented")
}
