# rclone-telegram

Use a dedicated Telegram account and treat the remote as an experimental
extra copy. Telegram can throttle or ban accounts using third-party
clients, and account deletion takes the channel with it. Telegram is
not a backup provider. Keep a separate 3-2-1 backup that you can restore
without Telegram. [Telegram API guidance](https://core.telegram.org/api/obtaining_api_id)

This custom [rclone](https://rclone.org/) build adds a `telegram` backend
to rclone v1.76.0. It stores files as documents in a private channel and
uses a local SQLite index for listings and ranged reads.

## Build and configure

```console
CGO_ENABLED=0 go build -o rclone .
./rclone config
./rclone lsd mytelegram:
```

Name your new remote `mytelegram`, choose `telegram`, and enter your
own Telegram API ID, API hash and phone number. Follow the prompts to
authenticate and create the private channel. The [backend reference](docs/telegram.md)
covers login, persistent storage, the single-writer rule and recovery.

## restic and Backrest

Use one writer per channel and a persistent volume for the rclone
configuration and the SQLite database. Point restic at this build and
use a 128 MiB pack target.

```console
export RESTIC_REPOSITORY=rclone:mytelegram:restic
export RESTIC_PASSWORD_FILE=/secure/path/restic-password
restic -o rclone.program=/usr/local/bin/rclone-telegram --pack-size 128 init
restic -o rclone.program=/usr/local/bin/rclone-telegram --pack-size 128 backup /path/to/data
```

See the [restic and Backrest setup](docs/telegram.md#using-restic-and-backrest)
and the [trial procedure and results](docs/restic-trial.md).

## License

[MIT](LICENSE). This project is not affiliated with, endorsed by, or
supported by Telegram.
