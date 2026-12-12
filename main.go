// Sync files and directories to and from local and remote object stores
//
// This is a custom rclone build: stock rclone plus the telegram backend.
package main

import (
	_ "github.com/WunderWungiel/rclone-telegram/backend/telegram" // import telegram backend
	_ "github.com/rclone/rclone/backend/all"                      // import all backends
	"github.com/rclone/rclone/cmd"
	_ "github.com/rclone/rclone/cmd/all"    // import all commands
	_ "github.com/rclone/rclone/lib/plugin" // import plugins
)

func main() {
	cmd.Main()
}
