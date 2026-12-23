package mantle

import (
	"context"
	"crypto/rand"
	"encoding/hex"

	"go.laravel.com/console"
)

// keyCommand prints new credentials for the reverb broadcast connection,
// which the WebSockets use too. It prints them as .env lines and changes
// nothing, so it's safe to run anywhere.
type keyCommand struct{}

func (*keyCommand) Name() string        { return "mantle:key" }
func (*keyCommand) Description() string { return "Print a new Reverb app ID, key and secret" }

func (*keyCommand) Run(_ context.Context, c *console.Console) error {
	c.Line("REVERB_APP_ID=" + randomHex(4))
	c.Line("REVERB_APP_KEY=" + randomHex(16))
	c.Line("REVERB_APP_SECRET=" + randomHex(32))

	return nil
}

// printsKey reports whether args are just mantle:key. Run answers it without
// building the application, which Laravel refuses to build while the reverb
// connection has no credentials: just when the command is needed.
func printsKey(args []string) bool {
	return len(args) == 1 && args[0] == (&keyCommand{}).Name()
}

// randomHex returns n random bytes as hex, which needs no quoting in a .env
// file or escaping in a URL.
func randomHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b) // It never fails: it ends the program instead.

	return hex.EncodeToString(b)
}
