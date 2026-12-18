package mantle

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"sync/atomic"

	"go.laravel.com/broadcast"
	"go.laravel.com/config"
	"go.laravel.com/routing"
)

// sockets serves Laravel Echo's WebSockets from the application's own HTTP
// server. It speaks the Pusher protocol that Echo and pusher-js use, at the
// paths Reverb does: browsers connect to /app/{key}, and other processes,
// such as a CLI command, publish to /apps/{id}/events with the stock reverb
// broadcast connection.
//
// In the serving process the hub also takes over publishing, so a broadcast
// made there (by a request, an in-process job or a scheduled task) reaches its
// subscribers without an HTTP request.
type sockets struct {
	// direct makes the hub publish the serving process's broadcasts itself.
	direct bool

	mu       sync.Mutex
	settings config.ReverbApp
	// connections are the application's broadcast connections, which decide
	// how a broadcast published directly travels.
	connections map[string]config.BroadcastConnection
	channels    map[string]*channel
	sockets     map[string]*socket

	attached atomic.Bool
}

func newSockets() *sockets {
	return &sockets{direct: true, channels: map[string]*channel{}, sockets: map[string]*socket{}}
}

// configure reads the default broadcast connection and reports whether it's a
// reverb connection the hub can serve.
func (h *sockets) configure(cfg *config.Config) bool {
	conn, ok := cfg.Broadcasting.Connections[cfg.Broadcasting.Connection]
	if !ok || conn.Driver != "reverb" || conn.Key == "" || conn.Secret == "" {
		return false
	}

	settings := config.NewReverbApp(conn.AppID, conn.Key, conn.Secret)
	for _, configured := range cfg.Reverb.Apps {
		if configured.Key == conn.Key {
			settings = configured
		}
	}
	h.mu.Lock()
	h.settings = settings
	h.connections = cfg.Broadcasting.Connections
	h.mu.Unlock()

	return true
}

// routes serves the hub at Reverb's paths.
func (h *sockets) routes(route *routing.Router, _ *config.Config) {
	route.Handle("GET /app/{key}", http.HandlerFunc(h.connect)).Timeout(0)
	route.Handle("POST /apps/{app}/events", h.signed(h.events))
	route.Handle("POST /apps/{app}/batch_events", h.signed(h.batchEvents))
	route.Handle("GET /apps/{app}/connections", h.signed(h.connectionCount))
	route.Handle("GET /apps/{app}/channels", h.signed(h.channelList))
	route.Handle("GET /apps/{app}/channels/{channel}", h.signed(h.channelInfo))
	route.Handle("GET /apps/{app}/channels/{channel}/users", h.signed(h.channelUsers))
}

// attach makes the application's broadcaster publish through the hub. Run
// attaches it as the server starts; otherwise the first browser to connect
// does, which only happens in the process serving the hub, so CLI commands
// keep publishing over HTTP.
//
// The broadcaster has no hook for a custom connection, so the hub installs
// itself the way a test fake does. Subscriptions are still signed by the
// configured reverb connection.
func (h *sockets) attach(ctx context.Context) {
	if !h.direct || h.attached.Load() {
		return
	}
	defer func() { _ = recover() }() // A context without an application has no broadcaster to attach to.
	if broadcast.From(ctx).Fake(h) {
		h.attached.Store(true)
	}
}

// Publish delivers message to the hub's subscribers when it is for the hub's
// own connection, and otherwise sends it the way its connection would, so
// events with BroadcastVia keep working once the hub publishes directly.
func (h *sockets) Publish(ctx context.Context, message broadcast.Message) error {
	h.mu.Lock()
	conn, ok := h.connections[message.Connection]
	own := ok && conn.Driver == "reverb" && conn.Key == h.settings.Key
	h.mu.Unlock()

	switch {
	case !ok:
		return fmt.Errorf("mantle: there's no broadcast connection named %q", message.Connection)
	case own:
		channels := make([]string, len(message.Channels))
		for i, c := range message.Channels {
			channels[i] = c.String()
		}
		h.deliver(message.Name, channels, string(message.Data), message.Socket)

		return nil
	case conn.Driver == "reverb":
		return (&broadcast.Reverb{AppID: conn.AppID, Key: conn.Key, Secret: conn.Secret, URL: conn.URL, Timeout: conn.Timeout}).Publish(ctx, message)
	case conn.Driver == "log":
		return broadcast.Log{Logger: slog.Default()}.Publish(ctx, message)
	default:
		return nil
	}
}

// counts returns how many connections and occupied channels the hub holds.
func (h *sockets) counts() (connections, channels int) {
	h.mu.Lock()
	defer h.mu.Unlock()

	return len(h.sockets), len(h.channels)
}
