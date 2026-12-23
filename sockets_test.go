package mantle

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"go.laravel.com/broadcast"
	"go.laravel.com/config"
)

const (
	appID  = "test-app"
	key    = "test-key"
	secret = "test-secret"
)

// serve starts a hub on a test server with the routes Register adds.
func serve(t *testing.T, change ...func(*config.ReverbApp)) (*sockets, *httptest.Server) {
	t.Helper()
	h := newSockets()
	h.settings = config.NewReverbApp(appID, key, secret)
	for _, c := range change {
		c(&h.settings)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /app/{key}", h.connect)
	mux.Handle("POST /apps/{app}/events", h.signed(h.events))
	mux.Handle("POST /apps/{app}/batch_events", h.signed(h.batchEvents))
	mux.Handle("GET /apps/{app}/channels", h.signed(h.channelList))
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	h.connections = map[string]config.BroadcastConnection{
		"reverb":  {Driver: "reverb", AppID: appID, Key: key, Secret: secret, URL: server.URL},
		"discard": {Driver: "discard"},
	}

	return h, server
}

// reverb is the framework's own publisher and subscription signer, pointed at
// the hub.
func reverb(server *httptest.Server) *broadcast.Reverb {
	return &broadcast.Reverb{AppID: appID, Key: key, Secret: secret, URL: server.URL}
}

func authorize(t *testing.T, server *httptest.Server, socket string, channel broadcast.Channel, member *broadcast.Member) broadcast.Grant {
	t.Helper()
	b := broadcast.New(broadcast.Options{Default: "reverb", Connections: map[string]broadcast.Connection{"reverb": reverb(server)}})
	grant, err := b.Authorize(socket, channel, member)
	if err != nil {
		t.Fatal(err)
	}

	return grant
}

type client struct {
	t      *testing.T
	conn   *websocket.Conn
	socket string
}

type frame struct {
	Event   string          `json:"event"`
	Channel string          `json:"channel"`
	Data    json.RawMessage `json:"data"`
	UserID  json.RawMessage `json:"user_id"`
}

// text returns the frame's data as the string Pusher frames carry it in.
func (f frame) text() string {
	var s string
	if json.Unmarshal(f.Data, &s) == nil {
		return s
	}

	return string(f.Data)
}

func dial(t *testing.T, server *httptest.Server) *client {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(server.URL, "http")+"/app/"+key+"?protocol=7", nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.CloseNow() })

	c := &client{t: t, conn: conn}
	established := c.expect("pusher:connection_established")
	var data struct {
		SocketID string `json:"socket_id"`
	}
	json.Unmarshal([]byte(established.text()), &data)
	c.socket = data.SocketID

	return c
}

func (c *client) send(v any) {
	c.t.Helper()
	encoded, _ := json.Marshal(v)
	if err := c.conn.Write(context.Background(), websocket.MessageText, encoded); err != nil {
		c.t.Fatal(err)
	}
}

func (c *client) read() frame {
	c.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, data, err := c.conn.Read(ctx)
	if err != nil {
		c.t.Fatalf("no frame arrived: %v", err)
	}
	var f frame
	json.Unmarshal(data, &f)

	return f
}

func (c *client) expect(event string) frame {
	c.t.Helper()
	f := c.read()
	if f.Event != event {
		c.t.Fatalf("got %s (%s), want %s", f.Event, f.Data, event)
	}

	return f
}

// silent checks that nothing arrives for a moment.
func (c *client) silent() {
	c.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	if _, data, err := c.conn.Read(ctx); err == nil {
		c.t.Fatalf("got %s, want nothing", data)
	}
}

func (c *client) subscribe(channel string, grant *broadcast.Grant) frame {
	c.t.Helper()
	data := map[string]any{"channel": channel}
	if grant != nil {
		data["auth"] = grant.Auth
		if grant.ChannelData != "" {
			data["channel_data"] = grant.ChannelData
		}
	}
	c.send(map[string]any{"event": "pusher:subscribe", "data": data})

	return c.read()
}

func TestDirectPublishReachesSubscribersButTheExcludedSocket(t *testing.T) {
	h, server := serve(t)
	alice, bob := dial(t, server), dial(t, server)
	alice.subscribe("orders", nil)
	if f := bob.subscribe("orders", nil); f.Event != "pusher_internal:subscription_succeeded" {
		t.Fatalf("got %s", f.Event)
	}

	err := h.Publish(context.Background(), broadcast.Message{
		Name: "OrderShipped", Channels: []broadcast.Channel{broadcast.Public("orders")},
		Data: []byte(`{"order_id":42}`), Socket: alice.socket, Connection: "reverb",
	})
	if err != nil {
		t.Fatal(err)
	}

	got := bob.expect("OrderShipped")
	if got.Channel != "orders" || got.text() != `{"order_id":42}` {
		t.Errorf("got %+v", got)
	}
	alice.silent()
}

func TestPublishingThroughAnotherConnectionSkipsTheHub(t *testing.T) {
	h, server := serve(t)
	c := dial(t, server)
	c.subscribe("orders", nil)

	err := h.Publish(context.Background(), broadcast.Message{
		Name: "OrderShipped", Channels: []broadcast.Channel{broadcast.Public("orders")}, Data: []byte(`{}`), Connection: "discard",
	})
	if err != nil {
		t.Fatal(err)
	}
	c.silent()
}

func TestTheFrameworksReverbPublisherReachesTheHub(t *testing.T) {
	_, server := serve(t)
	c := dial(t, server)
	c.subscribe("private-orders.42", ptr(authorize(t, server, c.socket, broadcast.Private("orders.42"), nil)))

	err := reverb(server).Publish(context.Background(), broadcast.Message{
		Name: "OrderShipped", Channels: []broadcast.Channel{broadcast.Private("orders.42")}, Data: []byte(`{"tracking":"T-1"}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := c.expect("OrderShipped"); got.text() != `{"tracking":"T-1"}` {
		t.Errorf("got %s", got.text())
	}
}

func TestPublishingWithTheWrongSecretIsRejected(t *testing.T) {
	_, server := serve(t)
	wrong := reverb(server)
	wrong.Secret = "nope"

	err := wrong.Publish(context.Background(), broadcast.Message{Name: "X", Channels: []broadcast.Channel{broadcast.Public("a")}, Data: []byte(`{}`)})
	if rejected, ok := errors.AsType[*broadcast.RejectedError](err); !ok || rejected.Status != http.StatusUnauthorized {
		t.Fatalf("got %v, want a 401 rejection", err)
	}
}

func TestPrivateChannelsNeedTheApplicationsSignature(t *testing.T) {
	_, server := serve(t)
	c := dial(t, server)
	other := dial(t, server)

	// A grant for another socket doesn't carry over.
	stolen := authorize(t, server, other.socket, broadcast.Private("orders.1"), nil)
	if f := c.subscribe("private-orders.1", &stolen); f.Event != "pusher:error" || !strings.Contains(f.text(), "4009") {
		t.Fatalf("got %s %s, want a 4009 error", f.Event, f.text())
	}
	if f := c.subscribe("private-orders.1", nil); f.Event != "pusher:error" {
		t.Fatalf("got %s, want an error", f.Event)
	}
	if f := c.subscribe("private-orders.1", ptr(authorize(t, server, c.socket, broadcast.Private("orders.1"), nil))); f.Event != "pusher_internal:subscription_succeeded" {
		t.Fatalf("got %s %s", f.Event, f.text())
	}
}

func TestPresenceChannelsTrackMembers(t *testing.T) {
	_, server := serve(t)
	channel := broadcast.Presence("teams.1")
	alice, bob := dial(t, server), dial(t, server)

	alice.subscribe("presence-teams.1", ptr(authorize(t, server, alice.socket, channel, &broadcast.Member{ID: "1", Info: map[string]string{"name": "Alice"}})))
	joined := bob.subscribe("presence-teams.1", ptr(authorize(t, server, bob.socket, channel, &broadcast.Member{ID: "2", Info: map[string]string{"name": "Bob"}})))

	var data struct {
		Presence struct {
			Count int                          `json:"count"`
			IDs   []string                     `json:"ids"`
			Hash  map[string]map[string]string `json:"hash"`
		} `json:"presence"`
	}
	json.Unmarshal([]byte(joined.text()), &data)
	if data.Presence.Count != 2 || data.Presence.IDs[0] != "1" || data.Presence.Hash["2"]["name"] != "Bob" {
		t.Errorf("got %s", joined.text())
	}
	if added := alice.expect("pusher_internal:member_added"); !strings.Contains(added.text(), "Bob") {
		t.Errorf("got %s", added.text())
	}

	bob.send(map[string]any{"event": "pusher:unsubscribe", "data": map[string]any{"channel": "presence-teams.1"}})
	if removed := alice.expect("pusher_internal:member_removed"); removed.text() != `{"user_id":"2"}` {
		t.Errorf("got %s", removed.text())
	}
}

func TestWhispersReachOtherMembersWithTheSendersID(t *testing.T) {
	_, server := serve(t)
	channel := broadcast.Presence("teams.1")
	alice, bob := dial(t, server), dial(t, server)
	alice.subscribe("presence-teams.1", ptr(authorize(t, server, alice.socket, channel, &broadcast.Member{ID: "1"})))
	bob.subscribe("presence-teams.1", ptr(authorize(t, server, bob.socket, channel, &broadcast.Member{ID: "2"})))
	alice.expect("pusher_internal:member_added")

	alice.send(map[string]any{"event": "client-typing", "channel": "presence-teams.1", "data": map[string]any{"name": "Alice"}})

	got := bob.expect("client-typing")
	if string(got.Data) != `{"name":"Alice"}` || string(got.UserID) != `"1"` {
		t.Errorf("got %s from %s", got.Data, got.UserID)
	}
	alice.silent()
}

func TestWhispersNeedASubscription(t *testing.T) {
	_, server := serve(t)
	alice, bob := dial(t, server), dial(t, server)
	bob.subscribe("private-room", ptr(authorize(t, server, bob.socket, broadcast.Private("room"), nil)))

	alice.send(map[string]any{"event": "client-typing", "channel": "private-room", "data": map[string]any{}})
	alice.expect("pusher:error")
	bob.silent()
}

func TestCacheChannelsReplayTheirLatestEvent(t *testing.T) {
	h, server := serve(t)
	early := dial(t, server)
	early.subscribe("cache-scores", nil)
	early.expect("pusher:cache_miss")

	for _, score := range []string{`{"score":1}`, `{"score":2}`} {
		h.deliver("ScoreChanged", []string{"cache-scores"}, score, "")
	}

	late := dial(t, server)
	late.subscribe("cache-scores", nil)
	if got := late.expect("ScoreChanged"); got.text() != `{"score":2}` {
		t.Errorf("got %s", got.text())
	}
}

func TestCacheChannelsAreForgottenOnceEmpty(t *testing.T) {
	h, server := serve(t)
	h.deliver("ScoreChanged", []string{"cache-scores"}, `{"score":1}`, "")
	if _, channels := h.counts(); channels != 0 {
		t.Errorf("publishing to nobody left %d channels, want none", channels)
	}

	leaver, closer := dial(t, server), dial(t, server)
	for _, c := range []*client{leaver, closer} {
		c.subscribe("cache-"+c.socket, nil)
		c.expect("pusher:cache_miss")
		h.deliver("ScoreChanged", []string{"cache-" + c.socket}, `{"score":2}`, "")
		c.expect("ScoreChanged")
	}
	leaver.send(map[string]any{"event": "pusher:unsubscribe", "data": map[string]any{"channel": "cache-" + leaver.socket}})
	closer.conn.CloseNow()
	waitFor(t, func() bool {
		_, channels := h.counts()
		return channels == 0
	})

	leaver.subscribe("cache-"+leaver.socket, nil)
	leaver.expect("pusher:cache_miss")
}

func TestPingsAreAnswered(t *testing.T) {
	_, server := serve(t)
	c := dial(t, server)
	c.send(map[string]any{"event": "pusher:ping", "data": map[string]any{}})
	c.expect("pusher:pong")
}

func TestSilentConnectionsArePingedThenClosed(t *testing.T) {
	_, server := serve(t, func(app *config.ReverbApp) { app.PingInterval = 200 * time.Millisecond })
	c := dial(t, server)

	c.expect("pusher:ping")
	c.expect("pusher:error")
}

func TestAnUnknownKeyIsRefused(t *testing.T) {
	_, server := serve(t)
	conn, _, err := websocket.Dial(context.Background(), "ws"+strings.TrimPrefix(server.URL, "http")+"/app/wrong", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()
	_, data, _ := conn.Read(context.Background())
	if !strings.Contains(string(data), "4001") {
		t.Errorf("got %s", data)
	}
}

func ptr[T any](v T) *T { return &v }
