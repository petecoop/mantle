package mantle

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"math/big"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"go.laravel.com/config"
)

// outboxSize is how many frames may wait for a slow browser before the hub
// gives up on it.
const outboxSize = 256

// A socket is one browser's WebSocket connection.
type socket struct {
	id   string
	conn *websocket.Conn
	out  chan []byte
	done chan struct{}
	once sync.Once
	// heard is when the browser last sent anything, in Unix nanoseconds.
	heard atomic.Int64
	// channels it subscribes to, guarded by the hub's lock.
	channels map[string]bool
}

// send queues frame without waiting, and closes a socket too slow to keep up.
func (s *socket) send(frame []byte) {
	select {
	case <-s.done:
	case s.out <- frame:
	default:
		s.close()
	}
}

func (s *socket) close() {
	s.once.Do(func() { close(s.done) })
}

// Pusher errors. Codes 4000 to 4099 tell clients not to reconnect, and 4200 to
// 4299 tell them to reconnect at once.
var (
	errUnknownApp      = pusherError(4001, "Application does not exist")
	errOverQuota       = pusherError(4004, "Application is over connection quota")
	errUnauthorized    = pusherError(4009, "Connection is unauthorized")
	errNotAMember      = pusherError(4009, "The client is not a member of the specified channel.")
	errInvalidMessage  = pusherError(4200, "Invalid message format")
	errPongNotReceived = pusherError(4201, "Pong reply not received in time")
	errNoClientEvents  = pusherError(4301, "The app does not have client messaging enabled.")
)

func pusherError(code int, message string) []byte {
	data, _ := json.Marshal(map[string]any{"code": code, "message": message})

	return internalEvent("pusher:error", data, "")
}

// internalEvent encodes one of the server's own messages, whose data travels
// as a JSON-encoded string.
func internalEvent(event string, data []byte, channel string) []byte {
	frame := map[string]string{"event": event, "data": string(data)}
	if channel != "" {
		frame["channel"] = channel
	}
	encoded, _ := json.Marshal(frame)

	return encoded
}

func (h *sockets) connect(w http.ResponseWriter, r *http.Request) {
	h.mu.Lock()
	settings := h.settings
	h.mu.Unlock()

	options := &websocket.AcceptOptions{}
	if slices.Contains(settings.AllowedOrigins, "*") || len(settings.AllowedOrigins) == 0 {
		options.InsecureSkipVerify = true
	} else {
		options.OriginPatterns = settings.AllowedOrigins
	}
	conn, err := websocket.Accept(w, r, options)
	if err != nil {
		return
	}
	conn.SetReadLimit(int64(max(settings.MaxMessageSize, 1024)))

	ctx := r.Context()
	if r.PathValue("key") != settings.Key {
		refuse(ctx, conn, errUnknownApp)
		return
	}
	h.attach(ctx)

	s := &socket{id: socketID(), conn: conn, out: make(chan []byte, outboxSize), done: make(chan struct{}), channels: map[string]bool{}}
	s.heard.Store(time.Now().UnixNano())

	h.mu.Lock()
	if settings.MaxConnections > 0 && len(h.sockets) >= settings.MaxConnections {
		h.mu.Unlock()
		refuse(ctx, conn, errOverQuota)
		return
	}
	h.sockets[s.id] = s
	h.mu.Unlock()
	defer h.disconnect(s)

	established, _ := json.Marshal(map[string]any{"socket_id": s.id, "activity_timeout": int(settings.ActivityTimeout / time.Second)})
	s.send(internalEvent("pusher:connection_established", established, ""))

	go h.write(ctx, s)
	go h.watch(s, settings.PingInterval)

	for {
		kind, data, err := conn.Read(ctx)
		if err != nil {
			return
		}
		s.heard.Store(time.Now().UnixNano())
		if kind == websocket.MessageText {
			h.receive(s, data)
		}
	}
}

func refuse(ctx context.Context, conn *websocket.Conn, frame []byte) {
	_ = conn.Write(ctx, websocket.MessageText, frame)
	conn.Close(websocket.StatusPolicyViolation, "")
}

// write sends the socket's frames in order until it closes.
func (h *sockets) write(ctx context.Context, s *socket) {
	defer s.conn.CloseNow()
	for {
		select {
		case <-s.done:
			s.conn.Close(websocket.StatusNormalClosure, "")
			return
		case frame := <-s.out:
			ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
			err := s.conn.Write(ctx, websocket.MessageText, frame)
			cancel()
			if err != nil {
				s.close()
				return
			}
		}
	}
}

// watch pings a socket that has been silent for interval, and closes it when
// it stays silent for as long again.
func (h *sockets) watch(s *socket, interval time.Duration) {
	if interval <= 0 {
		interval = time.Minute
	}
	ticker := time.NewTicker(interval / 4)
	defer ticker.Stop()
	pinged := false
	for {
		select {
		case <-s.done:
			return
		case <-ticker.C:
		}
		silent := time.Since(time.Unix(0, s.heard.Load()))
		switch {
		case silent >= 2*interval:
			s.send(errPongNotReceived)
			s.close()
			return
		case silent >= interval && !pinged:
			s.send(internalEvent("pusher:ping", []byte("{}"), ""))
			pinged = true
		case silent < interval:
			pinged = false
		}
	}
}

func (h *sockets) disconnect(s *socket) {
	s.close()
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.sockets, s.id)
	for name := range s.channels {
		h.leave(s, name)
	}
}

// receive handles one message from a browser.
func (h *sockets) receive(s *socket, text []byte) {
	var msg struct {
		Event   string          `json:"event"`
		Channel string          `json:"channel"`
		Data    json.RawMessage `json:"data"`
	}
	if json.Unmarshal(text, &msg) != nil || msg.Event == "" {
		s.send(errInvalidMessage)
		return
	}
	data := unwrap(msg.Data)

	switch {
	case msg.Event == "pusher:ping":
		s.send(internalEvent("pusher:pong", []byte("{}"), ""))
	case msg.Event == "pusher:pong":
	case msg.Event == "pusher:subscribe", msg.Event == "pusher:unsubscribe":
		var sub struct {
			Channel     string  `json:"channel"`
			Auth        string  `json:"auth"`
			ChannelData *string `json:"channel_data"`
		}
		if json.Unmarshal(data, &sub) != nil || sub.Channel == "" {
			s.send(errInvalidMessage)
			return
		}
		if msg.Event == "pusher:unsubscribe" {
			h.mu.Lock()
			h.leave(s, sub.Channel)
			h.mu.Unlock()
			return
		}
		h.subscribe(s, sub.Channel, sub.Auth, sub.ChannelData)
	case strings.HasPrefix(msg.Event, "client-"):
		h.whisper(s, msg.Event, msg.Channel, data)
	}
}

// unwrap returns the JSON a data field holds, which Pusher clients may send
// either as a value or encoded in a string.
func unwrap(data json.RawMessage) json.RawMessage {
	var inner string
	if json.Unmarshal(data, &inner) == nil && json.Valid([]byte(inner)) {
		return json.RawMessage(inner)
	}

	return data
}

func (h *sockets) subscribe(s *socket, name, auth string, channelData *string) {
	h.mu.Lock()
	defer h.mu.Unlock()

	c := h.channels[name]
	if c == nil {
		c = newChannel(name)
	}
	if c.kind != public && !h.signedBy(s.id, name, auth, channelData) {
		s.send(errUnauthorized)
		return
	}
	if limit := h.settings.MaxChannelsPerConnection; limit > 0 && !s.channels[name] && len(s.channels) >= limit {
		data, _ := json.Marshal(map[string]any{"type": "LimitReached", "error": "The connection subscribes to too many channels.", "status": 4300})
		s.send(internalEvent("pusher:subscription_error", data, name))
		return
	}

	var m *member
	if c.kind == presence {
		var fields struct {
			UserID   json.RawMessage `json:"user_id"`
			UserInfo json.RawMessage `json:"user_info"`
		}
		if channelData == nil || json.Unmarshal([]byte(*channelData), &fields) != nil || len(fields.UserID) == 0 {
			s.send(errInvalidMessage)
			return
		}
		m = &member{id: fields.UserID, info: fields.UserInfo}
	}

	h.channels[name] = c
	s.channels[name] = true
	if c.subscribe(s, m) {
		c.broadcast(internalEvent("pusher_internal:member_added", []byte(*channelData), name), s.id)
	}
	s.send(internalEvent("pusher_internal:subscription_succeeded", c.subscriptionData(), name))
	if c.caches {
		if c.cached != nil {
			s.send(c.cached)
		} else {
			missed, _ := json.Marshal(map[string]string{"event": "pusher:cache_miss", "channel": name})
			s.send(missed)
		}
	}
}

// signedBy reports whether auth is the signature the application's reverb
// connection makes for the socket's subscription.
func (h *sockets) signedBy(socketID, channel, auth string, channelData *string) bool {
	signed := socketID + ":" + channel
	if channelData != nil {
		signed += ":" + *channelData
	}
	mac := hmac.New(sha256.New, []byte(h.settings.Secret))
	mac.Write([]byte(signed))
	expected := h.settings.Key + ":" + hex.EncodeToString(mac.Sum(nil))

	return hmac.Equal([]byte(auth), []byte(expected))
}

// leave unsubscribes s from the channel. The caller holds the hub's lock.
func (h *sockets) leave(s *socket, name string) {
	delete(s.channels, name)
	c := h.channels[name]
	if c == nil {
		return
	}
	if left := c.unsubscribe(s.id); left != nil {
		data, _ := json.Marshal(map[string]json.RawMessage{"user_id": left.id})
		c.broadcast(internalEvent("pusher_internal:member_removed", data, name), "")
	}
	// A cache channel goes too, with its event, as on Reverb: anyone may
	// subscribe to a public one, so keeping them would let the hub grow
	// without limit.
	if len(c.subscribers) == 0 {
		delete(h.channels, name)
	}
}

// whisper relays a client event to the channel's other subscribers.
func (h *sockets) whisper(s *socket, event, name string, data json.RawMessage) {
	h.mu.Lock()
	defer h.mu.Unlock()

	if h.settings.ClientEvents == config.ClientEventsFromNone {
		s.send(errNoClientEvents)
		return
	}
	c := h.channels[name]
	if c == nil || c.kind == public {
		return
	}
	sub, subscribed := c.subscribers[s.id]
	if !subscribed && h.settings.ClientEvents == config.ClientEventsFromMembers {
		s.send(errNotAMember)
		return
	}

	frame := map[string]any{"event": event, "channel": name, "data": cmpRaw(data, json.RawMessage("null"))}
	if subscribed && sub.userKey != "" {
		frame["user_id"] = c.members[sub.userKey].id
	}
	encoded, _ := json.Marshal(frame)
	c.broadcast(encoded, s.id)
}

// deliver sends an event the application published to its channels'
// subscribers, except the socket except. data is the payload's JSON.
func (h *sockets) deliver(event string, channels []string, data, except string) {
	h.mu.Lock()
	defer h.mu.Unlock()

	for _, name := range channels {
		frame, _ := json.Marshal(map[string]string{"event": event, "channel": name, "data": data})
		c := h.channels[name]
		if c == nil {
			continue
		}
		if c.caches {
			c.cached = frame
		}
		c.broadcast(frame, except)
	}
}

// socketID returns a new socket ID in Pusher's "123.456" form.
func socketID() string {
	limit := big.NewInt(1_000_000_000)
	a, _ := rand.Int(rand.Reader, limit)
	b, _ := rand.Int(rand.Reader, limit)

	return a.String() + "." + b.String()
}
